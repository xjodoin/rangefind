import 'dart:async';
import 'dart:convert';
import 'dart:ffi';
import 'dart:io';
import 'dart:isolate';

import 'package:ffi/ffi.dart';

/// The native engine rejected a request or the worker could not start.
final class RangefindException implements Exception {
  const RangefindException(this.message, {this.code, this.minimumVersion});
  final String? code;
  final String? minimumVersion;
  final String message;
  @override
  String toString() => 'RangefindException: $message';
}

typedef _Call = (int, String, Map<String, Object?>);
typedef _Reply = (int, bool, Object?);

/// The UI isolate owns only ports and completers, never native pointers.
final class EngineWorker {
  EngineWorker._();

  final _replies = ReceivePort();
  final _ready = Completer<SendPort>();
  final _done = Completer<void>();
  final _pending = <int, Completer<Object?>>{};
  late final SendPort _requests;
  var _next = 0;
  var _closing = false;

  static Future<EngineWorker> start(String? libraryPath) async {
    final worker = EngineWorker._();
    final port = worker._replies.sendPort;
    try {
      await Isolate.spawn(
        _run,
        (port, libraryPath),
        onExit: port,
        onError: port,
        debugName: 'rangefind',
      );
      worker._replies.listen(worker._receive);
      worker._requests = await worker._ready.future;
      return worker;
    } catch (_) {
      worker._replies.close();
      rethrow;
    }
  }

  void _receive(dynamic event) {
    if (event is SendPort) {
      _ready.complete(event);
    } else if (event is _Reply) {
      final (id, ok, value) = event;
      final result = _pending.remove(id)!;
      if (ok) {
        result.complete(value);
      } else {
        result.completeError(value is RangefindException
            ? value
            : RangefindException(value.toString()));
      }
    } else {
      // The VM sends [message, stackTrace] for an unhandled isolate error
      // and null on exit. Never leave a caller waiting after an early exit.
      _closing = true;
      final error = RangefindException(
        event is List ? event.first.toString() : 'Native worker exited',
      );
      if (!_ready.isCompleted) _ready.completeError(error);
      for (final result in _pending.values) {
        result.completeError(error);
      }
      _pending.clear();
      _replies.close();
      _done.complete();
    }
  }

  Future<Object?> request(String method, Map<String, Object?> params) async {
    if (_closing) throw StateError('Rangefind is closed');
    final id = _next++;
    final result = Completer<Object?>();
    _requests.send((id, method, params));
    _pending[id] = result;
    return result.future;
  }

  Future<void> close() {
    if (!_closing) {
      _closing = true;
      _requests.send(null);
    }
    return _done.future;
  }
}

Future<void> _run((SendPort, String?) args) async {
  final (replies, libraryPath) = args;
  final requests = ReceivePort();
  replies.send(requests.sendPort);
  _Native? engine;
  try {
    await for (final event in requests) {
      if (event == null) break;
      final (id, method, params) = event as _Call;
      try {
        engine ??= _Native(_library(libraryPath));
        final value = engine.request(method, params);
        replies.send((id, true, value));
      } catch (e) {
        replies.send((id, false, e is RangefindException ? e : e.toString()));
      }
    }
  } finally {
    requests.close();
    engine?.close();
  }
}

DynamicLibrary _library(String? hostPath) {
  if (Platform.isIOS) return DynamicLibrary.process();
  if (Platform.isAndroid) return DynamicLibrary.open('librangefind_mobile.so');
  if (hostPath != null) return DynamicLibrary.open(hostPath);
  throw UnsupportedError('Provide libraryPath for host tests');
}

final class _Native {
  _Native(DynamicLibrary lib) {
    final version =
        lib.lookupFunction<Uint32 Function(), int Function()>('rfm_version')();
    if (version != 1) {
      throw RangefindException('Unsupported Rangefind ABI version $version');
    }
    _request = lib.lookupFunction<Pointer<Utf8> Function(Uint64, Pointer<Utf8>),
        Pointer<Utf8> Function(int, Pointer<Utf8>)>('rfm_request');
    _free = lib.lookupFunction<Void Function(Pointer<Utf8>),
        void Function(Pointer<Utf8>)>('rfm_free');
    _close = lib
        .lookupFunction<Void Function(Uint64), void Function(int)>('rfm_close');
    _handle =
        lib.lookupFunction<Uint64 Function(), int Function()>('rfm_new')();
    if (_handle == 0) throw const RangefindException('Could not create engine');
  }

  late final int _handle;
  late final Pointer<Utf8> Function(int, Pointer<Utf8>) _request;
  late final void Function(Pointer<Utf8>) _free;
  late final void Function(int) _close;

  Object? request(String method, Map<String, Object?> params) {
    final input =
        jsonEncode({'method': method, 'params': params}).toNativeUtf8();
    try {
      final output = _request(_handle, input);
      if (output == nullptr) {
        throw const RangefindException('Null native reply');
      }
      try {
        final response =
            jsonDecode(output.toDartString()) as Map<String, dynamic>;
        if (response['ok'] != true) {
          throw RangefindException(
            response['error']?.toString() ?? 'Native request failed',
            code: response['code'] as String?,
            minimumVersion: response['minimumVersion'] as String?,
          );
        }
        return response['value'];
      } finally {
        _free(output);
      }
    } finally {
      malloc.free(input);
    }
  }

  void close() => _close(_handle);
}
