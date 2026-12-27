import 'dart:async';
import 'dart:convert';
import 'dart:ffi';
import 'dart:io';
import 'dart:isolate';
import 'dart:typed_data';

import 'package:ffi/ffi.dart';

/// The native engine rejected a request or the worker could not start.
final class RangefindException implements Exception {
  const RangefindException(this.message, {this.code, this.minimumVersion});
  final String? code;
  final String? minimumVersion;
  final String message;

  bool get isCancelled => code == 'RANGEFIND_CANCELLED';

  @override
  String toString() => 'RangefindException: $message';
}

/// Cooperative cancellation token for in-flight native requests.
/// Calls `rfm_cancel` directly without waiting behind the worker isolate.
final class RangefindCancelToken {
  bool _cancelled = false;
  void Function()? _onCancel;

  bool get isCancelled => _cancelled;

  void _attach(void Function() onCancel) {
    _onCancel = onCancel;
    if (_cancelled) {
      onCancel();
    }
  }

  void _detach() {
    _onCancel = null;
  }

  void cancel() {
    if (_cancelled) return;
    _cancelled = true;
    _onCancel?.call();
  }
}

final class _RfmBytes extends Struct {
  external Pointer<Uint8> ptr;

  @Size()
  external int len;

  @Size()
  external int cap;
}

typedef _RfmRequestBytesNative = _RfmBytes Function(
    Uint64 handle, Pointer<Uint8> input, Size inputLen, Uint64 requestId);
typedef _RfmRequestBytesDart = _RfmBytes Function(
    int handle, Pointer<Uint8> input, int inputLen, int requestId);
typedef _RfmFreeBytesNative = Void Function(_RfmBytes buf);
typedef _RfmFreeBytesDart = void Function(_RfmBytes buf);
typedef _RfmNextRequestIdNative = Uint64 Function();
typedef _RfmNextRequestIdDart = int Function();
typedef _RfmCancelNative = Void Function(Uint64 handle, Uint64 requestId);
typedef _RfmCancelDart = void Function(int handle, int requestId);

typedef _Call = (int, int, String, Map<String, Object?>);
typedef _Reply = (int, bool, Object?);
typedef _Ready = (SendPort, int);

/// The UI isolate owns only ports, completers, and the integer session handle
/// (used solely for out-of-band `rfm_cancel`).
final class EngineWorker {
  EngineWorker._(this._libraryPath);

  final String? _libraryPath;
  final _replies = ReceivePort();
  final _ready = Completer<_Ready>();
  final _done = Completer<void>();
  final _pending = <int, Completer<Object?>>{};
  late final SendPort _requests;
  late final int _handle;
  _RfmNextRequestIdDart? _nextReqId;
  _RfmCancelDart? _cancelFn;
  var _next = 0;
  var _closing = false;

  static Future<EngineWorker> start(String? libraryPath) async {
    final worker = EngineWorker._(libraryPath);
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
      final (sendPort, handle) = await worker._ready.future;
      worker._requests = sendPort;
      worker._handle = handle;
      // Bind lightweight cancel/request-id symbols on the caller isolate so
      // cancellation runs immediately even while the worker isolate is blocked.
      final lib = _library(libraryPath);
      worker._nextReqId = lib.lookupFunction<_RfmNextRequestIdNative,
          _RfmNextRequestIdDart>('rfm_next_request_id');
      worker._cancelFn =
          lib.lookupFunction<_RfmCancelNative, _RfmCancelDart>('rfm_cancel');
      return worker;
    } catch (e) {
      worker._replies.close();
      if (e is RangefindException) rethrow;
      throw RangefindException(e.toString());
    }
  }

  void _receive(dynamic event) {
    if (event is _Ready) {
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
    } else if (event is RangefindException) {
      if (!_ready.isCompleted) _ready.completeError(event);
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
      if (!_done.isCompleted) _done.complete();
    }
  }

  void cancel(int requestId) {
    if (!_closing && requestId != 0) {
      _cancelFn?.call(_handle, requestId);
    }
  }

  Future<Object?> request(
    String method,
    Map<String, Object?> params, {
    RangefindCancelToken? cancelToken,
  }) async {
    if (_closing) throw StateError('Rangefind is closed');
    if (cancelToken?.isCancelled ?? false) {
      throw const RangefindException('Request cancelled',
          code: 'RANGEFIND_CANCELLED');
    }
    final id = _next++;
    final reqId = cancelToken != null ? (_nextReqId?.call() ?? 0) : 0;
    final result = Completer<Object?>();
    if (cancelToken != null && reqId != 0) {
      cancelToken._attach(() => cancel(reqId));
    }
    _requests.send((id, reqId, method, params));
    _pending[id] = result;
    try {
      return await result.future;
    } finally {
      cancelToken?._detach();
    }
  }

  Future<void> close() {
    if (!_closing) {
      _closing = true;
      _requests.send(null);
    }
    return _done.future;
  }

  // Keep reference clear for analyzer lints.
  // ignore: unused_element
  String? get libraryPath => _libraryPath;
}

Future<void> _run((SendPort, String?) args) async {
  final (replies, libraryPath) = args;
  final requests = ReceivePort();
  _Native? engine;
  // Fail fast in start() when the native library is missing or wrong ABI.
  try {
    engine = _Native(_library(libraryPath));
    replies.send((requests.sendPort, engine._handle));
  } catch (e) {
    requests.close();
    replies.send(e is RangefindException ? e : RangefindException(e.toString()));
    return;
  }
  try {
    await for (final event in requests) {
      if (event == null) break;
      final (id, reqId, method, params) = event as _Call;
      try {
        final value = engine.request(method, params, reqId);
        replies.send((id, true, value));
      } catch (e) {
        replies.send((id, false, e is RangefindException ? e : e.toString()));
      }
    }
  } finally {
    requests.close();
    engine.close();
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
    if (version != 2) {
      throw RangefindException('Unsupported Rangefind ABI version $version');
    }
    _requestBytes = lib
        .lookupFunction<_RfmRequestBytesNative, _RfmRequestBytesDart>(
            'rfm_request_bytes');
    _freeBytes = lib.lookupFunction<_RfmFreeBytesNative, _RfmFreeBytesDart>(
        'rfm_free_bytes');
    _close = lib
        .lookupFunction<Void Function(Uint64), void Function(int)>('rfm_close');
    _handle =
        lib.lookupFunction<Uint64 Function(), int Function()>('rfm_new')();
    if (_handle == 0) throw const RangefindException('Could not create engine');
  }

  static final _utf8Encoder = JsonUtf8Encoder();
  late final int _handle;
  late final _RfmRequestBytesDart _requestBytes;
  late final _RfmFreeBytesDart _freeBytes;
  late final void Function(int) _close;

  Object? request(
      String method, Map<String, Object?> params, int requestId) {
    final Uint8List encoded =
        _utf8Encoder.convert({'method': method, 'params': params}) as Uint8List;
    final input = malloc<Uint8>(encoded.length);
    try {
      input.asTypedList(encoded.length).setAll(0, encoded);
      final output = _requestBytes(_handle, input, encoded.length, requestId);
      if (output.ptr == nullptr) {
        throw const RangefindException('Null native reply');
      }
      try {
        final response = jsonDecode(
                utf8.decode(output.ptr.asTypedList(output.len)))
            as Map<String, dynamic>;
        if (response['ok'] != true) {
          throw RangefindException(
            response['error']?.toString() ?? 'Native request failed',
            code: response['code'] as String?,
            minimumVersion: response['minimumVersion'] as String?,
          );
        }
        return response['value'];
      } finally {
        _freeBytes(output);
      }
    } finally {
      malloc.free(input);
    }
  }

  void close() => _close(_handle);
}
