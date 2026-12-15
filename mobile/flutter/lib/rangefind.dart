/// Off-main-isolate access to the Rangefind Rust engine.
library;

import 'dart:async';

import 'src/worker.dart';

export 'src/worker.dart' show RangefindException;

/// JSON object accepted and returned by Rangefind.
typedef RangefindJson = Map<String, Object?>;

/// A single search engine. Reuse it for a screen or session, and await [close]
/// when finished. Each instance owns its own worker and native cache.
final class Rangefind {
  Rangefind._(this._worker, this.info) {
    _cleanup.attach(this, _worker, detach: this);
  }

  static final _cleanup = Finalizer<EngineWorker>((worker) {
    unawaited(worker.close());
  });

  final EngineWorker _worker;

  /// Metadata returned by the native open operation, including attribution.
  final RangefindJson info;
  int get total => (info['total'] as num).toInt();
  Object? get attribution => info['attribution'];
  Object? get license => info['license'];

  late final osm = RangefindOsm._(this);

  /// Starts an independent session for routing or identity operations
  /// without downloading a search manifest.
  static Future<Rangefind> session({String? libraryPath}) async {
    final worker = await EngineWorker.start(libraryPath);
    return Rangefind._(worker, const {'total': 0});
  }

  /// Opens an index directory or an HTTPS index URL. The optional library
  /// path is only needed for host testing outside Android and iOS.
  static Future<Rangefind> open({
    required String baseUrl,
    int? cacheBudgetBytes,
    String? libraryPath,
  }) async {
    if (baseUrl.trim().isEmpty) {
      throw ArgumentError.value(
          baseUrl, 'baseUrl', 'Expected an index location');
    }
    if (cacheBudgetBytes != null && cacheBudgetBytes < 0) {
      throw ArgumentError.value(cacheBudgetBytes, 'cacheBudgetBytes');
    }
    final worker = await EngineWorker.start(libraryPath);
    try {
      final info = await worker.request('open', {
        'baseUrl': baseUrl,
        if (cacheBudgetBytes != null) 'cacheBudgetBytes': cacheBudgetBytes,
      });
      return Rangefind._(worker, Map.unmodifiable(info as RangefindJson));
    } catch (_) {
      await worker.close();
      rethrow;
    }
  }

  /// Calls the native JSON API. Supply only JSON-compatible parameters.
  Future<Object?> request(String method,
      [RangefindJson params = const {}]) async {
    if (method == 'open' || method == 'close') {
      throw ArgumentError.value(
          method, 'method', 'Use Rangefind.open or close');
    }
    return _worker.request(method, params);
  }

  Future<RangefindJson> _object(String method, RangefindJson params) async =>
      (await request(method, params)) as RangefindJson;

  Future<RangefindJson> search(RangefindJson params) =>
      _object('search', params);
  Future<RangefindJson> suggest(RangefindJson params) =>
      _object('suggest', params);
  Future<RangefindJson> count(RangefindJson params) => _object('count', params);
  Future<RangefindJson> vectorSearch(RangefindJson params) =>
      _object('vectorSearch', params);

  /// Completes previously submitted requests, then releases the handle.
  /// Calling this more than once is safe.
  Future<void> close() {
    _cleanup.detach(this);
    return _worker.close();
  }
}

/// OSM operations on the same index and native cache as the parent engine.
final class RangefindOsm {
  RangefindOsm._(this._engine);

  final Rangefind _engine;

  Future<RangefindJson> search(RangefindJson params) =>
      _engine._object('osm.search', params);
  Future<RangefindJson> suggest(RangefindJson params) =>
      _engine._object('osm.suggest', params);
  Future<Object?> reverseGeocode(RangefindJson params) =>
      _engine.request('osm.reverseGeocode', params);
  Future<Object?> resolveSuggestion(RangefindJson params) =>
      _engine.request('osm.resolveSuggestion', params);
}
