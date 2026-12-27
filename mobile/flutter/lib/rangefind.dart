/// Off-main-isolate access to the Rangefind Rust engine (ABI v2).
library;

import 'dart:async';

import 'src/worker.dart';

export 'src/worker.dart' show RangefindCancelToken, RangefindException;

/// JSON object accepted and returned by Rangefind.
typedef RangefindJson = Map<String, Object?>;

/// A single search, routing, and PulseMesh engine session. Reuse it across
/// requests, and await [close] when finished.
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
  late final places = RangefindPlaces._(this);

  /// Starts an independent session for routing or identity operations
  /// without downloading a search manifest.
  static Future<Rangefind> session({String? libraryPath}) async {
    final worker = await EngineWorker.start(libraryPath);
    return Rangefind._(worker, const {'total': 0});
  }

  /// Opens an index directory or an HTTPS index URL. Pass [cacheDir] to
  /// persist immutable content-addressed range reads on disk (mutable
  /// manifests are never cached).
  static Future<Rangefind> open({
    required String baseUrl,
    int? cacheBudgetBytes,
    String? cacheDir,
    int? diskCacheBudgetBytes,
    RangefindJson? manifest,
    String? libraryPath,
  }) async {
    if (baseUrl.trim().isEmpty) {
      throw ArgumentError.value(
          baseUrl, 'baseUrl', 'Expected an index location');
    }
    if (cacheBudgetBytes != null && cacheBudgetBytes < 0) {
      throw ArgumentError.value(cacheBudgetBytes, 'cacheBudgetBytes');
    }
    if (diskCacheBudgetBytes != null && diskCacheBudgetBytes < 0) {
      throw ArgumentError.value(diskCacheBudgetBytes, 'diskCacheBudgetBytes');
    }
    final worker = await EngineWorker.start(libraryPath);
    try {
      final info = await worker.request('open', {
        'baseUrl': baseUrl,
        if (cacheBudgetBytes != null) 'cacheBudgetBytes': cacheBudgetBytes,
        if (cacheDir != null && cacheDir.isNotEmpty) 'cacheDir': cacheDir,
        if (diskCacheBudgetBytes != null)
          'diskCacheBudgetBytes': diskCacheBudgetBytes,
        if (manifest != null) 'manifest': manifest,
      });
      return Rangefind._(worker, Map.unmodifiable(info as RangefindJson));
    } catch (_) {
      await worker.close();
      rethrow;
    }
  }

  /// Calls the native JSON API. Supply only JSON-compatible parameters.
  Future<Object?> request(
    String method, [
    RangefindJson params = const {},
    RangefindCancelToken? cancelToken,
  ]) async {
    if (method == 'open' || method == 'close') {
      throw ArgumentError.value(
          method, 'method', 'Use Rangefind.open or close');
    }
    return _worker.request(method, params, cancelToken: cancelToken);
  }

  Future<RangefindJson> _object(
    String method,
    RangefindJson params, {
    RangefindCancelToken? cancelToken,
  }) async =>
      (await request(method, params, cancelToken)) as RangefindJson;

  Future<RangefindJson> search(RangefindJson params,
          {RangefindCancelToken? cancelToken}) =>
      _object('search', params, cancelToken: cancelToken);
  Future<RangefindJson> suggest(RangefindJson params,
          {RangefindCancelToken? cancelToken}) =>
      _object('suggest', params, cancelToken: cancelToken);
  Future<RangefindJson> count(RangefindJson params,
          {RangefindCancelToken? cancelToken}) =>
      _object('count', params, cancelToken: cancelToken);
  Future<RangefindJson> vectorSearch(RangefindJson params,
          {RangefindCancelToken? cancelToken}) =>
      _object('vectorSearch', params, cancelToken: cancelToken);

  Future<RangefindJson> geoContains({
    required double lat,
    required double lon,
    double marginMeters = 50,
    List<String> layers = const [],
    List<String> kinds = const [],
    bool includeGeometry = false,
    RangefindCancelToken? cancelToken,
  }) =>
      _object(
        'geoContains',
        {
          'lat': lat,
          'lon': lon,
          'marginMeters': marginMeters,
          'includeGeometry': includeGeometry,
          if (layers.isNotEmpty) 'layers': layers,
          if (kinds.isNotEmpty) 'kinds': kinds,
        },
        cancelToken: cancelToken,
      );

  Future<RangefindJson> geoIntersects({
    required List<double> bbox,
    List<String> layers = const [],
    List<String> kinds = const [],
    double toleranceDegrees = 0,
    int? limit,
    RangefindCancelToken? cancelToken,
  }) =>
      _object(
        'geoIntersects',
        {
          'bbox': bbox,
          'toleranceDegrees': toleranceDegrees,
          if (layers.isNotEmpty) 'layers': layers,
          if (kinds.isNotEmpty) 'kinds': kinds,
          if (limit != null) 'limit': limit,
        },
        cancelToken: cancelToken,
      );

  Future<RangefindJson> init(RangefindJson params,
          {RangefindCancelToken? cancelToken}) =>
      _object('init', params, cancelToken: cancelToken);

  Future<RangefindJson> useRouteBase(RangefindJson params,
          {RangefindCancelToken? cancelToken}) =>
      _object('useRouteBase', params, cancelToken: cancelToken);

  Future<RangefindJson> regionFiles(String baseUrl,
          {String? routeProfile, RangefindCancelToken? cancelToken}) =>
      _object(
        'regionFiles',
        {
          'baseUrl': baseUrl,
          if (routeProfile != null) 'routeProfile': routeProfile,
        },
        cancelToken: cancelToken,
      );

  Future<RangefindJson> snap({
    required double lat,
    required double lon,
    RangefindCancelToken? cancelToken,
  }) =>
      _object('snap', {'lat': lat, 'lon': lon}, cancelToken: cancelToken);

  Future<RangefindJson> route({
    required double fromLat,
    required double fromLon,
    required double toLat,
    required double toLon,
    int alternatives = 0,
    bool avoidTolls = false,
    bool avoidFerries = false,
    double? fromHeading,
    String? departureTime,
    RangefindCancelToken? cancelToken,
  }) =>
      _object(
        'route',
        {
          'from': {'lat': fromLat, 'lon': fromLon},
          'to': {'lat': toLat, 'lon': toLon},
          'alternatives': alternatives,
          if (avoidTolls || avoidFerries)
            'avoid': {'tolls': avoidTolls, 'ferries': avoidFerries},
          if (fromHeading != null) 'fromHeading': fromHeading,
          if (departureTime != null) 'departureTime': departureTime,
        },
        cancelToken: cancelToken,
      );

  Future<Object?> device(
    String action, [
    RangefindJson params = const {},
    RangefindCancelToken? cancelToken,
  ]) =>
      request('device', {...params, 'action': action}, cancelToken);

  Future<RangefindJson> pulseMesh(
    String action, [
    RangefindJson params = const {},
    RangefindCancelToken? cancelToken,
  ]) =>
      _object('pulseMesh', {...params, 'action': action},
          cancelToken: cancelToken);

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

  Future<RangefindJson> search(RangefindJson params,
          {RangefindCancelToken? cancelToken}) =>
      _engine._object('osm.search', params, cancelToken: cancelToken);
  Future<RangefindJson> suggest(RangefindJson params,
          {RangefindCancelToken? cancelToken}) =>
      _engine._object('osm.suggest', params, cancelToken: cancelToken);
  Future<Object?> reverseGeocode(RangefindJson params,
          {RangefindCancelToken? cancelToken}) =>
      _engine.request('osm.reverseGeocode', params, cancelToken);
  Future<Object?> resolveSuggestion(RangefindJson params,
          {RangefindCancelToken? cancelToken}) =>
      _engine.request('osm.resolveSuggestion', params, cancelToken);
}

/// Compact Wayfind places API sharing the parent engine and native cache.
final class RangefindPlaces {
  RangefindPlaces._(this._engine);

  final Rangefind _engine;

  Future<RangefindJson> search(
    String query, {
    double? anchorLat,
    double? anchorLon,
    int size = 20,
    List<String> shards = const [],
    RangefindCancelToken? cancelToken,
  }) =>
      _engine._object(
        'places.search',
        {
          'q': query,
          if (anchorLat != null && anchorLon != null)
            'anchor': {'lat': anchorLat, 'lon': anchorLon},
          'size': size,
          if (shards.isNotEmpty) 'shards': shards,
        },
        cancelToken: cancelToken,
      );

  Future<RangefindJson> suggest(
    String query, {
    double? anchorLat,
    double? anchorLon,
    int? inputOffset,
    RangefindCancelToken? cancelToken,
  }) =>
      _engine._object(
        'places.suggest',
        {
          'q': query,
          if (anchorLat != null && anchorLon != null)
            'anchor': {'lat': anchorLat, 'lon': anchorLon},
          if (inputOffset != null) 'inputOffset': inputOffset,
        },
        cancelToken: cancelToken,
      );

  Future<RangefindJson> reverse({
    required double lat,
    required double lon,
    RangefindCancelToken? cancelToken,
  }) =>
      _engine._object(
        'places.reverse',
        {'lat': lat, 'lon': lon},
        cancelToken: cancelToken,
      );
}
