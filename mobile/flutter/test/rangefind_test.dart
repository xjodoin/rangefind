import 'dart:io';

import 'package:flutter_test/flutter_test.dart';
import 'package:rangefind/rangefind.dart';

void main() {
  final ext = Platform.isMacOS ? 'dylib' : 'so';
  final native = File(Platform.environment['RANGEFIND_MOBILE_LIBRARY'] ??
          '../artifacts/host/librangefind_mobile.$ext')
      .absolute;
  final index = Directory(Platform.environment['RANGEFIND_TEST_INDEX'] ??
          '../../examples/basic/public/rangefind')
      .absolute;
  Future<Rangefind> open() => Rangefind.open(
        baseUrl: index.path,
        libraryPath: native.path,
        cacheBudgetBytes: 8 * 1024 * 1024,
      );

  test('input errors and native load failures complete the open future',
      () async {
    await expectLater(Rangefind.open(baseUrl: ''), throwsArgumentError);
    await expectLater(Rangefind.open(baseUrl: 'x', cacheBudgetBytes: -1),
        throwsArgumentError);
    await expectLater(
        Rangefind.open(
            baseUrl: index.path, libraryPath: '${native.path}.missing'),
        throwsA(isA<RangefindException>()));
  });

  test('live ABI v2 session, device, pulseMesh, and cancel smoke test',
      () async {
    final client = await Rangefind.session(libraryPath: native.path);
    addTearDown(client.close);
    final info = await client.init({'routeBase': ''});
    expect(info['routing'], false);
    final identity = await client.device('load', {'name': 'Québec 🚆'})
        as RangefindJson;
    expect(identity['minted'], true);
    expect(identity['name'], 'Québec 🚆');
    final card = await client.device('card') as RangefindJson;
    expect(card['publicKey'], identity['publicKey']);
    expect(card.containsKey('privateKey'), isFalse);
    final status = await client.pulseMesh('status');
    expect(status['contributing'], false);
    final token = RangefindCancelToken()..cancel();
    await expectLater(
        client.pulseMesh('status', const {}, token),
        throwsA(isA<RangefindException>()
            .having((e) => e.isCancelled, 'isCancelled', true)));
    // Verify incompatible index check over ABI v2 byte buffers.
    final dir = await Directory.systemTemp.createTemp('rf-abi2-upgrade');
    addTearDown(() => dir.delete(recursive: true));
    await File('${dir.path}/manifest.min.json')
        .writeAsString('{"min_rangefind_version":"99.0.0"}');
    await expectLater(
        Rangefind.open(
            baseUrl: dir.path,
            libraryPath: native.path,
            manifest: {'min_rangefind_version': '99.0.0'}),
        throwsA(isA<RangefindException>()
            .having((e) => e.code, 'code', 'RANGEFIND_INDEX_INCOMPATIBLE')
            .having((e) => e.minimumVersion, 'minimumVersion', '99.0.0')));
  }, skip: native.existsSync() ? false : 'Build mobile/build.sh host first');

  group('host ABI and native index', () {
    test('index upgrade survives the worker boundary', () async {
      final dir = await Directory.systemTemp.createTemp('rangefind-upgrade');
      addTearDown(() => dir.delete(recursive: true));
      await File('${dir.path}/manifest.min.json')
          .writeAsString('{"min_rangefind_version":"99.0.0"}');
      await expectLater(
          Rangefind.open(baseUrl: dir.path, libraryPath: native.path),
          throwsA(isA<RangefindException>()
              .having((e) => e.code, 'code', 'RANGEFIND_INDEX_INCOMPATIBLE')
              .having((e) => e.minimumVersion, 'minimumVersion', '99.0.0')
              .having(
                  (e) => e.message, 'message', contains('Update Rangefind'))));
    });

    test('search, suggestions, counts and mixed filter values', () async {
      final engine = await open();
      addTearDown(engine.close);
      expect(engine.total, 5);
      final result = await engine.search({'q': 'static search'});
      expect((result['results'] as List).first['id'], '1');
      expect((await engine.count({'q': 'static search'}))['total'], 3);
      final suggestions = await engine.suggest({'q': 'sta', 'hydrate': true});
      expect((suggestions['suggestions'] as List).first['text'],
          'Static search without servers');
      final filtered = await engine.search({
        'q': 'static search',
        'filters': {
          'booleans': {'featured': false}
        }
      });
      expect((filtered['results'] as List).single['id'], '5');
    });

    test('errors do not poison the worker or another handle', () async {
      final engine = await open();
      addTearDown(engine.close);
      final second = await open();
      addTearDown(second.close);
      await expectLater(
          engine.request('unknown.method'), throwsA(isA<RangefindException>()));
      await expectLater(engine.request('open'), throwsArgumentError);
      await expectLater(
          engine.search({'q': double.nan}), throwsA(isA<RangefindException>()));
      expect(await engine.search({'q': 'Montréal 🗺'}), contains('results'));
      await engine.close();
      expect((await second.search({'q': 'static'}))['total'], isNot(0));
    });

    test('close drains queued calls and rejects new calls', () async {
      final engine = await open();
      final pending = Future.wait(
          List.generate(20, (i) => engine.search({'q': 'static search'})));
      final closed = engine.close();
      await expectLater(engine.search({'q': 'static'}), throwsStateError);
      for (final response in await pending) {
        expect((response['results'] as List).first['id'], '1');
      }
      await closed;
      await engine.close();
    });

    test('native navigation and device keys work without a search host',
        () async {
      final client = await Rangefind.session(libraryPath: native.path);
      addTearDown(client.close);
      final info =
          await client.request('init', {'routeBase': ''}) as RangefindJson;
      expect(info['routing'], false);
      final identity =
          await client.request('device', {'action': 'load', 'name': 'Québec'})
              as RangefindJson;
      expect(identity['minted'], true);
      final card =
          await client.request('device', {'action': 'card'}) as RangefindJson;
      expect(card['publicKey'], identity['publicKey']);
      expect(card.containsKey('privateKey'), isFalse);
      expect(card['rows'], isNotEmpty);
      final status = await client.pulseMesh('status');
      expect(status['contributing'], false);
      final token = RangefindCancelToken()..cancel();
      await expectLater(
          client.pulseMesh('status', const {}, token),
          throwsA(isA<RangefindException>()
              .having((e) => e.isCancelled, 'isCancelled', true)));
    });

    test('failed opens release their worker', () async {
      await expectLater(
          Rangefind.open(
              baseUrl: '${index.path}/missing-index', libraryPath: native.path),
          throwsA(isA<RangefindException>()));
    });
  },
      skip: native.existsSync() && index.existsSync()
          ? false
          : 'Build mobile/build.sh host and examples/basic first');
}
