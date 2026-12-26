import 'dart:async';
import 'dart:developer' show Timeline;
import 'dart:ffi' show NativePort;
import 'dart:io';
import 'dart:isolate';
import 'dart:math';
import 'dart:typed_data';

import 'package:dox_io/libc.dart' as c;
import 'package:dox_postgres_native/dox_postgres_native.dart';
import 'package:dox_postgres_native/src/engine/hosts.dart';
import 'package:dox_postgres_native/src/engine/keeper.dart';
import 'package:dox_postgres_native/src/engine/login.dart';
import 'package:dox_postgres_native/src/pool.dart' show debugKeeperMessages;
import 'package:test/test.dart';

import 'fake_server.dart';
import 'tls_server.dart';

// Postgres like in CI. DB_PORT=5472 dart test, for another port.
String host = Platform.environment['DB_HOST'] ?? 'localhost';
int port = int.parse(Platform.environment['DB_PORT'] ?? '5432');

/// null: plain text, else the file of the CA
String? ca;

PgNativePool openPool(
  String app,
  int max, [
  Duration timeout = const Duration(seconds: 300),
  CountingProxy? proxy,
]) => PgNativePool.open(
  host: proxy == null ? host : 'localhost',
  port: proxy?.port ?? port,
  user: 'postgres',
  password: 'postgres',
  database: 'postgres',
  maxConnections: max,
  applicationName: app,
  requestTimeout: timeout,
  sslMode: ca == null ? 'disable' : 'verify-full',
  sslRootCert: ca,
);

late PgNativePool watcher;

/// The connections of [app] the server has now.
Future<int> count(String app) async {
  PgNativeResult r = await watcher.query(
    'SELECT count(*) AS n FROM pg_stat_activity WHERE application_name = @a',
    parameters: <String, String>{'a': app},
  );
  return r.rows.single['n'] as int;
}

/// Waits until [app] has [n] connections, for up to 5 s.
Future<void> settle(String app, int n) async {
  for (int i = 0; i < 100; i++) {
    if (await count(app) == n) return;
    await Future<void>.delayed(const Duration(milliseconds: 50));
  }
  expect(await count(app), n);
}

/// The sockets of this process, or -1 when the OS does not say it.
int sockets() {
  if (Platform.isLinux) {
    int found = 0;
    for (FileSystemEntity e in Directory('/proc/self/fd').listSync()) {
      try {
        if (Link(e.path).targetSync().startsWith('socket:')) found++;
      } on FileSystemException {
        // it closed since
      }
    }
    return found;
  }
  return -1;
}

/// Starts [main] of a small program in an isolate group of its own.
Future<Isolate> spawnGroup(String main, Object? message) async =>
    Isolate.spawnUri(
      Uri.dataFromString(
        "import 'dart:async'; import 'dart:isolate';"
        "import 'package:dox_postgres_native/dox_postgres_native.dart';"
        "import 'package:dox_postgres_native/src/engine/keeper.dart';"
        'Future<void> main(List<String> a, Object? message) async {'
        'List<Object?> m = message as List<Object?>; $main }',
        mimeType: 'application/dart',
      ),
      const <String>[],
      message,
      packageConfig: await Isolate.packageConfig,
    );

void _finder(List<Object> args) =>
    (args[0] as SendPort).send(KeeperPort.find(args[1] as String));

/// Queries on all connections that it can get, until somebody kills it.
Future<void> _busy(List<Object> args) async {
  PgNativePool pool = PgNativePool.fromHandle(args[0] as int);
  await Future.wait(<Future<Object?>>[
    for (int i = 0; i < 3; i++) pool.query('SELECT pg_sleep(0.05)'),
  ]);
  (args[1] as SendPort).send('busy');
  while (true) {
    await Future.wait(<Future<Object?>>[
      for (int i = 0; i < 9; i++) pool.query('SELECT pg_sleep(0.001)'),
    ]);
  }
}

void main() {
  group('plain text:', () {
    setUpAll(() => watcher = openPool('dpg_keeper_watcher', 2));
    tearDownAll(() => watcher.close());
    _connections();
  });

  group('TLS:', () {
    TlsServer? server;
    setUpAll(() async {
      server = await TlsServer.start();
      if (server == null) return;
      host = 'localhost';
      port = server!.port;
      ca = server!.file('ca.crt');
      watcher = openPool('dpg_keeper_watcher', 2);
    });
    tearDownAll(() {
      if (server != null) watcher.close();
      return server?.stop();
    });
    _connections(() => server != null);
  });

  group('keeper:', _keeper);
}

void _keeper() {
  setUpAll(() {
    host = Platform.environment['DB_HOST'] ?? 'localhost';
    port = int.parse(Platform.environment['DB_PORT'] ?? '5432');
    ca = null;
    watcher = openPool('dpg_keeper_watcher', 2);
  });
  tearDownAll(() => watcher.close());

  test('isolates of many groups that start at once find one keeper', () async {
    String name = 'DOX_PGTEST_RACE';
    ReceivePort answers = ReceivePort();
    List<Object> args = <Object>[answers.sendPort, name];
    await Future.wait(<Future<Isolate>>[
      for (int i = 0; i < 4; i++) Isolate.spawn(_finder, args),
      for (int i = 0; i < 4; i++)
        spawnGroup(
          '(m[0] as SendPort).send(KeeperPort.find(m[1] as String));',
          args,
        ),
    ]);
    List<Object?> found = await answers
        .take(8)
        .toList()
        .timeout(const Duration(seconds: 30));
    expect(found.toSet(), hasLength(1));
    expect(KeeperPort.find(name), found.first);
    // it lives on after the isolate that started it
    expect(KeeperPort.post(found.first! as int, 0), isTrue);
  });

  test('a dead keeper: the next one takes its place', () {
    String name = 'DOX_PGTEST_DEAD';
    RawReceivePort dead = RawReceivePort();
    int number = dead.sendPort.nativePort;
    dead.close();
    expect(KeeperPort.publish(name, 0, number), number);
    int found = KeeperPort.find(name);
    expect(found, isNot(number));
    expect(KeeperPort.find(name), found);
    // the first one stays
    expect(KeeperPort.publish(name, 0, 5), number);
  });

  test('settings go to another isolate as they are', () {
    PoolSettings a = PoolSettings(
      LoginConfig(
        host: 'h\x00"é',
        port: 1,
        user: 'ü',
        password: r'\"',
        database: 'd',
        options: 'o',
      ),
      max: 3,
      timeout: 4,
      maxAge: 5,
      idle: 6,
      sslMode: 'require',
      rootCert: 'c:\\x',
    );
    expect(a.key, isNot(contains('\x00')));
    PoolSettings b = PoolSettings.parse(a.key);
    expect(b.key, a.key);
    expect(b.config.host, a.config.host);
    expect(() => PoolSettings.parse('[1]'), throwsFormatException);
  });

  test('messages of a bad form do nothing', () async {
    PgNativePool pool = openPool('dpg_bad_$pid', 1);
    int keeper = KeeperPort.find();
    for (Object bad in <Object>[
      7,
      'x',
      <Object>[],
      <Object>[Say.open, 1],
      <Object>[Say.open, 1, 2, 3],
      <Object>[Say.want, 1, 1, -5],
      <Object>[Say.lost, 1, 1],
      <Object>[Say.close, 1, pool.handle],
      <Object>[99, 1, 2],
    ]) {
      expect(KeeperPort.post(keeper, bad), isTrue);
    }
    expect((await pool.query('SELECT 1 AS n')).rows.single['n'], 1);
    pool.close();
  });

  test('a handle works in another isolate group', () async {
    String app = 'dpg_group_$pid';
    PgNativePool pool = openPool(app, 2);
    ReceivePort answers = ReceivePort();
    await spawnGroup(
      'PgNativePool p = PgNativePool.fromHandle(m[1] as int);'
      "(m[0] as SendPort).send((await p.query('SELECT 5 AS n'))"
      ".rows.single['n']);",
      <Object>[answers.sendPort, pool.handle],
    );
    expect(await answers.first.timeout(const Duration(seconds: 20)), 5);
    pool.close();
    await settle(app, 0);
  });

  test('two handles of one pool share its connections', () async {
    String app = 'dpg_two_$pid';
    PgNativePool pool = openPool(app, 1);
    ReceivePort fromChild = ReceivePort();
    StreamIterator<Object?> msgs = StreamIterator<Object?>(fromChild);
    await Isolate.spawn(_opener, <Object>[app, fromChild.sendPort]);
    expect(await msgs.moveNext(), isTrue);
    int other = (msgs.current as List<Object?>)[0] as int;
    SendPort toChild = (msgs.current as List<Object?>)[1] as SendPort;
    expect(other, isNot(pool.handle));
    // the only connection goes to one of them: the other one must use it too
    PgNativePool same = PgNativePool.fromHandle(other);
    List<PgNativeResult> all = await Future.wait(<Future<PgNativeResult>>[
      for (int i = 0; i < 5; i++) ...<Future<PgNativeResult>>[
        pool.query('SELECT 1 AS n'),
        same.query('SELECT 1 AS n'),
      ],
    ]).timeout(const Duration(seconds: 5));
    expect(all, hasLength(10));
    // the pool stays open until the last isolate closed it
    pool.close();
    expect((await same.query('SELECT 2 AS n')).rows.single['n'], 2);
    // its handle still works, also for an isolate that did not use it yet
    PgNativePool old = PgNativePool.fromHandle(pool.handle);
    expect((await old.query('SELECT 4 AS n')).rows.single['n'], 4);
    PgNativePool again = openPool(app, 1);
    expect((await again.query('SELECT 3 AS n')).rows.single['n'], 3);
    again.close();
    toChild.send('close');
    await settle(app, 0);
    await msgs.cancel();
  });

  test('a parked connection goes out again only while it is fine', () async {
    // this test is a link itself, and the server too
    ServerSocket server = await ServerSocket.bind('127.0.0.1', 0);
    StreamIterator<Socket> clients = StreamIterator<Socket>(server);
    ReceivePort port = ReceivePort();
    StreamIterator<Object?> answers = StreamIterator<Object?>(port);
    int keeper = KeeperPort.find('DOX_PGTEST_PARK');
    int me = port.sendPort.nativePort;
    PoolSettings settings(int idle) => PoolSettings(
      LoginConfig(
        host: '127.0.0.1',
        port: server.port,
        user: 'u',
        password: '',
        database: 'd',
        options: '',
      ),
      max: 1,
      timeout: 1000000,
      maxAge: 0,
      idle: idle,
      sslMode: 'disable',
      rootCert: '',
    );
    Future<List<Object?>> next(int kind) async {
      while (await answers.moveNext().timeout(const Duration(seconds: 5))) {
        List<Object?> message = answers.current as List<Object?>;
        if (message[0] == kind) return message;
      }
      throw StateError('no message');
    }

    KeeperPort.post(keeper, <Object>[Say.hello, me, 5, port.sendPort]);
    SendPort to = (await next(Say.welcome))[1] as SendPort;
    to.send(<Object>[Say.ready, me]);
    to.send(<Object>[Say.open, me, 1, settings(0).key]);
    int pool = (await next(Say.pool))[2] as int;
    void want() => to.send(<Object>[Say.want, me, pool, 0, 1, false]);
    void give(Object? slot, [Uint8List? fresh]) => to.send(<Object?>[
      Say.give,
      me,
      slot,
      Timeline.now,
      false,
      <Object?>[1, 2, 3],
      fresh ?? Uint8List(8),
    ]);

    want();
    List<Object?> grant = await next(Say.grant);
    await clients.moveNext();
    Socket client = clients.current;
    int option(int level, int name) {
      Uint8List value = Uint8List(4);
      expect(c.getOption(grant[3]! as int, level, name, value), 0);
      return ByteData.sublistView(value).getInt32(0, Endian.host);
    }

    expect(option(c.solSocket, c.soKeepAlive), isNot(0));
    expect(option(c.ipprotoTcp, c.tcpKeepIdle), 60);
    expect(option(c.ipprotoTcp, c.tcpKeepInterval), 10);
    expect(option(c.ipprotoTcp, c.tcpKeepCount), 6);
    give(grant[2]);
    want();
    List<Object?> take = await next(Say.take);
    expect(take[2], isNot(grant[2]), reason: 'another slot');
    expect(take[3], grant[3], reason: 'the same socket');
    expect(take[9], <int>[1, 2, 3]);
    expect(take[11], 8, reason: 'the statements');
    // the old slot is no slot any more
    to.send(<Object?>[Say.lost, me, grant[2], false, false, false]);
    // bytes that came while it is parked: another one opens
    give(take[2]);
    client.add(<int>[1]);
    await client.flush();
    client.listen(null, onDone: client.destroy);
    await Future<void>.delayed(const Duration(milliseconds: 100));
    want();
    grant = await next(Say.grant);
    await clients.moveNext();
    // it had to wait for the end of the other one, see [Say.full]
    to.send(<Object>[Say.calm, me, pool]);
    // the server closed it
    give(grant[2]);
    clients.current.destroy();
    await Future<void>.delayed(const Duration(milliseconds: 100));
    want();
    grant = await next(Say.grant);
    await clients.moveNext();
    // The keeper can not keep these statements, and can not read these
    // settings. Both times it goes on, and the slot gets free.
    to.send(<Object>[Say.calm, me, pool]);
    give(grant[2], Uint8List(3));
    to.send(<Object>[Say.open, me, 9, 'no settings']);
    clients.current.listen(null, onDone: clients.current.destroy);
    want();
    await next(Say.grant);
    await clients.moveNext();
    to.send(<Object>[Say.close, me, 1]);
    await next(Say.shut);

    // over its idle time: it closes with no message
    to.send(<Object>[Say.open, me, 2, settings(200000).key]);
    pool = (await next(Say.pool))[2] as int;
    want();
    grant = await next(Say.grant);
    await clients.moveNext();
    give(grant[2]);
    Stopwatch time = Stopwatch()..start();
    await clients.current.drain<void>().timeout(const Duration(seconds: 3));
    expect(time.elapsedMilliseconds, greaterThan(100));
    to.send(<Object>[Say.exit, me]);
    await answers.cancel();
    await clients.cancel();
  });

  test(
    'a connection that moved for nothing closes after its idle time',
    () async {
      String app = 'dpg_idle_$pid';
      PgNativePool pool = PgNativePool.open(
        host: host,
        port: port,
        user: 'postgres',
        password: 'postgres',
        database: 'postgres',
        maxConnections: 1,
        applicationName: app,
        idleTimeout: const Duration(milliseconds: 600),
      );
      await pool.query('SELECT 1');
      ReceivePort fromChild = ReceivePort();
      StreamIterator<Object?> msgs = StreamIterator<Object?>(fromChild);
      await Isolate.spawn(_runner, <Object>[pool.handle, fromChild.sendPort]);
      await msgs.moveNext();
      SendPort toChild = msgs.current as SendPort;
      // it has the connection until this isolate has nothing due any more
      for (int i = 0; i < 8; i++) {
        toChild.send(<Object?>['SELECT 1', null]);
        await msgs.moveNext();
        await Future<void>.delayed(const Duration(milliseconds: 150));
      }
      // it comes here, but its request left
      PgCancelToken token = PgCancelToken();
      Future<void> cancelled = expectLater(
        pool.query('SELECT 1', cancelToken: token),
        throwsA(isA<PgQueryCancelledException>()),
      );
      await Future<void>.delayed(Duration.zero);
      token.cancel();
      await cancelled;
      await Future<void>.delayed(const Duration(milliseconds: 200));
      expect(await count(app), 1);
      await Future<void>.delayed(const Duration(milliseconds: 1000));
      expect(await count(app), 0);
      toChild.send(null);
      await msgs.cancel();
      pool.close();
    },
  );

  test('the last good addresses stay while no lookup works', () async {
    List<InternetAddress> good = <InternetAddress>[
      InternetAddress.loopbackIPv4,
    ];
    List<InternetAddress> other = <InternetAddress>[
      InternetAddress.loopbackIPv6,
    ];
    List<InternetAddress>? answer;
    int lookups = 0;
    Hosts hosts = Hosts(() async {
      lookups++;
      return answer ?? (throw const SocketException('no DNS'));
    });
    await expectLater(hosts.get(), throwsA(isA<SocketException>()));
    hosts.stale();
    answer = good;
    expect(await hosts.get(), good);
    answer = null;
    expect(await hosts.get(), good);
    expect(lookups, 2);
    hosts.stale();
    expect(await hosts.get(), good);
    expect(await hosts.get(), good);
    expect(lookups, 3, reason: 'one for each connect that failed');
    hosts.stale();
    answer = other;
    expect(await hosts.get(), other);
  });

  test('a connection with a part of a message does not move', () async {
    List<int> status = FakeServer.message(
      'S',
      'application_name\x00x\x00'.codeUnits,
    );
    int queries = 0;
    FakeServer server = await FakeServer.start((
      Socket client,
      int number,
      int step,
      Uint8List b,
    ) async {
      if (step == 0) return client.add(FakeServer.login);
      if (++queries > 1) {
        // after the rest of the message
        await Future<void>.delayed(const Duration(milliseconds: 400));
        return client.add(FakeServer.done);
      }
      // the other isolate waits by then
      await Future<void>.delayed(const Duration(milliseconds: 500));
      client.add(<int>[...FakeServer.done, ...status.take(7)]);
      await Future<void>.delayed(const Duration(milliseconds: 200));
      client.add(status.sublist(7));
    });
    PgNativePool pool = PgNativePool.open(
      host: '127.0.0.1',
      port: server.port,
      user: 'u',
      database: 'd',
      maxConnections: 1,
    );
    Future<PgNativeResult> first = pool.query('SELECT 1');
    ReceivePort done = ReceivePort();
    await Isolate.spawn(_once, <Object>[pool.handle, done.sendPort]);
    await first;
    expect(await done.first.timeout(const Duration(seconds: 3)), 'ok');
    expect(server.connections, 1, reason: 'it moved after the message');
    pool.close();
    await server.stop();
  });

  test('a bad connection of the keeper does not stop a request', () async {
    ProcessResult result = await Process.run(
      Platform.resolvedExecutable,
      <String>['run', 'test/fake_keeper.dart'],
    ).timeout(const Duration(seconds: 60));
    expect('${result.stdout}', contains('ok'), reason: '${result.stderr}');
  });

  for (var (String what, String name) in <(String, String)>[
    ('an address with no answer leaves time for the next one', 'hole'),
    ('a new address is used after the age of a connection', 'failover'),
  ]) {
    test(what, () async {
      ProcessResult result = await Process.run(
        Platform.resolvedExecutable,
        <String>['run', 'test/fake_dns.dart', name],
      ).timeout(const Duration(seconds: 60));
      expect('${result.stdout}', contains('ok'), reason: '${result.stderr}');
    });
  }

  test('a request fails at its own time while its connection starts', () async {
    // no answer to the login
    FakeServer server = await FakeServer.start((_, _, _, _) {});
    PgNativePool pool = PgNativePool.open(
      host: '127.0.0.1',
      port: server.port,
      user: 'u',
      database: 'd',
      maxConnections: 1,
      requestTimeout: const Duration(seconds: 1),
    );
    Matcher late = throwsA(
      isA<PgException>().having(
        (PgException e) => e.message,
        'message',
        contains('timeout, no answer in 1 s'),
      ),
    );
    Stopwatch time = Stopwatch()..start();
    List<Future<void>> first = <Future<void>>[
      expectLater(pool.query('SELECT 1'), late),
      expectLater(pool.begin(), late),
      expectLater(pool.stream('SELECT 1').toList(), late),
    ];
    await Future<void>.delayed(const Duration(milliseconds: 500));
    int from = time.elapsedMilliseconds;
    Future<int> second = expectLater(
      pool.query('SELECT 2'),
      late,
    ).then((_) => time.elapsedMilliseconds - from);
    await Future.wait(first);
    expect(time.elapsedMilliseconds, inInclusiveRange(950, 1400));
    // it came later, so it has its whole time
    expect(await second, inInclusiveRange(950, 1400));
    // the login that nobody waits for closes: the next request has a new one
    int before = server.connections;
    await expectLater(pool.query('SELECT 3'), late);
    expect(server.connections, before + 1);
    pool.close();
    await server.stop();
  });

  test('a request behind a long stream fails at its own time', () async {
    String app = 'dpg_behind_$pid';
    PgNativePool pool = openPool(app, 1, const Duration(seconds: 1));
    Matcher late = throwsA(
      isA<PgException>().having(
        (PgException e) => e.message,
        'message',
        contains('timeout, no answer in 1 s'),
      ),
    );
    int tx = await pool.begin();
    // each chunk comes in time, all of them take 2 s
    Future<int> slow() async {
      int rows = 0;
      await for (PgNativeResult r in pool.stream(
        'SELECT generate_series(1, 8) AS n',
        transaction: tx,
        chunkSize: 1,
      )) {
        rows += r.rows.length;
        await Future<void>.delayed(const Duration(milliseconds: 250));
      }
      return rows;
    }

    Future<int> first = slow();
    Stopwatch time = Stopwatch()..start();
    await expectLater(pool.query('SELECT 1', transaction: tx), late);
    expect(time.elapsedMilliseconds, inInclusiveRange(950, 1500));
    // it was not sent, so the stream and the transaction go on
    expect(await first, 8);
    PgNativeResult next = await pool.query('SELECT 2 AS n', transaction: tx);
    expect(next.rows.single['n'], 2);
    // With no commit the transaction would stay open: the connection closes.
    Future<void> second = expectLater(slow(), late);
    await expectLater(pool.commit(tx), late);
    await second;
    expect((await pool.query('SELECT 3 AS n')).rows.single['n'], 3);
    expect(await count(app), 1);
    pool.close();
    await settle(app, 0);
  });

  test('an isolate that ends before it is ready leaves nothing', () async {
    int keeper = KeeperPort.find('DOX_PGTEST_HELLO');
    ReceivePort port = ReceivePort();
    StreamIterator<Object?> answers = StreamIterator<Object?>(port);
    Future<Object?> hello(SendPort from) async {
      KeeperPort.post(keeper, <Object>[Say.hello, from.nativePort, 5, from]);
      await answers.moveNext().timeout(const Duration(seconds: 5));
      return (answers.current as List<Object?>).first;
    }

    RawReceivePort dead = RawReceivePort();
    KeeperPort.post(keeper, <Object>[
      Say.hello,
      dead.sendPort.nativePort,
      5,
      dead.sendPort,
    ]);
    expect(await hello(port.sendPort), Say.refused, reason: 'the same tag');
    dead.close();
    await Future<void>.delayed(const Duration(milliseconds: 2500));
    expect(await hello(port.sendPort), Say.welcome);
    KeeperPort.post(keeper, <Object>[Say.exit, port.sendPort.nativePort]);
    await answers.cancel();
  });
}

/// What must be the same with TLS. [works]: the server is there.
void _connections([bool Function()? works]) {
  bool skipped() {
    if (works?.call() ?? true) return false;
    markTestSkipped('needs openssl and docker');
    return true;
  }

  test('queries before a close finish, also with no connection yet', () async {
    if (skipped()) return;
    String app = 'dpg_early_$pid';
    PgNativePool pool = openPool(app, 3);
    List<Future<PgNativeResult>> all = <Future<PgNativeResult>>[
      for (int i = 0; i < 20; i++) pool.query('SELECT $i AS n'),
    ];
    pool.close();
    List<PgNativeResult> done = await Future.wait(all);
    for (int i = 0; i < 20; i++) {
      expect(done[i].rows.single['n'], i);
    }
    await settle(app, 0);
  });

  test('a slot that nobody waits for any more goes back', () async {
    if (skipped()) return;
    String app = 'dpg_late_$pid';
    PgNativePool pool = openPool(app, 1);
    ReceivePort fromChild = ReceivePort();
    StreamIterator<Object?> msgs = StreamIterator<Object?>(fromChild);
    Isolate child = await Isolate.spawn(_busyTx, <Object>[
      pool.handle,
      fromChild.sendPort,
    ]);
    expect(await msgs.moveNext(), isTrue);
    PgCancelToken token = PgCancelToken();
    Future<void> waiting = expectLater(
      pool.query('SELECT 1', cancelToken: token),
      throwsA(isA<PgQueryCancelledException>()),
    );
    await Future<void>.delayed(const Duration(milliseconds: 100));
    token.cancel();
    await waiting;
    child.kill(priority: Isolate.immediate);
    await settle(app, 0);
    // and no new one comes for the cancelled request
    await Future<void>.delayed(const Duration(milliseconds: 200));
    expect(await count(app), 0);
    expect((await pool.query('SELECT 1 AS n')).rows.single['n'], 1);
    pool.close();
    await settle(app, 0);
    await msgs.cancel();
  });

  test('a killed isolate leaks no socket, and its slots are free', () async {
    if (skipped()) return;
    String app = 'dpg_kill_$pid';
    PgNativePool pool = openPool(app, 3);
    int before = -1;
    for (int round = 0; round < 5; round++) {
      ReceivePort fromChild = ReceivePort();
      Isolate child = await Isolate.spawn(_busy, <Object>[
        pool.handle,
        fromChild.sendPort,
      ]);
      expect(await fromChild.first, 'busy');
      await Future<void>.delayed(Duration(milliseconds: 3 * round));
      child.kill(priority: Isolate.immediate);
      // each of the 3 has a transaction, so it needs all slots
      List<int> txs = await Future.wait(<Future<int>>[
        for (int i = 0; i < 3; i++) pool.begin(),
      ]).timeout(const Duration(seconds: 5));
      await settle(app, 3);
      await Future.wait(<Future<void>>[for (int tx in txs) pool.rollback(tx)]);
      // the next isolate needs them
      await pool.query(
        'SELECT pg_terminate_backend(pid) FROM pg_stat_activity '
        'WHERE application_name = @a AND pid <> pg_backend_pid()',
        parameters: <String, String>{'a': app},
      );
      pool.close();
      await settle(app, 0);
      pool = openPool(app, 3);
      if (round == 0) before = sockets();
    }
    // the helper threads of the killed ones close their own files soon
    for (int i = 0; i < 60 && sockets() > before; i++) {
      await Future<void>.delayed(const Duration(milliseconds: 50));
    }
    expect(sockets(), lessThanOrEqualTo(before));
    pool.close();
  });

  test('statements move with a connection, also after a DDL', () async {
    if (skipped()) return;
    String app = 'dpg_move_$pid';
    PgNativePool pool = openPool(app, 1);
    ReceivePort fromChild = ReceivePort();
    StreamIterator<Object?> msgs = StreamIterator<Object?>(fromChild);
    await Isolate.spawn(_runner, <Object>[pool.handle, fromChild.sendPort]);
    expect(await msgs.moveNext(), isTrue);
    SendPort toChild = msgs.current as SendPort;
    Future<List<Object?>> there(String sql, [List<Object?>? values]) async {
      toChild.send(<Object?>[sql, values]);
      await msgs.moveNext();
      return msgs.current as List<Object?>;
    }

    Future<List<Object?>> here(String sql, [List<Object?>? values]) async =>
        (await pool.query(
          sql,
          parameters: values,
        )).rows.expand((Map<String, dynamic> row) => row.values).toList();

    await pool.query('DROP TABLE IF EXISTS pgn_move');
    await pool.query('CREATE TABLE pgn_move (id int, v int)');
    const String backend = 'SELECT pg_backend_pid() AS p';
    const String insert = r'INSERT INTO pgn_move VALUES ($1, $2)';
    const String select = r'SELECT id, v FROM pgn_move WHERE id = $1';
    const String names = 'SELECT count(*) AS n FROM pg_prepared_statements';
    Object? connection = (await here(backend)).single;
    await here(insert, <Object?>[1, '7']);
    expect(await here(select, <Object?>[1]), <Object?>[1, 7]);
    int prepared = (await here(names)).single as int;
    // the same connection, and it prepares none of them again
    expect((await there(backend)).single, connection);
    await there(insert, <Object?>[2, '8']);
    expect(await there(select, <Object?>[2]), <Object?>[2, 8]);
    expect((await there(names)).single, prepared);
    // The DDL in this isolate: the old statement would store '7'.
    await here('ALTER TABLE pgn_move ALTER v TYPE text');
    await there(insert, <Object?>[3, '007']);
    expect(await there(select, <Object?>[3]), <Object?>[3, '007']);
    expect(await here(select, <Object?>[3]), <Object?>[3, '007']);
    // and one in the other isolate
    await there('ALTER TABLE pgn_move ADD w int DEFAULT 5');
    expect(await here('SELECT * FROM pgn_move WHERE id = 3'), <Object?>[
      3,
      '007',
      5,
    ]);
    expect((await here(backend)).single, connection);
    await here('DROP TABLE pgn_move');
    toChild.send(null);
    await msgs.cancel();
    pool.close();
    await settle(app, 0);
  });

  test('a transaction of this isolate in another isolate group', () async {
    if (skipped()) return;
    String app = 'dpg_xgroup_$pid';
    PgNativePool pool = openPool(app, 2);
    await pool.query('DROP TABLE IF EXISTS pgn_xgroup');
    await pool.query('CREATE TABLE pgn_xgroup (id int PRIMARY KEY, t date)');
    int tx = await pool.begin();
    DateTime day = DateTime.utc(2024, 2, 29);
    const String insert = r'INSERT INTO pgn_xgroup VALUES ($1, $2)';
    const String select = r'SELECT id, t FROM pgn_xgroup WHERE id >= $1';
    // both statements are prepared here, so the server says no columns there
    await pool.query(insert, parameters: <Object?>[1, day], transaction: tx);
    await pool.query(select, parameters: <Object?>[1], transaction: tx);
    ReceivePort answers = ReceivePort();
    await spawnGroup(
      '''
      PgNativePool p = PgNativePool.fromHandle(m[1] as int);
      int tx = m[2] as int;
      DateTime day = DateTime.utc(2024, 3, 1);
      List<Object?> out = <Object?>[];
      await p.query(r'$insert', parameters: <Object?>[2, day], transaction: tx);
      for (int i = 0; i < 2; i++) {
        PgNativeRows r = await p.queryRows(r'$select',
            parameters: <Object?>[1], transaction: tx);
        out.add(r.rows.map((PgNativeRow row) =>
            '\${row['id']} \${row['t'] is DateTime} \${row['t']}').join(', '));
      }
      // no rows, new columns, and no columns
      out.add((await p.query('SELECT 1 AS a, 2 AS b WHERE false',
          transaction: tx)).columns.join(','));
      out.add((await p.query("SELECT repeat('x', 300000) AS x",
          transaction: tx)).rows.single['x'].length);
      try {
        await p.query(r'$insert', parameters: <Object?>[2, day],
            transaction: tx);
      } on PgServerException catch (e) {
        out.add('\${e.code} \${e.constraint}');
      }
      await p.rollback(tx);
      for (int i = 0; i < 2; i++) {
        try {
          await (i == 0 ? p.commit(tx) : p.query('SELECT 1', transaction: tx));
        } on PgException catch (e) {
          out.add(e.message);
        }
      }
      (m[0] as SendPort).send(out);''',
      <Object>[answers.sendPort, pool.handle, tx],
    );
    const String rows =
        '1 true 2024-02-29 00:00:00.000Z, 2 true 2024-03-01 00:00:00.000Z';
    expect(await answers.first.timeout(const Duration(seconds: 20)), <Object?>[
      rows,
      rows,
      'a,b',
      300000,
      '23505 pgn_xgroup_pkey',
      'the transaction is closed',
      'the transaction is closed',
    ]);
    // it is over here too, and the connection is a normal one
    await expectLater(pool.commit(tx), throwsA(isA<PgException>()));
    expect(
      (await pool.query('SELECT count(*) AS n FROM pgn_xgroup'))
          .rows
          .single['n'],
      0,
    );
    await pool.query('DROP TABLE pgn_xgroup');
    pool.close();
    await settle(app, 0);
  });

  test('a transaction whose isolate is dead fails at once', () async {
    if (skipped()) return;
    String app = 'dpg_owner_$pid';
    PgNativePool pool = openPool(app, 1);
    ReceivePort fromOwner = ReceivePort();
    Isolate owner = await Isolate.spawn(_owner, <Object>[
      pool.handle,
      fromOwner.sendPort,
    ]);
    int tx = await fromOwner.first as int;
    expect(
      (await pool.query('SELECT 1 AS n', transaction: tx)).rows.single['n'],
      1,
    );
    Future<void> running = expectLater(
      pool.query('SELECT pg_sleep(0.5)', transaction: tx),
      throwsA(isA<PgException>()),
    );
    await Future<void>.delayed(const Duration(milliseconds: 100));
    owner.kill(priority: Isolate.immediate);
    await running.timeout(const Duration(seconds: 2));
    await expectLater(
      pool.query('SELECT 1', transaction: tx),
      throwsA(isA<PgException>()),
    ).timeout(const Duration(seconds: 2));
    // its connection is free for others
    int next = await pool.begin().timeout(const Duration(seconds: 3));
    await pool.rollback(next);
    pool.close();
    await settle(app, 0);
  });

  test('killed queries count until the server stops them', () async {
    if (skipped()) return;
    String app = 'dpg_slow_$pid';
    PgNativePool pool = openPool(app, 3);
    ReceivePort sleeping = ReceivePort();
    Isolate child = await Isolate.spawn(_sleeper, <Object>[
      pool.handle,
      sleeping.sendPort,
    ]);
    await sleeping.first;
    await settle(app, 3);
    await Future<void>.delayed(const Duration(milliseconds: 100));
    child.kill(priority: Isolate.immediate);
    Future<PgNativeResult> next = pool.query('SELECT 1 AS n');
    int most = 0;
    Stopwatch time = Stopwatch()..start();
    for (int i = 0; i < 40; i++) {
      most = max(most, await count(app));
      await Future<void>.delayed(const Duration(milliseconds: 5));
    }
    expect(most, 3);
    // they would run for 30 s, and each connection has one more
    expect((await next).rows.single['n'], 1);
    expect(time.elapsedMilliseconds, lessThan(3000));
    pool.close();
    await settle(app, 0);
  });

  test('500 kills at any time: no leak, no wrong answer', () async {
    if (skipped()) return;
    String app = 'dpg_kills_$pid';
    // it sees each connection, also one that lives between two looks
    CountingProxy proxy = await CountingProxy.start(host, port);
    PgNativePool pool = openPool(app, 3, const Duration(seconds: 300), proxy);
    await pool.query('SELECT 1');
    Random random = Random(7);
    ReceivePort wrong = ReceivePort();
    List<Object?> bad = <Object?>[];
    wrong.listen(bad.add);
    bool running = true;
    int before = 0;

    Future<void> lane(int kills) async {
      for (int i = 0; i < kills; i++) {
        Isolate child = await Isolate.spawn(_checker, <Object>[
          pool.handle,
          wrong.sendPort,
          random.nextInt(1 << 30),
        ]);
        await Future<void>.delayed(
          Duration(microseconds: random.nextInt(60000)),
        );
        child.kill(priority: Isolate.immediate);
      }
    }

    // the files of the killed helpers close soon after
    Future<void> rest() async {
      for (int i = 0; i < 100 && sockets() > before; i++) {
        await Future<void>.delayed(const Duration(milliseconds: 50));
      }
    }

    await Future.wait(<Future<void>>[for (int i = 0; i < 4; i++) lane(5)]);
    await Future<void>.delayed(const Duration(seconds: 1));
    // the proxy has 2 for each connection in this process too
    before = sockets() - 2 * proxy.open + 3;
    // this isolate wants connections too
    int own = 0;
    Future<void> mine() async {
      while (running) {
        int n = own++;
        PgNativeResult r = await pool.query(
          r'SELECT $1::int AS n',
          parameters: <Object?>[n],
        );
        if (r.rows.single['n'] != n) bad.add('here: $n got ${r.rows}');
        await Future<void>.delayed(const Duration(milliseconds: 1));
      }
    }

    Future<void> asking = mine();
    await Future.wait(<Future<void>>[for (int i = 0; i < 4; i++) lane(120)])
        .timeout(const Duration(seconds: 80));
    running = false;
    await asking.timeout(const Duration(seconds: 10));
    List<int> txs = await Future.wait(<Future<int>>[
      for (int i = 0; i < 3; i++) pool.begin(),
    ]).timeout(const Duration(seconds: 5));
    await settle(app, 3);
    for (int tx in txs) {
      PgNativeResult r = await pool.query('SELECT 1 AS n', transaction: tx);
      expect(r.rows.single['n'], 1);
      await pool.rollback(tx);
    }
    wrong.close();
    expect(bad, isEmpty);
    expect(own, greaterThan(10));
    expect(proxy.most, 3);
    // most kills end a connection
    expect(proxy.all, greaterThan(100));
    pool.close();
    await settle(app, 0);
    await rest();
    expect(proxy.open, 0);
    expect(sockets(), lessThanOrEqualTo(before));
    await proxy.stop();
  }, timeout: const Timeout(Duration(seconds: 120)));

  test('queries send no message to the keeper after the warm-up', () async {
    if (skipped()) return;
    String app = 'dpg_quiet_$pid';
    Future<void> run(PgNativePool pool, int queries, int width) async {
      for (int i = 0; i < queries; i += width) {
        await Future.wait(<Future<PgNativeResult>>[
          for (int k = 0; k < width; k++) pool.query('SELECT 1'),
        ]);
      }
    }

    // more queries at once than connections, and an idle connection always
    for (var (int max, int width) in <(int, int)>[(4, 50), (4, 1)]) {
      PgNativePool pool = openPool('${app}_$width', max);
      await run(pool, 200, width);
      int before = debugKeeperMessages;
      expect(before, greaterThan(0));
      await run(pool, 10000, width);
      expect(debugKeeperMessages, before);
      pool.close();
    }
  });

  test('a connection is free after an answer of many reads', () async {
    if (skipped()) return;
    String app = 'dpg_reads_$pid';
    for (int i = 0; i < 3; i++) {
      PgNativePool pool = openPool(app, 1);
      await pool.query('SELECT 1');
      ReceivePort port = ReceivePort();
      StreamIterator<Object?> answers = StreamIterator<Object?>(port);
      // The pauses: the other isolate waits before the end.
      Future<PgNativeResult> big = pool.query(
        "SELECT i, repeat('x', 1000) AS x, pg_sleep(CASE WHEN i % 1000 = 0 "
        'THEN 0.1 ELSE 0 END) IS NULL AS z FROM generate_series(1, 3000) i',
      );
      await Isolate.spawn(_once, <Object>[pool.handle, port.sendPort]);
      expect((await big).rows, hasLength(3000));
      // this isolate does nothing now, and still gives its connection
      await answers.moveNext().timeout(const Duration(seconds: 3));
      expect(answers.current, 'ok');
      await answers.cancel();
      pool.close();
      await settle(app, 0);
    }
  });

  test('more statements than a connection keeps, from two isolates', () async {
    if (skipped()) return;
    String app = 'dpg_many_$pid';
    PgNativePool pool = openPool(app, 1);
    ReceivePort fromChild = ReceivePort();
    StreamIterator<Object?> msgs = StreamIterator<Object?>(fromChild);
    await Isolate.spawn(_runner, <Object>[pool.handle, fromChild.sendPort]);
    await msgs.moveNext();
    SendPort toChild = msgs.current as SendPort;
    Future<Object?> run(bool here, String sql) async {
      if (here) return (await pool.query(sql)).rows.single.values.single;
      toChild.send(<Object?>[sql, null]);
      await msgs.moveNext();
      return (msgs.current as List<Object?>).single;
    }

    const String backend = 'SELECT pg_backend_pid() AS p';
    const String count =
        'SELECT count(*)::int AS n FROM pg_prepared_statements';
    Object? connection = await run(true, backend);
    for (int i = 0; i < 700; i++) {
      expect(await run(i % 3 == 0, 'SELECT $i AS n'), i);
      // one from long ago that is still there, or not
      if (i % 7 == 0) {
        expect(await run(i.isOdd, 'SELECT ${i ~/ 2} AS n'), i ~/ 2);
      }
      // an error: its statement goes away at the next one
      if (i % 50 == 0) {
        await expectLater(
          pool.query('SELECT x$i'),
          throwsA(isA<PgException>()),
        );
      }
    }
    // the last ones are not prepared again, in both isolates
    int before = await run(
      true,
      'SELECT max(substr(name, 2)::int) AS n '
      'FROM pg_prepared_statements',
    ) as int;
    for (int i = 690; i < 700; i++) {
      expect(await run(i % 3 != 0, 'SELECT $i AS n'), i);
    }
    expect(
      await run(
        false,
        'SELECT max(substr(name, 2)::int) AS n '
        'FROM pg_prepared_statements',
      ),
      before,
    );
    expect(await run(false, count), lessThanOrEqualTo(512));
    expect(await run(true, backend), connection);
    toChild.send(null);
    await msgs.cancel();
    pool.close();
    await settle(app, 0);
  });

  test('the connection of a killed query is not parked', () async {
    if (skipped()) return;
    String app = 'dpg_middle_$pid';
    PgNativePool pool = openPool(app, 1);
    const String backend = 'SELECT pg_backend_pid() AS p';
    Object? mine = (await pool.query(backend)).rows.single['p'];
    ReceivePort sleeping = ReceivePort();
    Isolate child = await Isolate.spawn(_sleeper, <Object>[
      pool.handle,
      sleeping.sendPort,
    ]);
    await sleeping.first;
    await Future<void>.delayed(const Duration(milliseconds: 300));
    // the child has the one connection now, in the middle of a query
    PgNativeResult busy = await watcher.query(
      'SELECT pid, query FROM pg_stat_activity WHERE application_name = @a',
      parameters: <String, String>{'a': app},
    );
    expect(busy.rows.single['pid'], mine, reason: 'it moved');
    expect(busy.rows.single['query'], contains('pg_sleep'));
    child.kill(priority: Isolate.immediate);
    PgNativeResult next = await pool
        .query(backend)
        .timeout(const Duration(seconds: 3));
    expect(next.rows.single['p'], isNot(mine));
    pool.close();
    await settle(app, 0);
  });

  test('a query over its time stops on the server too', () async {
    if (skipped()) return;
    String app = 'dpg_over_$pid';
    PgNativePool pool = openPool(app, 1, const Duration(milliseconds: 700));
    int most = 0;
    bool running = true;
    Future<void> watch() async {
      while (running) {
        most = max(most, await count(app));
        await Future<void>.delayed(const Duration(milliseconds: 3));
      }
    }

    Future<void> watching = watch();
    for (int i = 0; i < 3; i++) {
      await expectLater(
        pool.query('SELECT pg_sleep(30)'),
        throwsA(isA<PgException>()),
      );
      // in time, so the place was free soon
      expect((await pool.query('SELECT $i AS n')).rows.single['n'], i);
    }
    running = false;
    await watching;
    expect(most, 1);
    pool.close();
    await settle(app, 0);
  });
}

/// Opens the pool of [openPool] too, and closes it when told.
Future<void> _opener(List<Object> args) async {
  PgNativePool pool = openPool(args[0] as String, 1);
  ReceivePort inbox = ReceivePort();
  (args[1] as SendPort).send(<Object>[pool.handle, inbox.sendPort]);
  await inbox.first;
  pool.close();
}

/// Has the only connection in a transaction.
Future<void> _busyTx(List<Object> args) async {
  await PgNativePool.fromHandle(args[0] as int).begin();
  (args[1] as SendPort).send('in tx');
  await ReceivePort().first; // never comes
}

/// Runs the queries that it is told, `[sql, values]`, and sends the values of
/// all rows.
Future<void> _runner(List<Object> args) async {
  PgNativePool pool = PgNativePool.fromHandle(args[0] as int);
  SendPort out = args[1] as SendPort;
  ReceivePort inbox = ReceivePort();
  out.send(inbox.sendPort);
  await for (Object? message in inbox) {
    if (message == null) return inbox.close();
    List<Object?> told = message as List<Object?>;
    PgNativeResult r = await pool.query(
      told[0]! as String,
      parameters: told[1],
    );
    out.send(<Object?>[for (Map<String, dynamic> row in r.rows) ...row.values]);
  }
}

/// Selects its own numbers until somebody kills it: plain queries at once,
/// transactions, and pauses in which others take its connections.
Future<void> _checker(List<Object> args) async {
  PgNativePool pool = PgNativePool.fromHandle(args[0] as int);
  SendPort wrong = args[1] as SendPort;
  Random random = Random(args[2] as int);

  Future<void> check(int tx) async {
    int n = random.nextInt(1 << 30);
    try {
      PgNativeResult r = await pool.query(
        random.nextBool()
            ? r'SELECT $1::int AS n'
            : r'SELECT $1::int AS n, pg_sleep(0.0005)',
        parameters: <Object?>[n],
        transaction: tx,
      );
      if (r.rows.single['n'] != n) wrong.send('$n got ${r.rows}');
    } on Object catch (e) {
      wrong.send('$n: $e');
    }
  }

  while (true) {
    await Future.wait(<Future<void>>[
      for (int i = random.nextInt(6); i >= 0; i--) check(0),
    ]);
    if (random.nextInt(3) == 0) {
      int tx = await pool.begin();
      await check(tx);
      await pool.rollback(tx);
    }
    await Future<void>.delayed(Duration(microseconds: random.nextInt(2000)));
  }
}

void _sleeper(List<Object> args) {
  PgNativePool pool = PgNativePool.fromHandle(args[0] as int);
  for (int i = 0; i < 6; i++) {
    pool.query('SELECT pg_sleep(30)').ignore();
  }
  (args[1] as SendPort).send(0);
}

Future<void> _owner(List<Object> args) async {
  int tx = await PgNativePool.fromHandle(args[0] as int).begin();
  (args[1] as SendPort).send(tx);
  await ReceivePort().first; // never comes
}

/// One query on the pool of another isolate.
Future<void> _once(List<Object> args) async {
  SendPort out = args[1] as SendPort;
  try {
    await PgNativePool.fromHandle(args[0] as int).query('SELECT 1 AS one');
    out.send('ok');
  } on Object catch (e) {
    out.send('$e');
  }
}
