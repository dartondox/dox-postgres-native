import 'dart:async';
import 'dart:developer' show Timeline;
import 'dart:ffi' show NativePort;
import 'dart:io';
import 'dart:isolate';
import 'dart:typed_data';

import 'package:dox_postgres_native/dox_postgres_native.dart';
import 'package:dox_postgres_native/src/engine/keeper.dart';
import 'package:dox_postgres_native/src/engine/login.dart';
import 'package:dox_postgres_native/src/pool.dart' show debugKeeperMessages;
import 'package:test/test.dart';

// Postgres like in CI. DB_PORT=5472 dart test, for another port.
String host = Platform.environment['DB_HOST'] ?? 'localhost';
int port = int.parse(Platform.environment['DB_PORT'] ?? '5432');

PgNativePool openPool(String app, int max) => PgNativePool.open(
  host: host,
  port: port,
  user: 'postgres',
  password: 'postgres',
  database: 'postgres',
  maxConnections: max,
  applicationName: app,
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
  setUpAll(() => watcher = openPool('dpg_keeper_watcher', 2));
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

  test('queries before a close finish, also with no connection yet', () async {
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
    expect((await pool.query('SELECT 1 AS n')).rows.single['n'], 1);
    pool.close();
    await settle(app, 0);
    await msgs.cancel();
  });

  test('a killed isolate leaks no socket, and its slots are free', () async {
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
    void give(Object? slot) => to.send(<Object?>[
      Say.give,
      me,
      slot,
      Timeline.now,
      TransferableTypedData.fromList(<Uint8List>[
        Uint8List.fromList(<int>[1, 2, 3]),
      ]),
    ]);

    want();
    List<Object?> grant = await next(Say.grant);
    await clients.moveNext();
    Socket client = clients.current;
    give(grant[2]);
    want();
    List<Object?> take = await next(Say.take);
    expect(take[2], isNot(grant[2]), reason: 'another slot');
    expect(take[3], grant[3], reason: 'the same socket');
    expect(
      (take[7] as TransferableTypedData).materialize().asUint8List(),
      <int>[1, 2, 3],
    );
    // the old slot is no slot any more
    to.send(<Object?>[Say.lost, me, grant[2], false, false]);
    // bytes that came while it is parked: another one opens
    give(take[2]);
    client.add(<int>[1]);
    await client.flush();
    await Future<void>.delayed(const Duration(milliseconds: 100));
    want();
    grant = await next(Say.grant);
    await clients.moveNext();
    // the server closed it
    give(grant[2]);
    clients.current.destroy();
    await Future<void>.delayed(const Duration(milliseconds: 100));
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

  test('queries send no message to the keeper after the warm-up', () async {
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
