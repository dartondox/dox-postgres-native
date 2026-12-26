import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:dox_postgres_native/dox_postgres_native.dart';
import 'package:test/test.dart';

import 'fake_server.dart';

// Postgres like in CI, with SCRAM. DB_PORT=5472 dart test, for another port.
String host = Platform.environment['DB_HOST'] ?? 'localhost';
int port = int.parse(Platform.environment['DB_PORT'] ?? '5432');

PgNativePool open({int max = 2, String password = 'postgres', int? at}) =>
    PgNativePool.open(
      host: at == null ? host : '127.0.0.1',
      port: at ?? port,
      user: 'postgres',
      password: password,
      database: 'postgres',
      maxConnections: max,
    );

Future<Object?> failure(Future<Object?> work) async {
  try {
    await work;
  } on Object catch (e) {
    return e;
  }
  return null;
}

/// A message of a server.
List<int> message(String type, List<int> body) {
  Uint8List length = Uint8List(4);
  ByteData.sublistView(length).setUint32(0, body.length + 4);
  return <int>[type.codeUnitAt(0), ...length, ...body];
}

void main() {
  late PgNativePool pool;
  setUp(() => pool = open());
  tearDown(() => pool.close());

  test('types and null, in plain maps and in fast rows', () async {
    const String sql =
        'SELECT 1::int2 AS a, -2::int4 AS b, 3::int8 AS c, 1.5::float8 AS d, '
        "true AS e, 'hé'::text AS f, -10.20::numeric AS g, NULL::int4 AS h, "
        "'{\"x\":[1,2.5]}'::jsonb AS i, '\\x0102'::bytea AS j, "
        "ARRAY[[1,NULL],[3,4]]::int4[] AS k, '2024-05-06'::date AS l, "
        "'2024-05-06 07:08:09Z'::timestamptz AS m, ''::text AS n, "
        'ARRAY[1.5,20000]::numeric[] AS o';
    Map<String, Object?> want = <String, Object?>{
      'a': 1,
      'b': -2,
      'c': 3,
      'd': 1.5,
      'e': true,
      'f': 'hé',
      'g': '-10.20',
      'h': null,
      'i': <String, Object?>{
        'x': <Object?>[1, 2.5],
      },
      'j': <int>[1, 2],
      'k': <Object?>[
        <Object?>[1, null],
        <Object?>[3, 4],
      ],
      'l': DateTime.utc(2024, 5, 6),
      'm': DateTime.utc(2024, 5, 6, 7, 8, 9),
      'n': '',
      'o': <String>['1.5', '20000'],
    };
    PgNativeResult plain = await pool.query(sql);
    expect(plain.columns, want.keys);
    expect(plain.rows.single, want);
    expect((await pool.queryRows(sql)).rows.single, want);
    PgNativeResult none = await pool.query('SELECT 1 AS n WHERE false');
    expect(none.columns, <String>['n']);
    expect(none.rows, isEmpty);
  });

  test('parameters: named, by number, bytea and null', () async {
    Uint8List bytes = Uint8List.fromList(<int>[0, 1, 255]);
    for (int i = 0; i < 3; i++) {
      PgNativeResult r = await pool.query(
        'SELECT @a::int8 AS a, @b::text AS b, @c::bytea AS c, @d::int4 AS d, '
        '@e::int4[] AS e, @a::int8 + 1 AS f',
        parameters: <String, Object?>{
          'a': i,
          'b': "it's é",
          'c': bytes,
          'd': null,
          'e': <int?>[1, null],
        },
      );
      expect(r.rows.single, <String, Object?>{
        'a': i,
        'b': "it's é",
        'c': bytes,
        'd': null,
        'e': <int?>[1, null],
        'f': i + 1,
      });
    }
    // The first query waits for the login: a later change is not sent.
    PgNativePool fresh = open(max: 1);
    List<Object?> values = <Object?>[1];
    Future<PgNativeResult> first = fresh.query(
      r'SELECT $1::int AS n',
      parameters: values,
    );
    values[0] = 2;
    expect((await first).rows.single['n'], 1);
    fresh.close();
    expect(
      () => pool.query(r'SELECT $1', parameters: <Object?>[Object()]),
      throwsArgumentError,
    );
    expect((await pool.query('SELECT 1 AS n')).rows.single['n'], 1);
  });

  test('many queries on 2 connections, with errors between them', () async {
    Future<Object?> one(int i) async {
      if (i % 7 == 3) return failure(pool.query('SELEC 1'));
      if (i % 11 == 5) {
        return failure(
          pool.query(r'SELECT 1 / ($1::int - $1::int)', parameters: <int>[i]),
        );
      }
      PgNativeRows r = await pool.queryRows(
        r'SELECT $1::int AS n, pg_backend_pid() AS pid',
        parameters: <int>[i],
      );
      return r.rows.single;
    }

    List<Object?> all = await Future.wait(<Future<Object?>>[
      for (int i = 0; i < 2000; i++) one(i),
    ]);
    Set<Object?> pids = <Object?>{};
    for (int i = 0; i < all.length; i++) {
      Object? r = all[i];
      if (i % 7 == 3) {
        expect((r as PgServerException).code, '42601');
      } else if (i % 11 == 5) {
        expect((r as PgServerException).code, '22012');
      } else {
        expect((r as PgNativeRow)['n'], i);
        pids.add(r['pid']);
      }
    }
    expect(pids, hasLength(2));
  });

  test('the fields of a server error', () async {
    await pool.query('DROP TABLE IF EXISTS engine_test');
    await pool.query('CREATE TABLE engine_test (id int PRIMARY KEY)');
    await pool.query('INSERT INTO engine_test VALUES (1)');
    Object? e = await failure(pool.query('INSERT INTO engine_test VALUES (1)'));
    e as PgServerException;
    expect(e.code, '23505');
    expect(e.severity, 'ERROR');
    expect(e.table, 'engine_test');
    expect(e.constraint, 'engine_test_pkey');
    expect(e.detail, contains('already exists'));
    // the old statement has another result type: it is sent once more
    const String all = 'SELECT * FROM engine_test';
    expect((await pool.query(all)).rows.single, <String, Object?>{'id': 1});
    PgNativePool other = open(max: 1);
    await other.query('ALTER TABLE engine_test ADD COLUMN t text');
    other.close();
    expect((await pool.query(all)).rows.single, <String, Object?>{
      'id': 1,
      't': null,
    });
    await pool.query('DROP TABLE engine_test');
  });

  test('big results and big parameters', () async {
    // one value that is bigger than the receive buffer, and many rows
    PgNativeResult big = await pool.query(
      "SELECT repeat('x', 3000000) AS t, 7 AS n",
    );
    expect(big.rows.single['t'], hasLength(3000000));
    expect(big.rows.single['n'], 7);
    PgNativeRows rows = await pool.queryRows(
      "SELECT i, repeat('y', i % 40000) AS t FROM generate_series(1, 3000) i",
    );
    expect(rows.rows, hasLength(3000));
    for (int i = 0; i < 3000; i++) {
      expect(rows.rows[i]['i'], i + 1);
      expect((rows.rows[i]['t'] as String).length, (i + 1) % 40000);
    }
    Uint8List bytes = Uint8List(5000000)..fillRange(0, 5000000, 7);
    PgNativeResult sent = await pool.query(
      r'SELECT length($1::bytea) AS n, $1::bytea AS b',
      parameters: <Object?>[bytes],
    );
    expect(sent.rows.single['n'], bytes.length);
    expect(sent.rows.single['b'], bytes);
  });

  test('a second try sends the values of the call', () async {
    PgNativePool one = open(max: 1);
    // other settings, or it is the same pool and shares the count of the DDL
    PgNativePool other = open();
    await other.query('DROP TABLE IF EXISTS pgn_again');
    await other.query('CREATE TABLE pgn_again (n int, t text)');
    await other.query("INSERT INTO pgn_again VALUES (1, 'a'), (2, 'b')");
    const String sql =
        r'SELECT * FROM pgn_again WHERE n = $1 AND t = ANY($2::text[])';
    const String plain = r'SELECT * FROM pgn_again WHERE n = $1 AND t = $2';
    Future<int> run(int columns) async {
      List<Object?> values = <Object?>[1, 'a'];
      Future<PgNativeResult> first = one.query(plain, parameters: values);
      List<String> items = <String>['b'];
      List<Object?> nested = <Object?>[2, items];
      Future<PgNativeResult> second = one.query(sql, parameters: nested);
      Map<String, Object?> named = <String, Object?>{'n': 2};
      Future<PgNativeResult> third = one.query(
        'SELECT * FROM pgn_again WHERE n = @n',
        parameters: named,
      );
      // too late for the queries
      values[0] = 2;
      items[0] = 'x';
      nested[0] = 1;
      named['n'] = 1;
      expect((await first).rows.single['t'], 'a');
      expect((await second).rows.single['t'], 'b');
      expect((await third).rows.single['t'], 'b');
      expect((await first).columns, hasLength(columns));
      return (await one.query(
            'SELECT max(substr(name, 2)::int) AS n FROM pg_prepared_statements',
          )).rows.single['n']
          as int;
    }

    await run(2);
    int before = await run(2);
    // [one] does not see it: the server refuses its old statements
    await other.query('ALTER TABLE pgn_again ADD COLUMN m int');
    await run(3);
    expect(await run(3), before + 3, reason: 'each was sent again');
    await other.query('DROP TABLE pgn_again');
    one.close();
    other.close();
  });

  test('transactions', () async {
    int tx = await pool.begin();
    Future<Object?> pid(int transaction) async => (await pool.query(
      'SELECT pg_backend_pid() AS pid',
      transaction: transaction,
    )).rows.single['pid'];
    Object? mine = await pid(tx);
    expect(await pid(tx), mine);
    expect(await pid(0), isNot(mine));
    // both connections are taken: the next one waits
    int two = await pool.begin();
    Future<int> three = pool.begin();
    Future<Object?> later = pid(0);
    await pool.commit(tx);
    await pool.rollback(await three);
    await later;
    await pool.rollback(two);
    expect('${await failure(pid(tx))}', contains('transaction is closed'));
  });

  test('a lost connection fails its queries, the next one works', () async {
    PgNativePool one = open(max: 1);
    Object? pid = (await one.query('SELECT pg_backend_pid() AS pid'))
        .rows
        .single['pid'];
    Future<Object?> running = failure(one.query('SELECT pg_sleep(30)'));
    Future<Object?> behind = failure(one.query('SELECT 1'));
    await Future<void>.delayed(const Duration(milliseconds: 100));
    await pool.query(
      'SELECT pg_terminate_backend(@p)',
      parameters: <String, Object?>{'p': pid},
    );
    expect((await running as PgServerException).code, '57P01');
    expect(await behind, isA<PgException>());
    expect((await one.query('SELECT 2 AS n')).rows.single['n'], 2);
    // running queries finish after a close
    Future<PgNativeResult> last = one.query('SELECT 3 AS n, pg_sleep(0.1)');
    one.close();
    expect((await last).rows.single['n'], 3);
    await expectLater(one.query('SELECT 1'), throwsStateError);
  });

  test('a wrong password, and no server', () async {
    PgNativePool wrong = open(password: 'no');
    Object? e = await failure(wrong.query('SELECT 1'));
    expect((e as PgServerException).code, '28P01');
    wrong.close();
    PgNativePool nobody = open(at: 1);
    expect(
      '${await failure(nobody.query('SELECT 1'))}',
      contains('error connecting to server at "127.0.0.1", port 1'),
    );
    nobody.close();
  });

  test('a handle of no pool, and of a closed one', () async {
    PgNativePool one = open(max: 1);
    expect((await one.query('SELECT 1 AS n')).rows.single['n'], 1);
    one.close();
    for (int handle in <int>[1, one.handle]) {
      Object? e = await failure(
        PgNativePool.fromHandle(handle).query('SELECT 1'),
      );
      expect((e as PgException).message, 'the pool is closed');
    }
  });

  test('a password that SASLprep changes', () async {
    // the server normalizes it: no soft hyphen, 'IX' and 'a'
    const String user = 'engine_test_prep';
    const String secret = '\u2168\u00ad\u00aa\u00a0é';
    PgNativePool as(String password) => PgNativePool.open(
      host: host,
      port: port,
      user: user,
      password: password,
      database: 'postgres',
    );
    await pool.query('DROP ROLE IF EXISTS $user');
    await pool.query("CREATE ROLE $user LOGIN PASSWORD '$secret'");
    // a bidi text that SASLprep forbids stays as it is
    for (String password in <String>[secret, 'IXa é', 'a\u0627']) {
      if (password.startsWith('a')) {
        await pool.query("ALTER ROLE $user PASSWORD '$password'");
      }
      PgNativePool prep = as(password);
      expect((await prep.query('SELECT 1 AS n')).rows.single['n'], 1);
      prep.close();
    }
    PgNativePool wrong = as('IXb é');
    Object? e = await failure(wrong.query('SELECT 1'));
    expect((e as PgServerException).code, '28P01');
    wrong.close();
    await pool.query('DROP ROLE $user');
  });

  test('a Unix socket, also for the cancel', () async {
    // a real server behind it: the bytes go on to its TCP port
    Directory dir = await Directory('/tmp').createTemp('dpg');
    ServerSocket server = await ServerSocket.bind(
      InternetAddress(
        '${dir.path}/.s.PGSQL.77',
        type: InternetAddressType.unix,
      ),
      0,
    );
    int clients = 0;
    server.listen((Socket client) async {
      clients++;
      Socket real = await Socket.connect(host, port);
      real.listen(client.add, onDone: client.destroy, onError: (_) {});
      client.listen(real.add, onDone: real.destroy, onError: (_) {});
    });
    PgNativePool unix(String folder) => PgNativePool.open(
      host: folder,
      port: 77,
      user: 'postgres',
      password: 'postgres',
      database: 'postgres',
      maxConnections: 1,
      // like libpq: no TLS on a Unix socket
      sslMode: 'require',
    );
    PgNativePool local = unix(dir.path);
    expect((await local.query('SELECT 7 AS n')).rows.single['n'], 7);
    PgCancelToken token = PgCancelToken();
    Future<Object?> slow = failure(
      local.query('SELECT pg_sleep(20)', cancelToken: token),
    );
    await Future<void>.delayed(const Duration(milliseconds: 100));
    token.cancel();
    expect(await slow, isA<PgQueryCancelledException>());
    expect((await local.query('SELECT 8 AS n')).rows.single['n'], 8);
    expect(clients, greaterThan(1));
    local.close();
    await server.close();
    for (String folder in <String>['${dir.path}/no', '/${'x' * 200}']) {
      PgNativePool none = unix(folder);
      expect(
        '${await failure(none.query('SELECT 1'))}',
        contains('error connecting to server at "$folder"'),
      );
      none.close();
    }
    await dir.delete(recursive: true);
  }, testOn: '!windows');

  test('a port that is none', () {
    expect(() => open(at: 70000), throwsArgumentError);
  });

  test('many tokens and streams on 2 connections', () async {
    Future<Object?> one(int i) async {
      if (i % 3 == 0) {
        return <Object?>[
          await for (PgNativeRows r in pool.streamRows(
            r'SELECT g, $1::int AS n FROM generate_series(1, 25) g',
            parameters: <int>[i],
            chunkSize: 10,
          ))
            for (PgNativeRow row in r.rows) row['n'],
        ];
      }
      PgCancelToken? token = i % 3 == 1 ? PgCancelToken() : null;
      Future<PgNativeResult> run = pool.query(
        r'SELECT $1::int AS n',
        parameters: <int>[i],
        cancelToken: token,
      );
      return (await run).rows.single['n'];
    }

    List<Object?> all = await Future.wait(<Future<Object?>>[
      for (int i = 0; i < 300; i++) one(i),
    ]).timeout(const Duration(seconds: 20));
    for (int i = 0; i < all.length; i++) {
      expect(all[i], i % 3 == 0 ? List<int>.filled(25, i) : i);
    }
  });

  test('a value a stream can not read ends it, the next one works', () async {
    Object? e = await failure(
      pool
          .stream(
            "SELECT CASE WHEN g = 15 THEN '294276-12-31'::timestamp "
            "ELSE '2024-01-01' END AS t FROM generate_series(1, 100) g",
            chunkSize: 10,
          )
          .toList(),
    );
    expect('$e', contains('can not read the result'));
    expect((await pool.query('SELECT 1 AS n')).rows.single['n'], 1);
  });

  test('messages in pieces, and values of a bad length', () async {
    // int4 "n"
    List<int> columns = message('T', <int>[
      0, 1, 0x6e, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 23, 0, 4, 0, 0, 0, 0, 0, 1, //
    ]);
    List<int> end = <int>[
      ...message('C', 'SELECT 1\x00'.codeUnits),
      ...message('Z', 'I'.codeUnits),
    ];
    List<List<int>> answers = <List<int>>[
      <int>[
        ...columns,
        ...message('D', <int>[0, 1, 0, 0, 0, 4, 0, 0, 0, 42]),
        ...end,
      ],
      // 2 bytes for an int4: only this query fails
      <int>[
        ...message('D', <int>[0, 1, 0, 0, 0, 2, 0, 42]),
        ...end,
      ],
      // a value that is longer than its message: the connection closes
      message('D', <int>[0, 1, 0, 0, 0, 9, 0, 42]),
    ];
    ServerSocket server = await ServerSocket.bind('127.0.0.1', 0);
    server.listen((Socket socket) async {
      socket.setOption(SocketOption.tcpNoDelay, true);
      int turn = -1;
      await for (Uint8List _ in socket) {
        List<int> out = turn < 0
            ? <int>[
                ...message('R', <int>[0, 0, 0, 0]),
                ...message('Z', 'I'.codeUnits),
              ]
            : answers[turn];
        turn++;
        for (int byte in out) {
          socket.add(<int>[byte]);
          await socket.flush();
        }
      }
    });
    PgNativePool fake = open(max: 1, at: server.port);
    Future<PgNativeResult> ask() => fake.query('SELECT n');
    expect((await ask()).rows.single['n'], 42);
    expect('${await failure(ask())}', contains('can not read the result'));
    expect('${await failure(ask())}', contains('bad message'));
    fake.close();
    await server.close();
  });
  test('a server that is ready before the end of the login', () async {
    List<int> ask(int code, [List<int> rest = const <int>[]]) =>
        FakeServer.message('R', <int>[0, 0, 0, code, ...rest]);
    List<int> scram = ask(10, 'SCRAM-SHA-256\x00\x00'.codeUnits);
    // what the server says before it is ready. Null: a good SCRAM challenge.
    Map<String, List<List<int>?>> servers = <String, List<List<int>?>>{
      'trust': <List<int>?>[],
      'password': <List<int>?>[ask(3)],
      'md5': <List<int>?>[
        ask(5, const <int>[1, 2, 3, 4]),
      ],
      'SCRAM with no challenge': <List<int>?>[scram],
      'SCRAM with no signature': <List<int>?>[scram, null],
    };
    for (MapEntry<String, List<List<int>?>> e in servers.entries) {
      List<List<int>?> steps = e.value;
      String got = '';
      FakeServer fake = await FakeServer.start((
        Socket client,
        int number,
        int step,
        Uint8List b,
      ) {
        String text = latin1.decode(b);
        got += text;
        if (step >= steps.length) return client.add(FakeServer.idle);
        String nonce = text.substring(text.indexOf('r=') + 2);
        client.add(
          steps[step] ?? ask(11, 'r=${nonce}x,s=AAAA,i=4096'.codeUnits),
        );
      });
      PgNativePool pool = open(max: 1, at: fake.port);
      Object? error = await failure(
        pool.query("SELECT 'private'").timeout(const Duration(seconds: 5)),
      );
      expect(
        '$error',
        contains('ready before the end of the login'),
        reason: e.key,
      );
      expect(got, isNot(contains('private')), reason: e.key);
      pool.close();
      await fake.stop();
    }
  });
}
