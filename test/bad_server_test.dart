import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:isolate';
import 'dart:typed_data';

import 'package:dox_postgres_native/dox_postgres_native.dart';
import 'package:dox_postgres_native/src/engine/cancel.dart';
import 'package:test/test.dart';

import 'fake_server.dart';

// No database needed: a socket on a loopback port plays the server, and
// sends messages that a good server never sends. The query must fail with a
// PgException each time. It must not hang, and no error may escape.

/// A message of a server.
List<int> message(String type, List<int> body) {
  Uint8List length = Uint8List(4);
  ByteData.sublistView(length).setUint32(0, body.length + 4);
  return <int>[type.codeUnitAt(0), ...length, ...body];
}

/// An Authentication message.
List<int> auth(int code, [List<int> data = const <int>[]]) =>
    message('R', <int>[0, 0, 0, code, ...data]);

final List<int> ready = message('Z', 'I'.codeUnits);
final List<int> trust = <int>[...auth(0), ...ready];

/// The server sends `answers[n]` for the n-th bytes that a client sends, then
/// closes its side after the last answer.
Future<Object?> ask(
  List<List<int> Function(Uint8List got)> answers, {
  int queries = 1,
}) async {
  ServerSocket server = await ServerSocket.bind('127.0.0.1', 0);
  server.listen((Socket socket) {
    int turn = 0;
    socket.listen(
      (Uint8List got) {
        if (turn >= answers.length) return;
        socket.add(answers[turn++](got));
        if (turn == answers.length) unawaited(socket.close());
      },
      onError: (_) {},
      onDone: socket.destroy,
    );
  });
  PgNativePool pool = PgNativePool.open(
    host: '127.0.0.1',
    port: server.port,
    user: 'u',
    password: 'p',
    database: 'd',
    maxConnections: 1,
  );
  try {
    List<PgNativeResult> all = await Future.wait(<Future<PgNativeResult>>[
      for (int i = 0; i < queries; i++) pool.query('SELECT n'),
    ]).timeout(const Duration(seconds: 10));
    return <Object?>[for (PgNativeResult r in all) r.rows];
  } on PgException catch (e) {
    return e;
  } finally {
    pool.close();
    await server.close();
  }
}

/// The answer to the query of a logged in client.
Future<Object?> reply(List<int> bytes, {int queries = 1}) => ask(
  <List<int> Function(Uint8List)>[(_) => trust, (_) => bytes],
  queries: queries,
);

/// The messages of the login.
Future<Object?> login(List<int> bytes) =>
    ask(<List<int> Function(Uint8List)>[(_) => bytes]);

Matcher fails(String text) =>
    isA<PgException>().having((PgException e) => '$e', 'text', contains(text));

void main() {
  // one int4 column "n"
  List<int> columns = message('T', <int>[
    0, 1, 0x6e, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 23, 0, 4, 0, 0, 0, 0, 0, 1, //
  ]);
  List<int> row = message('D', <int>[0, 1, 0, 0, 0, 4, 0, 0, 0, 42]);
  List<int> end = <int>[...message('C', 'SELECT 1\x00'.codeUnits), ...ready];
  const String bad = 'bad message from the server';

  test('a good answer, with a notice and a setting before it', () async {
    expect(
      await reply(<int>[
        ...message('N', 'SWARNING\x00Mhello\x00\x00'.codeUnits),
        ...message('S', 'TimeZone\x00UTC\x00'.codeUnits),
        ...columns,
        ...row,
        ...end,
      ]),
      <Object?>[
        <Object?>[
          <String, Object?>{'n': 42},
        ],
      ],
    );
  });

  test('a message with a bad length', () async {
    // below 4, and over 2 GB
    expect(await reply(<int>[0x5a, 0, 0, 0, 3, 0]), fails(bad));
    expect(await reply(<int>[0x54, 0xff, 0xff, 0xff, 0xff, 0]), fails(bad));
  });

  test('a message that is cut, and no answer at all', () async {
    expect(
      await reply(<int>[...columns, 0x44, 0, 0, 0, 10, 0, 1]),
      fails('connection closed'),
    );
    expect(await reply(<int>[]), fails('connection closed'));
  });

  test('a RowDescription that is cut', () async {
    for (List<int> body in <List<int>>[
      // no count, a name with no end, no type, 2 columns but none there
      <int>[],
      <int>[0, 1, 0x6e],
      <int>[0, 1, 0x6e, 0, 0, 0],
      <int>[0, 2],
    ]) {
      expect(await reply(<int>[...message('T', body), ...end]), fails(bad));
    }
  });

  test('a DataRow that is cut, or has a wrong count of values', () async {
    for (List<int> body in <List<int>>[
      // no count, no length, a length past the end, a length of 2 GB
      <int>[],
      <int>[0, 1, 0, 0],
      <int>[0, 1, 0, 0, 0, 9, 1, 2],
      <int>[0, 1, 127, 255, 255, 255],
      // 0 and 2 values for one column
      <int>[0, 0],
      <int>[0, 2, 0, 0, 0, 0, 0, 0, 0, 0],
    ]) {
      expect(
        await reply(<int>[...columns, ...message('D', body), ...end]),
        fails(bad),
      );
    }
  });

  test('rows before their columns, and columns after rows', () async {
    expect(await reply(<int>[...row, ...columns, ...end]), fails(bad));
    expect(
      await reply(<int>[...columns, ...row, ...columns, ...end]),
      fails(bad),
    );
  });

  test('a statement with no word on its columns is not kept', () async {
    List<int> silent = <int>[
      ...message('1', <int>[]),
      ...message('2', <int>[]),
      ...message('C', 'SELECT 0\x00'.codeUnits),
      ...ready,
    ];
    int asked = 0;
    FakeServer server = await FakeServer.start((
      Socket client,
      int number,
      int step,
      Uint8List b,
    ) {
      if (step == 0) return client.add(FakeServer.login);
      // the second time, the server is good
      client.add(asked++ == 0 ? silent : FakeServer.done);
    });
    PgNativePool pool = PgNativePool.open(
      host: '127.0.0.1',
      port: server.port,
      user: 'u',
      database: 'd',
      maxConnections: 1,
    );
    await expectLater(pool.query('SELECT n'), throwsA(fails('no columns')));
    // the connection goes to another isolate, with its statements
    int handle = pool.handle;
    expect(await Isolate.run(() => _rowsOf(handle)), 0);
    expect(server.connections, 1, reason: 'it moved');
    pool.close();
    await server.stop();
  });

  test('a cancel with no answer does not hit the next query', () async {
    CancelRequest.wait = const Duration(milliseconds: 300);
    addTearDown(() => CancelRequest.wait = const Duration(seconds: 15));
    List<int> askedOn = <int>[];
    Completer<void> isCancelled = Completer<void>();
    FakeServer server = await FakeServer.start((
      Socket client,
      int number,
      int step,
      Uint8List b,
    ) {
      if (b.length >= 8 && ByteData.sublistView(b).getUint32(4) == 80877102) {
        // the server has it, and says nothing
        return isCancelled.complete();
      }
      if (step == 0) return client.add(FakeServer.login);
      askedOn.add(number);
      if (askedOn.length > 1) return client.add(FakeServer.done);
      isCancelled.future.then((_) => client.add(FakeServer.done));
    });
    PgNativePool pool = PgNativePool.open(
      host: '127.0.0.1',
      port: server.port,
      user: 'u',
      database: 'd',
      maxConnections: 1,
    );
    PgCancelToken token = PgCancelToken();
    Future<PgNativeResult> first = pool.query('SELECT 1', cancelToken: token);
    while (askedOn.isEmpty) {
      await Future<void>.delayed(const Duration(milliseconds: 5));
    }
    token.cancel();
    await isCancelled.future;
    expect((await pool.query('SELECT 2')).rows, isEmpty);
    expect(askedOn.first, 0);
    expect(askedOn.last, isNot(0), reason: 'the cancel can still come there');
    // it ended before its cancel
    expect((await first).rows, isEmpty);
    pool.close();
    await server.stop();
  });

  test('a cancel connection that is reset does not end the process', () async {
    // a process of its own: the test runner catches what ends an app
    ProcessResult app = await Process.run(Platform.resolvedExecutable, <String>[
      '--packages=${(await Isolate.packageConfig)!.toFilePath()}',
      'test/reset_cancel_app.dart',
    ]);
    expect('${app.stderr}', isEmpty);
    expect('${app.stdout}'.trim(), 'alive');
    expect(app.exitCode, 0);
  }, testOn: 'linux || mac-os');

  test('only the isolate that opened a pool can close it', () async {
    FakeServer server = await FakeServer.start(
      (Socket client, int number, int step, Uint8List b) =>
          client.add(step == 0 ? FakeServer.login : FakeServer.done),
    );
    PgNativePool pool = PgNativePool.open(
      host: '127.0.0.1',
      port: server.port,
      user: 'u',
      database: 'd',
      maxConnections: 1,
    );
    expect((await pool.query('SELECT 1')).rows, isEmpty);
    await Isolate.run(_closeCopy(pool));
    expect((await pool.query('SELECT 1')).rows, isEmpty);
    pool.close();
    expect(() => pool.query('SELECT 1'), throwsStateError);
    await server.stop();
  });

  test('a value of a wrong length fails its query only', () async {
    // 2 bytes for an int4, then a good answer for the next query
    Object? got = await reply(<int>[
      ...columns,
      ...message('D', <int>[0, 1, 0, 0, 0, 2, 0, 42]),
      ...end,
    ]);
    expect(got, fails('can not read the result'));
    // an int4[] that says it has 2^30 items
    List<int> array = message('T', <int>[
      0, 1, 0x6e, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3, 0xef, 0xff, 0xff, //
      0, 0, 0, 0, 0, 1,
    ]);
    got = await reply(<int>[
      ...array,
      ...message('D', <int>[
        0, 1, 0, 0, 0, 20, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 23, //
        0x40, 0, 0, 0, 0, 0, 0, 1,
      ]),
      ...end,
    ]);
    expect(got, fails('can not read the result'));
  });

  test('an error of the server: whole, cut, and with no end', () async {
    Object? got = await reply(<int>[
      ...message('E', 'SERROR\x00C42P01\x00Mno table\x00\x00'.codeUnits),
      ...ready,
    ]);
    expect((got as PgServerException).code, '42P01');
    expect(got.message, 'no table');
    // the last field has no end
    expect(
      await reply(message('E', 'SERROR\x00C42P01\x00Mno table'.codeUnits)),
      fails(bad),
    );
    // the server ends the connection: the query gets its error
    got = await reply(
      message('E', 'SFATAL\x00C57P01\x00Mbye\x00\x00'.codeUnits),
    );
    expect((got as PgServerException).code, '57P01');
  });

  test('more answers than queries', () async {
    // the first query has its answer already: it keeps it
    expect(
      await reply(<int>[...columns, ...row, ...end, ...row, ...end]),
      <Object?>[
        <Object?>[
          <String, Object?>{'n': 42},
        ],
      ],
    );
    // of 2 queries, the first has its answer, the second gets the bad one
    expect(
      await reply(<int>[
        ...columns,
        ...row,
        ...end,
        ...message('D', <int>[0, 9]),
        ...end,
      ], queries: 2),
      fails(bad),
    );
  });

  group('the login', () {
    test('an Authentication message that is cut', () async {
      expect(
        await login(message('R', <int>[0, 0])),
        fails('bad message in the login'),
      );
      // MD5 with a salt of 2 bytes
      expect(
        await login(auth(5, <int>[1, 2])),
        fails('bad message in the login'),
      );
    });

    test('a method that is not supported', () async {
      expect(await login(auth(99)), fails('auth method 99 is not supported'));
      expect(
        await login(auth(10, 'OTHER\x00\x00'.codeUnits)),
        fails('SASL method that is not supported'),
      );
    });

    test('SCRAM messages out of order', () async {
      const String order = 'SASL out of order';
      expect(await login(auth(11, 'r=x,s=eA==,i=1'.codeUnits)), fails(order));
      expect(await login(auth(12, 'v=eA=='.codeUnits)), fails(order));
      // the server skips the proof: it did not show that it knows the password
      expect(
        await login(<int>[
          ...auth(10, 'SCRAM-SHA-256\x00\x00'.codeUnits),
          ...trust,
        ]),
        fails(order),
      );
    });

    test('SCRAM with bad values, too many rounds, a wrong signature', () async {
      List<int> start(Uint8List _) =>
          auth(10, 'SCRAM-SHA-256\x00\x00'.codeUnits);
      // the first message of the client ends with its nonce
      List<int> Function(Uint8List) challenge(String Function(String) of) =>
          (Uint8List got) =>
              auth(11, of(latin1.decode(got).split('r=').last).codeUnits);
      Future<Object?> scram(
        String Function(String nonce) of, [
        List<int> last = const <int>[],
      ]) => ask(<List<int> Function(Uint8List)>[
        start,
        challenge(of),
        if (last.isNotEmpty) (_) => last,
      ]);
      const String badScram = 'bad SCRAM message';
      // not the nonce of the client, the same nonce, no salt, no rounds
      expect(await scram((_) => 'r=other,s=eA==,i=4096'), fails(badScram));
      expect(await scram((String n) => 'r=$n,s=eA==,i=4096'), fails(badScram));
      expect(await scram((String n) => 'r=${n}x,s=,i=4096'), fails(badScram));
      expect(await scram((String n) => 'r=${n}x,s=eA==,i=0'), fails(badScram));
      expect(await scram((String n) => 'r=${n}x,s=eA=='), fails(badScram));
      // 1,000,000 rounds is the limit: more would block the isolate
      expect(
        await scram((String n) => 'r=${n}x,s=eA==,i=1000001'),
        fails(badScram),
      );
      expect(
        await scram((String n) => 'r=${n}x,s=eA==,i=4096', <int>[
          ...auth(12, 'v=AAAA'.codeUnits),
          ...trust,
        ]),
        fails('the server does not know the password (SCRAM)'),
      );
    });

    test('a key that is too short, and an error', () async {
      expect(
        await login(<int>[
          ...auth(0),
          ...message('K', <int>[0, 0, 0, 1]),
        ]),
        fails(bad),
      );
      Object? got = await login(
        message('E', 'SFATAL\x00C28P01\x00Mno\x00\x00'.codeUnits),
      );
      expect((got as PgServerException).code, '28P01');
      // a message with a bad length
      expect(await login(<int>[0x52, 0, 0, 0, 2]), fails(bad));
    });
  });
}

Future<int> _rowsOf(int handle) async =>
    (await PgNativePool.fromHandle(handle)
            .query('SELECT n')
            .timeout(const Duration(seconds: 5)))
        .rows
        .length;

/// Closes a sent copy of [pool]. Made here, so no other object goes with it.
void Function() _closeCopy(PgNativePool pool) =>
    () => pool.close();
