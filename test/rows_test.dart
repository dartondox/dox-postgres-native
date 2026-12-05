import 'dart:collection';
import 'dart:io';
import 'dart:isolate';
import 'dart:typed_data';

import 'package:dox_postgres_native/dox_postgres_native.dart';
import 'package:dox_postgres_native/src/pool.dart' show debugRowValues;
import 'package:test/test.dart';

// Postgres like in CI. DB_PORT=5472 dart test, for another port.
String host = Platform.environment['DB_HOST'] ?? 'localhost';
int port = int.parse(Platform.environment['DB_PORT'] ?? '5432');

late PgNativePool pool;

/// the rows of `queryRows`: each one is a [PgNativeRow]
Future<List<Map<String, dynamic>>> rows(
  String sql, [
  Map<String, Object?>? parameters,
]) async => (await pool.queryRows(sql, parameters: parameters)).rows;

/// the rows of `query` and of `stream`: plain maps
Future<List<List<Map<String, dynamic>>>> plainRows(
  String sql, [
  Map<String, Object?>? parameters,
]) async {
  return <List<Map<String, dynamic>>>[
    (await pool.query(sql, parameters: parameters)).rows,
    for (PgNativeResult chunk
        in await pool.stream(sql, parameters: parameters).toList())
      chunk.rows,
  ];
}

/// the rows of `queryRows` and of `streamRows`
Future<List<List<PgNativeRow>>> fastRows(
  String sql, [
  Map<String, Object?>? parameters,
]) async {
  return <List<PgNativeRow>>[
    (await pool.queryRows(sql, parameters: parameters)).rows,
    for (PgNativeRows chunk
        in await pool.streamRows(sql, parameters: parameters).toList())
      chunk.rows,
  ];
}

/// an isolate that sends one message back: of another isolate group
/// ([groups], `Isolate.spawnUri`) or of this one
Future<SendPort> echoIsolate(bool groups) async {
  ReceivePort hello = ReceivePort();
  addTearDown(hello.close);
  if (groups) {
    await Isolate.spawnUri(
      Uri.dataFromString(
        "import 'dart:isolate';"
        'void main(List<String> a, SendPort out) {'
        ' ReceivePort port = ReceivePort(); out.send(port.sendPort);'
        ' port.listen((dynamic m) {'
        ' (m[0] as SendPort).send(m[1]); port.close(); }); }',
        mimeType: 'application/dart',
      ),
      <String>[],
      hello.sendPort,
    );
  } else {
    await Isolate.spawn(_echo, hello.sendPort);
  }
  return await hello.first as SendPort;
}

/// [row] after a trip to an echo isolate and back
Future<Object?> echoed(bool groups, Map<String, dynamic> row) async {
  SendPort worker = await echoIsolate(groups);
  ReceivePort got = ReceivePort();
  addTearDown(got.close);
  worker.send(<Object>[got.sendPort, row]);
  return got.first;
}

/// JSON of more than 4 KB: the Dart decoder reads it, not the small parser
final Map<String, dynamic> bigJson = <String, dynamic>{
  for (int i = 0; i < 300; i++) 'key_$i': <Object?>['value $i', i, null],
};

/// one row with each type that can go to another isolate group. Not in
/// it: `DateTime` and `Duration` (an interval), which Dart does not send
/// to another group.
const String typesSql =
    'SELECT 1::int2 AS i2, 2::int4 AS i4, 9007199254740993::int8 AS i8, '
    '1.5::float8 AS f8, 12345.678901::numeric AS num, true AS b, '
    "'text é' AS t, 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid AS u, "
    "'\\x010203'::bytea AS by, '12:34:56'::time AS tm, NULL::int AS n, "
    """'{"a": [1, "x", null], "b": {"c": true}}'::json AS j, """
    """'{"a": [1, "x", null], "b": {"c": true}}'::jsonb AS jb, """
    r"""'{"e": "caf\u00e9 \"q\"", "f": 1.5}'::jsonb AS esc, """
    '@big::jsonb AS big, ARRAY[1, 2]::int4[] AS ai, '
    "ARRAY['x', NULL]::text[] AS at, "
    """ARRAY['{"k": 1}', '[2, "y"]']::jsonb[] AS aj, """
    """ARRAY['{"k": 1}', '[2, "y"]']::json[] AS ajs""";

final Map<String, dynamic> typesRow = <String, dynamic>{
  'i2': 1,
  'i4': 2,
  'i8': 9007199254740993,
  'f8': 1.5,
  'num': '12345.678901',
  'b': true,
  't': 'text é',
  'u': 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11',
  'by': Uint8List.fromList(<int>[1, 2, 3]),
  'tm': '12:34:56',
  'n': null,
  'j': <String, dynamic>{
    'a': <Object?>[1, 'x', null],
    'b': <String, dynamic>{'c': true},
  },
  'jb': <String, dynamic>{
    'a': <Object?>[1, 'x', null],
    'b': <String, dynamic>{'c': true},
  },
  'esc': <String, dynamic>{'e': 'café "q"', 'f': 1.5},
  'big': bigJson,
  'ai': <int>[1, 2],
  'at': <String?>['x', null],
  'aj': <Object?>[
    <String, dynamic>{'k': 1},
    <Object?>[2, 'y'],
  ],
  'ajs': <Object?>[
    <String, dynamic>{'k': 1},
    <Object?>[2, 'y'],
  ],
};

void main() {
  setUpAll(
    () => pool = PgNativePool.open(
      host: host,
      port: port,
      user: 'postgres',
      password: 'postgres',
      database: 'postgres',
      maxConnections: 1,
      applicationName: 'dpg_rows',
    ),
  );
  tearDownAll(() => pool.close());

  // a row shares its column index with the other rows of the sql, but it
  // must act like a map of its own
  group('a row is a normal map', () {
    const String sql =
        "SELECT n AS a, 'x' || n AS b, NULL::int AS c "
        'FROM generate_series(1, 2) n';

    test('keys, values and lookups', () async {
      Map<String, dynamic> row = (await rows(sql)).first;
      expect(row.keys, <String>['a', 'b', 'c']);
      expect(row.values, <Object?>[1, 'x1', null]);
      expect(row.length, 3);
      expect(row.isEmpty, isFalse);
      expect(row['b'], 'x1');
      expect(row.containsKey('c'), isTrue);
      expect(row['c'], isNull);
      expect(row.containsKey('zz'), isFalse);
      expect(row['zz'], isNull);
      expect(row.toString(), '{a: 1, b: x1, c: null}');
      expect(Map<String, dynamic>.of(row), <String, dynamic>{
        'a': 1,
        'b': 'x1',
        'c': null,
      });
    });

    test('a key made at run time finds the same value', () async {
      Map<String, dynamic> row = (await rows(sql)).first;
      String made = String.fromCharCodes('b'.codeUnits);
      expect(identical(made, 'b'), isFalse);
      expect(row[made], 'x1');
      expect(row['b'], 'x1');
      Object notText = 1;
      expect(row[notText], isNull);
    });

    test('a write changes that row only', () async {
      List<Map<String, dynamic>> list = await rows(sql);
      list[0]['b'] = 'changed';
      expect(list[0]['b'], 'changed');
      expect(list[1]['b'], 'x2');
      // the same sql again: the shared index did not change
      expect((await rows(sql))[0]['b'], 'x1');
    });

    test('add, remove and clear', () async {
      List<Map<String, dynamic>> list = await rows(sql);
      Map<String, dynamic> row = list[0];
      row['d'] = 4;
      expect(row.keys, <String>['a', 'b', 'c', 'd']);
      expect(row['d'], 4);
      row['a'] = 9; // after the add, the row has its own map
      expect(row['a'], 9);
      expect(row.remove('b'), 'x1');
      expect(row.keys, <String>['a', 'c', 'd']);
      expect(row.containsKey('b'), isFalse);
      row.clear();
      expect(row.isEmpty, isTrue);
      expect(row.keys, isEmpty);
      // the other rows and a new query keep all columns
      expect(list[1].keys, <String>['a', 'b', 'c']);
      expect((await rows(sql))[0].keys, <String>['a', 'b', 'c']);
    });
  });

  test('text: the ASCII check stops at the end of the value', () async {
    // In the result buffer of Rust, the i32 length (little endian) of the
    // next value comes straight after a value. A length of 233 starts with
    // the byte 0xE9, a non-ASCII byte. The 8-byte check must not read it.
    // Lengths 0 to 17 put the end of `t` at each place in a word.
    // ponytail: a check that reads past the end still gives the same text
    // here (the decoder reads only the value); it can only throw at the
    // end of the buffer, which decode_test covers.
    String long = 'b' * 233;
    for (int n = 0; n <= 17; n++) {
      String t = 'a' * n;
      for (List<Map<String, dynamic>> got in <List<Map<String, dynamic>>>[
        await rows("SELECT repeat('a', $n) AS t, repeat('b', 233) AS u"),
        ...await plainRows(
          "SELECT repeat('a', $n) AS t, repeat('b', 233) AS u",
        ),
      ]) {
        expect(got.single['t'], t, reason: '$n');
        expect(got.single['u'], long, reason: '$n');
      }
    }
  });

  test('keys is a live view, and a change while iterating throws', () async {
    const String sql = 'SELECT 1 AS a, 2 AS b, 3 AS c';
    Map<String, dynamic> row = (await rows(sql)).single;
    Iterable<String> keys = row.keys;
    Iterable<MapEntry<String, dynamic>> entries = row.entries;
    row.remove('b');
    expect(keys.toList(), <String>['a', 'c']);
    expect(entries.map((MapEntry<String, dynamic> e) => e.key), <String>[
      'a',
      'c',
    ]);
    row.clear();
    expect(keys.length, 0);
    expect(keys, isEmpty);

    Map<String, dynamic> fresh = (await rows(sql)).single;
    expect(() {
      for (String k in fresh.keys) {
        fresh['new_$k'] = 1;
      }
    }, throwsConcurrentModificationError);
    Map<String, dynamic> other = (await rows(sql)).single;
    expect(
      () => other.forEach((String k, dynamic v) => other.remove('c')),
      throwsConcurrentModificationError,
    );
    // a new value for a column is not a change of the keys
    Map<String, dynamic> third = (await rows(sql)).single;
    for (String k in third.keys) {
      third[k] = 0;
    }
    expect(third, <String, dynamic>{'a': 0, 'b': 0, 'c': 0});
  });

  test('new columns of the same sql: old rows keep theirs', () async {
    await pool.query('DROP TABLE IF EXISTS dpg_rows_t');
    await pool.query('CREATE TABLE dpg_rows_t (id int)');
    await pool.query('INSERT INTO dpg_rows_t VALUES (1)');
    const String sql = 'SELECT * FROM dpg_rows_t';
    Map<String, dynamic> before = (await rows(sql)).single;
    await pool.query("ALTER TABLE dpg_rows_t ADD COLUMN name text DEFAULT 'x'");
    Map<String, dynamic> after = (await rows(sql)).single;
    expect(before, <String, dynamic>{'id': 1});
    expect(after, <String, dynamic>{'id': 1, 'name': 'x'});
    await pool.query('DROP TABLE dpg_rows_t');
  });

  test(
    'two columns with the same name: the first place, the last value',
    () async {
      // like a map that gets the columns one after the other
      Map<String, dynamic> row = (await rows('SELECT 1 AS id, 2 AS x, 3 AS id'))
          .single;
      expect(row.keys, <String>['id', 'x']);
      expect(row['id'], 3);
      expect(row.length, 2);
    },
  );

  // a Dart rule: only core types can go to another isolate group. The
  // rows of query() and stream() are plain maps, so they go to any isolate.
  for (bool groups in <bool>[true, false]) {
    test('a plain row to an isolate, other group: $groups', () async {
      List<List<Map<String, dynamic>>> lists = await plainRows(
        typesSql,
        <String, Object?>{'big': bigJson},
      );
      expect(lists, hasLength(2));
      for (List<Map<String, dynamic>> list in lists) {
        Map<String, dynamic> row = list.single;
        expect(row, isA<LinkedHashMap<String, dynamic>>());
        expect(row, isNot(isA<PgNativeRow>()));
        expect(row, typesRow);
        expect(await echoed(groups, row), typesRow);
      }
    });

    // a row of queryRows() and streamRows() needs a copy for another group
    test('a PgNativeRow to an isolate, other group: $groups', () async {
      List<List<PgNativeRow>> lists = await fastRows(
        typesSql,
        <String, Object?>{'big': bigJson},
      );
      expect(lists, hasLength(2));
      for (List<PgNativeRow> list in lists) {
        PgNativeRow row = list.single;
        expect(row, typesRow);
        if (groups) {
          await expectLater(echoed(groups, row), throwsArgumentError);
          Map<String, dynamic> copy = Map<String, dynamic>.of(row);
          expect(copy, isA<LinkedHashMap<String, dynamic>>());
          expect(await echoed(groups, copy), typesRow);
        } else {
          expect(await echoed(groups, row), typesRow);
        }
      }
    });
  }

  // queryRows() and streamRows() are in an extension, so the class has
  // no new member
  test('a class that implements the pool needs no new member', () async {
    PgNativePool wrapped = _ReleasedPool(pool);
    expect(
      (await wrapped.query('SELECT 1 AS a')).rows.single,
      <String, dynamic>{'a': 1},
    );
  });

  test('a plain row: two columns with the same name', () async {
    for (List<Map<String, dynamic>> list in await plainRows(
      'SELECT 1 AS id, 2 AS x, 3 AS id',
    )) {
      expect(list.single.keys, <String>['id', 'x']);
      expect(list.single, <String, dynamic>{'id': 3, 'x': 2});
    }
  });

  test('the rows of a stream are normal maps too', () async {
    for (List<Map<String, dynamic>> list in <List<Map<String, dynamic>>>[
      ...await plainRows('SELECT n AS a FROM generate_series(1, 2) n'),
      ...await fastRows('SELECT n AS a FROM generate_series(1, 2) n'),
    ]) {
      list[0]['b'] = 1;
      expect(list[0], <String, dynamic>{'a': 1, 'b': 1});
      expect(list[1], <String, dynamic>{'a': 2});
    }
  });

  test('forEach of a row: the keys in order, and a change throws', () async {
    Map<String, dynamic> row = (await rows('SELECT 1 AS id, 2 AS x, 3 AS id'))
        .single;
    List<String> seen = <String>[];
    row.forEach((String k, dynamic v) => seen.add('$k=$v'));
    expect(seen, <String>['id=3', 'x=2']);
    expect(
      () => row.forEach((String k, dynamic v) => row.remove('x')),
      throwsConcurrentModificationError,
    );
    seen.clear();
    row.forEach((String k, dynamic v) => seen.add('$k=$v'));
    expect(seen, <String>['id=3']);
  });

  test('a row keeps no value of a column that a later one hides', () async {
    Map<String, dynamic> row = (await rows("SELECT 'big' AS a, 1 AS a")).single;
    expect(row, <String, dynamic>{'a': 1});
    expect(debugRowValues(row), <Object?>[null, 1]);
  });

  test('a remove of a key that is not there changes nothing', () async {
    Map<String, dynamic> row = (await rows('SELECT 1 AS a, 2 AS b')).single;
    for (String _ in row.keys) {
      expect(row.remove('zz'), isNull);
    }
    expect(row, <String, dynamic>{'a': 1, 'b': 2});
  });

  // the row may be kept (eg. in a cache) after a big or secret value left it
  test('a removed value does not stay in memory', () async {
    for (void Function(Map<String, dynamic>) drop
        in <void Function(Map<String, dynamic>)>[
          (Map<String, dynamic> r) => r.remove('b'),
          (Map<String, dynamic> r) => r.clear(),
          (Map<String, dynamic> r) {
            r['z'] = 1;
            r['b'] = null;
          },
        ]) {
      (Map<String, dynamic>, WeakReference<Object>) made =
          await Future<(Map<String, dynamic>, WeakReference<Object>)>(() async {
            Map<String, dynamic> row = (await rows(
              "SELECT 1 AS a, '\\x010203'::bytea AS b",
            )).single;
            Object value = row['b'] as Object;
            drop(row);
            return (row, WeakReference<Object>(value));
          });
      await _collect(made.$2);
      expect(made.$2.target, isNull);
      expect(made.$1.containsKey('b') && made.$1['b'] != null, isFalse);
    }
  });

  // a Map parameter is written as JSON in one pass to UTF-8
  test('a map parameter as json and jsonb', () async {
    Map<String, dynamic> value = <String, dynamic>{
      'plain': 'text',
      'escape': 'a"b\\c\nd',
      'unicode': 'café \u{1F600}',
      'list': <Object?>[
        1,
        2.5,
        true,
        null,
        <String, int>{'n': 1},
      ],
    };
    Map<String, dynamic> row = (await rows(
      'SELECT @v::json AS j, @v::jsonb AS b',
      <String, Object?>{'v': value},
    )).single;
    expect(row['j'], value);
    expect(row['b'], value);
  });
}

/// waits until the GC took the target of [ref], for some time at most
Future<void> _collect(WeakReference<Object> ref) async {
  List<Uint8List> fill = <Uint8List>[];
  for (int i = 0; i < 300 && ref.target != null; i++) {
    fill.add(Uint8List(4 << 20));
    if (fill.length > 8) fill.clear();
    await Future<void>.delayed(const Duration(milliseconds: 2));
  }
}

/// sends one message back to the port in it
void _echo(SendPort out) {
  ReceivePort port = ReceivePort();
  out.send(port.sendPort);
  port.listen((dynamic m) {
    List<Object?> message = m as List<Object?>;
    (message[0] as SendPort).send(message[1]);
    port.close();
  });
}

/// A pool that implements [PgNativePool] with the members of the released
/// 3.2.2 and no `noSuchMethod`. A new member of the class is a compile
/// error here, as in an app that has such a class (eg. a fake for tests).
class _ReleasedPool implements PgNativePool {
  _ReleasedPool(this.inner);

  final PgNativePool inner;

  @override
  int get handle => inner.handle;

  @override
  Future<PgNativeResult> query(
    String sql, {
    Object? parameters,
    int transaction = 0,
    PgCancelToken? cancelToken,
  }) => inner.query(sql, parameters: parameters, transaction: transaction);

  @override
  Stream<PgNativeResult> stream(
    String sql, {
    Object? parameters,
    int transaction = 0,
    int chunkSize = 1000,
    PgCancelToken? cancelToken,
  }) => inner.stream(sql, parameters: parameters, chunkSize: chunkSize);

  @override
  Future<int> begin() => inner.begin();

  @override
  Future<void> commit(int transaction) => inner.commit(transaction);

  @override
  Future<void> rollback(int transaction) => inner.rollback(transaction);

  @override
  void close() => inner.close();
}
