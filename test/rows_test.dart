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

Future<List<Map<String, dynamic>>> rows(
  String sql, [
  Map<String, Object?>? parameters,
]) async => (await pool.query(sql, parameters: parameters)).rows;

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

  // a Dart rule: only core types can go to another isolate group. A row in
  // the same group works, a row to another group needs a copy.
  for (bool groups in <bool>[true, false]) {
    test('a row to an isolate, other group: $groups', () async {
      ReceivePort hello = ReceivePort();
      ReceivePort got = ReceivePort();
      addTearDown(hello.close);
      addTearDown(got.close);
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
      SendPort worker = await hello.first as SendPort;
      Map<String, dynamic> row = (await rows('SELECT 1 AS a, 2 AS b')).single;
      if (groups) {
        expect(
          () => worker.send(<Object>[got.sendPort, row]),
          throwsArgumentError,
        );
        worker.send(<Object>[got.sendPort, Map<String, dynamic>.of(row)]);
      } else {
        worker.send(<Object>[got.sendPort, row]);
      }
      expect(await got.first, <String, dynamic>{'a': 1, 'b': 2});
    });
  }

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
