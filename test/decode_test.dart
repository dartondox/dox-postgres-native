import 'dart:convert';
import 'dart:math';
import 'dart:typed_data';

import 'package:dox_postgres_native/src/pool.dart';
import 'package:test/test.dart';

// No database needed: the binary values are made by hand.
Uint8List bytes(void Function(ByteData d) fill, int length) {
  Uint8List b = Uint8List(length);
  fill(ByteData.sublistView(b));
  return b;
}

void main() {
  test('uuid, date, time and interval', () {
    Uint8List uuid = Uint8List.fromList(<int>[
      for (int i = 0; i < 16; i++) i * 17,
    ]);
    expect(decodeValue(2950, uuid), '00112233-4455-6677-8899-aabbccddeeff');
    // days since 2000-01-01
    expect(
      decodeValue(1082, bytes((ByteData d) => d.setInt32(0, 60), 4)),
      DateTime.utc(2000, 3),
    );
    expect(
      decodeValue(1082, bytes((ByteData d) => d.setInt32(0, 0x7fffffff), 4)),
      'infinity',
    );
    int micros = ((13 * 60 + 45) * 60 + 1) * 1000000 + 500000;
    expect(
      decodeValue(1083, bytes((ByteData d) => d.setInt64(0, micros), 8)),
      '13:45:01.5',
    );
    Uint8List interval = bytes((ByteData d) {
      d.setInt64(0, 7200000000); // 2 hours
      d.setInt32(8, 1); // 1 day
      d.setInt32(12, 1); // 1 month
    }, 16);
    expect(decodeValue(1186, interval), const Duration(days: 31, hours: 2));
  });

  test('an int4[] with a null, and an unknown type as bytes', () {
    Uint8List array = bytes((ByteData d) {
      d.setInt32(0, 1); // dimensions
      d.setInt32(4, 1); // has nulls
      d.setUint32(8, 23); // int4
      d.setInt32(12, 3); // size
      d.setInt32(16, 1); // lower bound
      d.setInt32(20, 4);
      d.setInt32(24, 7);
      d.setInt32(28, -1); // null
      d.setInt32(32, 4);
      d.setInt32(36, -2);
    }, 40);
    expect(decodeValue(1007, array), <int?>[7, null, -2]);
    expect(decodeValue(99999, Uint8List.fromList(<int>[1, 2])), <int>[1, 2]);
  });

  // the quick JSON parser must give what the Dart decoder gives, with the
  // same types (int or double, List<dynamic>, Map<String, dynamic>) and
  // key order, for simple and for other JSON
  test('json and jsonb are the same as the Dart decoder', () {
    List<String> docs = <String>[
      '["fast", "new"]',
      '[]',
      '{}',
      '[ ]',
      ' { } ',
      '"x"',
      '""',
      '0',
      '-0',
      '12',
      '-12',
      '123456789012345678',
      '1234567890123456789',
      '9223372036854775808',
      '1.5',
      '-0.0',
      '1e3',
      '1E3',
      '2.50',
      'true',
      'false',
      'null',
      '[true,false,null]',
      '{"a": 1, "b": [1, 2, {"c": "d"}], "e": null}',
      '{"b":1,"a":2,"b":3}',
      '{"k": "a\\"b"}',
      '"café"',
      '"\\u00e9"',
      '[1,\n\t2\r]',
      '[[[[[[[[[[1]]]]]]]]]]',
      '[' * 100 + ']' * 100,
      '"a\\nb"',
      '{"emoji": "\u{1F600}"}',
    ];
    Random r = Random(7);
    for (int i = 0; i < 2000; i++) {
      docs.add(jsonEncode(_randomJson(r, 0)));
    }
    for (String doc in docs) {
      Uint8List text = utf8.encode(doc);
      Object? want = json.decode(doc);
      expect(_shape(decodeValue(114, text)), _shape(want), reason: doc);
      Uint8List jsonb = Uint8List.fromList(<int>[1, ...text]);
      expect(_shape(decodeValue(3802, jsonb)), _shape(want), reason: doc);
    }
  });

  test('text: ASCII and UTF-8', () {
    for (String t in <String>[
      '',
      'plain',
      'caf\u00e9',
      '\u{1F600} x',
      'a\u0000b',
    ]) {
      expect(decodeValue(25, utf8.encode(t)), t);
      expect(decodeValue(1043, utf8.encode(t)), t);
    }
  });

  test('text: a non-ASCII character at each place, 8 bytes at a time', () {
    // the ASCII check reads 8 bytes at a time, then the rest one by one
    for (int n = 0; n <= 20; n++) {
      for (int at = -1; at < n; at++) {
        String t = String.fromCharCodes(
          List<int>.generate(n, (int i) => i == at ? 0xE9 : 0x61 + i % 26),
        );
        // also a view that does not start at byte 0 of its buffer
        Uint8List b = utf8.encode('xyz$t');
        expect(decodeValue(25, Uint8List.sublistView(b, 3)), t, reason: t);
      }
    }
  });

  test('text and JSON on both sides of the length for dox_convert', () {
    for (String unit in <String>['a', 'é', '高', '🎉', 'ab é高🎉', '\ufeff']) {
      for (int n in <int>[1, 31, 32, 62, 63, 64, 65, 66, 5000]) {
        String t = 'a' * n + unit;
        for (String s in <String>[unit * n, t, t.substring(1)]) {
          Uint8List b = utf8.encode('xyz$s');
          for (int oid in <int>[25, 142]) {
            expect(
              decodeValue(oid, Uint8List.sublistView(b, 3)),
              utf8.decode(utf8.encode(s)),
              reason: '$oid $unit $n',
            );
          }
          Object doc = <String, Object?>{
            s: <Object?>[s, 1.5, <Object?>[]],
          };
          expect(
            _shape(decodeValue(114, utf8.encode(jsonEncode(doc)))),
            _shape(jsonDecode(jsonEncode(doc))),
          );
        }
      }
    }
  });

  test('bad UTF-8 throws at each length', () {
    for (int n in <int>[1, 63, 64, 65, 5000]) {
      Uint8List b = utf8.encode('a' * n)..[n - 1] = 0xFF;
      expect(() => decodeValue(25, b), throwsFormatException, reason: '$n');
      expect(() => decodeValue(114, b), throwsFormatException, reason: '$n');
    }
  });

  test('bad json still throws', () {
    for (String doc in <String>[
      '[1,]',
      '{"a":1,}',
      '{"a"}',
      '01',
      '[1',
      'nul',
      '"a',
      '-',
    ]) {
      expect(
        () => decodeValue(114, utf8.encode(doc)),
        throwsFormatException,
        reason: doc,
      );
    }
  });
}

/// a value with the type of each part, as text
String _shape(Object? v) => switch (v) {
  List<dynamic>() => '${v.runtimeType}[${v.map(_shape).join(',')}]',
  Map<String, dynamic>() =>
    '${v.runtimeType}{${v.entries.map((MapEntry<String, dynamic> e) => '${jsonEncode(e.key)}:${_shape(e.value)}').join(',')}}',
  _ => '${v.runtimeType}:${jsonEncode(v)}',
};

Object? _randomJson(Random r, int depth) {
  int kind = r.nextInt(depth > 3 ? 5 : 7);
  switch (kind) {
    case 0:
      return null;
    case 1:
      return r.nextBool();
    case 2:
      return r.nextInt(1 << 32) - (1 << 31);
    case 3:
      return r.nextDouble() * 1000;
    case 4:
      // half plain ASCII (the quick path), half with escapes and non-ASCII
      List<int> chars = (r.nextBool() ? 'abc XYZ09_-/' : 'ab"\\\né\u{1F600}')
          .runes
          .toList();
      return String.fromCharCodes(<int>[
        for (int i = r.nextInt(8); i > 0; i--) chars[r.nextInt(chars.length)],
      ]);
    case 5:
      return <Object?>[
        for (int i = r.nextInt(5); i > 0; i--) _randomJson(r, depth + 1),
      ];
    default:
      return <String, Object?>{
        for (int i = r.nextInt(5); i > 0; i--)
          'k${r.nextInt(6)}': _randomJson(r, depth + 1),
      };
  }
}
