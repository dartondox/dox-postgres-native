import 'dart:convert';
import 'dart:math';
import 'dart:typed_data';

import 'package:covfuzz/covfuzz.dart';
import 'package:dox_postgres_native/dox_postgres_native.dart';

import 'src/fuzz_target.dart';

/// The decoders of the binary values of a result, one value at a time. Byte
/// 0 of an input picks the type, the rest is the value.
/// - JSON and jsonb must give what the Dart decoder gives, with the same
///   types, or fail like it.
/// - The text types must give what the Dart UTF-8 decoder gives.
/// - The other types must end. A value that a decoder can not read is an
///   error, and the read loop makes a failed query of it.
// ponytail: no arrays here. An array needs the length check of the read loop
// first (it is private), else a size of 2^30 makes a list of that size. The
// replies target sends arrays through the check.
class ValuesTarget extends FuzzTarget<Uint8List> {
  const ValuesTarget();

  static const List<int> _json = <int>[114, 3802];
  static const List<int> _text = <int>[25, 1043, 19, 1042, 18, 142];

  /// type and its size, 0: any size
  static const Map<int, int> _others = <int, int>{
    16: 1, // bool
    21: 2, // int2
    23: 4, // int4
    20: 8, // int8
    26: 4, // oid
    700: 4, // float4
    701: 8, // float8
    1082: 4, // date
    1083: 8, // time
    1114: 8, // timestamp
    1184: 8, // timestamptz
    1186: 0, // interval
    2950: 0, // uuid
    1700: 0, // numeric
    17: 0, // bytea
  };

  static final List<int> _oids = <int>[..._json, ..._text, ..._others.keys];

  @override
  String get name => 'values';

  @override
  String get library => 'package:dox_postgres_native/src/pool.dart';

  @override
  List<Uint8List> get seeds => <Uint8List>[
    for (String doc in <String>[
      '{"x":[1,2.5,"é"],"y":{"z":null},"t":true,"f":false}',
      '[1,-2,3.5e3,"a\\n\\u00e9\\ud83d\\ude00",[],{}]',
      ' {"a" : [ 1 , 2 ] } ',
      '"text"',
      '12345678901234567890',
      '{"a":{"a":{"a":{"a":[[[[1]]]]}}}}',
    ]) ...<Uint8List>[
      _seed(114, utf8.encode(doc)),
      _seed(3802, <int>[1, ...utf8.encode(doc)]),
    ],
    _seed(25, utf8.encode('plain text, 20 bytes')),
    _seed(25, utf8.encode('héllo wörld \u{1F600} and more text')),
    _seed(1043, <int>[0x61, 0xc3, 0x28, 0xe2, 0x82]),
    _seed(18, <int>[0x78]),
    _seed(16, <int>[1]),
    _seed(21, <int>[0xff, 0xfe]),
    _seed(23, <int>[0, 0, 0, 42]),
    _seed(20, <int>[0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]),
    _seed(26, <int>[0xff, 0xff, 0xff, 0xff]),
    _seed(700, <int>[0x3f, 0xc0, 0, 0]),
    _seed(701, <int>[0x7f, 0xf8, 0, 0, 0, 0, 0, 0]),
    _seed(1082, <int>[0x7f, 0xff, 0xff, 0xff]),
    _seed(1082, <int>[0, 0, 0x22, 0xb8]),
    _seed(1083, <int>[0, 0, 0, 0x0b, 0x87, 0x1d, 0x4d, 0x20]),
    _seed(1114, <int>[0x80, 0, 0, 0, 0, 0, 0, 0]),
    _seed(1184, <int>[0, 2, 0xbb, 0x9a, 0x5c, 0x6e, 0x40, 0]),
    _seed(1186, <int>[0, 0, 0, 1, 0xad, 0x27, 0x48, 0, 0, 0, 0, 1, 0, 0, 0, 1]),
    _seed(2950, <int>[for (int i = 0; i < 16; i++) i * 17]),
    // -10.20, NaN, 0.000123
    _seed(1700, <int>[0, 2, 0, 0, 0x40, 0, 0, 2, 0, 10, 0x07, 0xd0]),
    _seed(1700, <int>[0, 0, 0, 0, 0xc0, 0, 0, 0]),
    _seed(1700, <int>[0, 1, 0xff, 0xfe, 0, 0, 0, 6, 0x04, 0xce]),
    _seed(17, <int>[0, 1, 255]),
  ];

  static Uint8List _seed(int oid, List<int> value) =>
      Uint8List.fromList(<int>[_oids.indexOf(oid), ...value]);

  @override
  Uint8List mutate(Uint8List seed, Random random) => mutateBytes(seed, random);

  /// What a decoder throws for a value that it can not read.
  @override
  bool isClean(Object error) =>
      error is FormatException || error is RangeError || error is ArgumentError;

  @override
  void check(Uint8List input) {
    if (input.isEmpty) return;
    int oid = _oids[input[0] % _oids.length];
    Uint8List value = Uint8List.sublistView(input, 1);
    if (_json.contains(oid)) return _checkJson(oid, value);
    if (_text.contains(oid)) return _checkText(oid, value);
    // the read loop refuses another size before the decoder
    int size = _others[oid]!;
    if (size != 0 && size != value.length) return;
    decodeValue(oid, value);
  }

  static void _checkJson(int oid, Uint8List value) {
    Uint8List doc = value;
    if (oid == 3802) {
      // other versions of jsonb come back as bytes
      if (value.isEmpty || value[0] != 1) return;
      doc = Uint8List.sublistView(value, 1);
    }
    Object? want;
    bool bad = false;
    try {
      want = json.decode(utf8.decode(doc));
    } on FormatException {
      bad = true;
    }
    Object? got;
    try {
      got = decodeValue(oid, value);
    } on FormatException {
      if (bad) return;
      throw StateError('it refuses JSON that the Dart decoder reads');
    }
    if (bad) throw StateError('it reads JSON that the Dart decoder refuses');
    if (_shape(got) != _shape(want)) {
      throw StateError(
        'other JSON than the Dart decoder:\n${_shape(got)}\n${_shape(want)}',
      );
    }
  }

  static void _checkText(int oid, Uint8List value) {
    String? want;
    try {
      want = utf8.decode(value);
    } on FormatException {
      want = null;
    }
    Object? got;
    try {
      got = decodeValue(oid, value);
    } on FormatException {
      got = null;
    }
    if (got != want) throw StateError('other text than the Dart decoder');
  }

  /// a value with the type of each part, as text
  static String _shape(Object? v) => switch (v) {
    List<dynamic>() => '${v.runtimeType}[${v.map(_shape).join(',')}]',
    Map<String, dynamic>() =>
      '${v.runtimeType}{${v.entries.map(_entry).join(',')}}',
    _ => '${v.runtimeType}:$v',
  };

  static String _entry(MapEntry<String, dynamic> e) =>
      '${jsonEncode(e.key)}:${_shape(e.value)}';
}

Future<void> main(List<String> args) => const ValuesTarget().run(args);
