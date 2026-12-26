import 'dart:io';
import 'dart:math';
import 'dart:typed_data';

import 'fake_server.dart';

/// The files of `fuzz/corpus/[name]`, in the order of their names.
List<Uint8List> seedFiles(String name) {
  List<File> files = Directory('fuzz/corpus/$name')
      .listSync()
      .whereType<File>()
      .toList();
  files.sort((File a, File b) => a.path.compareTo(b.path));
  return <Uint8List>[for (File f in files) f.readAsBytesSync()];
}

/// Throws when the seed [file] does not give [want] in the result of its first
/// request. [head]: the bytes before those of the server. A target that only
/// compares two runs is also clean when each request fails, eg. with no login:
/// this check runs first.
Future<void> mustGive(
  FakeServer server,
  String file,
  int head,
  String want,
) async {
  Uint8List input = File('fuzz/corpus/$file').readAsBytesSync();
  Uint8List stream = Uint8List.sublistView(input, head);
  List<int> setup = <int>[head > 2 ? input[2] : 0];
  for (int piece in <int>[stream.length, 7]) {
    String got = (await server.run(setup, stream, piece)).single;
    if (!got.contains(want)) {
      throw StateError(
        'the target is broken: $file in pieces of $piece bytes gives\n$got\n'
        'and not\n$want',
      );
    }
  }
}

/// A part of the rows of the seeds `real_types` and `trust_rows`.
const String typesRow =
    'rows: [a, b, c, d, e, f, g, h, i, j, k, l, m, n, o, p, q, r, s, t, u, v, '
    'w, x, y, z, aa, ab, ac, ad, ae, af, ag, ah, ai, aj, ak, al, am] '
    '[{a: 1, b: -2, c: 3, d: 1.5, e: true, f: hé, g: -10.20, h: null, '
    'i: {x: [1, 2.5, é], y: {z: null}}, j: [1, 2], k: [[1, null], [3, 4]], '
    'l: 2024-05-06 00:00:00.000Z, m: 2024-05-06 07:08:09.000Z, n: , '
    'o: [1.5, 20000], p: a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11,';

/// The size of the pieces that byte 0 asks for: 1 to 64 bytes, but at most
/// 64 pieces, so a long input does not take long.
int pieceOf(Uint8List input) => max(input[0] % 64 + 1, input.length ~/ 64);

/// Throws when the first [count] requests got other results with the bytes
/// all at once ([whole]) than in pieces ([parts]).
void same(List<String> whole, List<String> parts, int count) {
  for (int i = 0; i < count; i++) {
    if (whole[i] != parts[i]) {
      throw StateError(
        'request $i: all at once and in pieces give other results:\n'
        '${whole[i]}\n${parts[i]}',
      );
    }
  }
}

/// Heads of messages and values that a change can insert.
const List<String> protocolWords = <String>[
  '1\x00\x00\x00\x04',
  '2\x00\x00\x00\x04',
  '3\x00\x00\x00\x04',
  'n\x00\x00\x00\x04',
  's\x00\x00\x00\x04',
  'I\x00\x00\x00\x04',
  't\x00\x00\x00\x06\x00\x00',
  'Z\x00\x00\x00\x05I',
  'Z\x00\x00\x00\x05T',
  'Z\x00\x00\x00\x05E',
  'C\x00\x00\x00\x0dSELECT 1\x00',
  'C\x00\x00\x00\x07DO\x00',
  'D\x00\x00\x00\x0b\x00\x01\x00\x00\x00\x01x',
  'D\x00\x00\x00\x0a\x00\x01\xff\xff\xff\xff',
  'T\x00\x00\x00\x1a\x00\x01n\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x17'
      '\x00\x04\x00\x00\x00\x00\x00\x01',
  'E\x00\x00\x00\x15SERROR\x00C0A000\x00\x00',
  'E\x00\x00\x00\x15SERROR\x00C26000\x00\x00',
  'E\x00\x00\x00\x15SFATAL\x00C57P01\x00\x00',
  'N\x00\x00\x00\x05\x00',
  'S\x00\x00\x00\x08a\x00b\x00',
  'A\x00\x00\x00\x0b\x00\x00\x00\x01c\x00\x00',
  'R\x00\x00\x00\x08\x00\x00\x00\x00',
  'R\x00\x00\x00\x08\x00\x00\x00\x03',
  'R\x00\x00\x00\x0c\x00\x00\x00\x05abcd',
  'R\x00\x00\x00\x17\x00\x00\x00\x0aSCRAM-SHA-256\x00\x00',
  'R\x00\x00\x00\x16\x00\x00\x00\x0br=x,s=eA==,i=1',
  'R\x00\x00\x00\x0e\x00\x00\x00\x0cv=eA==',
  'K\x00\x00\x00\x0c\x00\x00\x00\x01\x00\x00\x00\x02',
  '\x00\x00\x00\x17', // int4
  '\x00\x00\x00\x19', // text
  '\x00\x00\x00\x72', // json
  '\x00\x00\x03\xef', // int4[]
  '\x00\x00\x03\xf1', // text[]
  '\x00\x00\x04\x5a', // timestamp
  '\x00\x00\x06\xa4', // numeric
  '\x00\x00\x0e\xda', // jsonb
  '\x00\x00\x0b\x86', // uuid
  '\x00\x00\x00\x01\x00\x00\x00\x00\x00\x00\x00\x17\x00\x00\x00\x02'
      '\x00\x00\x00\x01', // the head of an int4[2]
  '\xff\xff\xff\xff',
  '\x7f\xff\xff\xff',
  '\x00\x00\x00\x00',
  '\x00',
];
