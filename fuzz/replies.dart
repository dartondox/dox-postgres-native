import 'dart:math';
import 'dart:typed_data';

import 'src/async_fuzz_target.dart';
import 'src/fake_server.dart';
import 'src/wire.dart';

/// Bytes of a server as the answers to the queries of a connection, through
/// a socket on a loopback port: the read loop needs the socket and the poller.
/// Input: byte 0 the size of the pieces, byte 1 how many requests (1 to 8),
/// then one byte for each request (see [FakeServer.run]), then the bytes of
/// the server.
/// - Each request ends, with rows or with a `PgException`. No other error,
///   and none that no code catches.
/// - The bytes all at once and in pieces give the same result, for the
///   requests up to the first stream.
/// The values of the rows go through the checks and the decoders of the
/// result, so those are part of the target.
class RepliesTarget extends AsyncFuzzTarget {
  RepliesTarget();

  final FakeServer server = FakeServer(greets: true);

  @override
  String get name => 'replies';

  @override
  Future<void> setUp() => server.start();

  @override
  Future<void> recover() async {
    await server.stop();
    await server.start();
  }

  @override
  List<Uint8List> get seeds => seedFiles(name);

  @override
  List<String> get words => protocolWords;

  @override
  Future<void> check(Uint8List input, Random random) async {
    if (input.length < 2) return;
    int count = input[1] % 8 + 1;
    if (input.length < 2 + count) return;
    List<int> setup = input.sublist(2, 2 + count);
    Uint8List stream = Uint8List.sublistView(input, 2 + count);
    List<String> whole = await server.run(setup, stream, max(1, stream.length));
    List<String> parts = await server.run(setup, stream, pieceOf(input));
    // A stream is not sent together with other requests. The requests after
    // the first stream go out when it ends, and the bytes of this server do
    // not wait for them: in pieces, they can meet other bytes.
    int first = setup.indexWhere((int kind) => kind & 4 != 0);
    same(whole, parts, first < 0 ? count : first + 1);
  }
}

Future<void> main(List<String> args) => RepliesTarget().run(args);
