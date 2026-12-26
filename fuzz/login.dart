import 'dart:math';
import 'dart:typed_data';

import 'src/async_fuzz_target.dart';
import 'src/fake_server.dart';
import 'src/wire.dart';

/// Bytes of a server from the first message of a connection: the login (a
/// clear text password, MD5 and SCRAM requests, the key, an error), then
/// the first answers. Input: byte 0 the size of the pieces, byte 1 how many
/// queries wait for the login (1 to 3), then the bytes of the server. The
/// checks are those of the replies target. Before the run, a seed must log in
/// and give its rows.
// ponytail: the server does not know the nonce of the client, so SCRAM ends
// at the challenge. test/bad_server_test.dart has the steps after it.
class LoginTarget extends AsyncFuzzTarget {
  LoginTarget();

  final FakeServer server = FakeServer(greets: false);

  @override
  String get name => 'login';

  @override
  Future<void> setUp() async {
    await server.start();
    // a login with no password, then rows
    await mustGive(server, 'login/trust_rows', 2, typesRow);
  }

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
    List<int> setup = List<int>.filled(input[1] % 3 + 1, 0);
    Uint8List stream = Uint8List.sublistView(input, 2);
    List<String> whole = await server.run(setup, stream, max(1, stream.length));
    List<String> parts = await server.run(setup, stream, pieceOf(input));
    same(whole, parts, setup.length);
  }
}

Future<void> main(List<String> args) => LoginTarget().run(args);
