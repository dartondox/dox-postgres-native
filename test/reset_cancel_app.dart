import 'dart:async';
import 'dart:io';
import 'dart:isolate';
import 'dart:typed_data';

import 'package:dox_postgres_native/dox_postgres_native.dart';

import 'fake_server.dart';

// An app for bad_server_test.dart: something in front of the server resets each
// cancel connection. In its own process, and the server in its own isolate, so
// the reset comes around the write of the cancel.

const int _turns = 20;

/// For each turn a server on a port of its own. It resets all connections after
/// the first one, until it gets a message.
Future<void> _serve(SendPort to) async {
  bool resets = true;
  ReceivePort calm = ReceivePort()..listen((_) => resets = false);
  List<int> ports = <int>[];
  for (int i = 0; i < _turns; i++) {
    FakeServer server = await FakeServer.start((
      Socket client,
      int number,
      int step,
      Uint8List b,
    ) {
      if (step == 0) return client.add(FakeServer.login);
      // The cancelled query has no answer. On a slow machine the cancel comes
      // before the query goes out, and then the last query is on this one.
      if (number > 0 || !resets) client.add(FakeServer.done);
    });
    ServerSocket front = await ServerSocket.bind('127.0.0.1', 0);
    bool isFirst = true;
    front.listen((Socket client) {
      if (resets && !isFirst) return _reset(client);
      isFirst = false;
      _forward(client, server.port);
    });
    ports.add(front.port);
  }
  to.send((ports, calm.sendPort));
}

/// A close with a reset: SO_LINGER with a time of 0.
void _reset(Socket client) {
  bool mac = Platform.isMacOS;
  Uint8List on = Uint8List(8)..buffer.asByteData().setInt32(0, 1, Endian.host);
  client
    ..done.ignore()
    ..setRawOption(RawSocketOption(mac ? 0xffff : 1, mac ? 0x80 : 13, on))
    ..destroy();
}

Future<void> _forward(Socket client, int port) async {
  client.done.ignore();
  Socket server = await Socket.connect('127.0.0.1', port);
  server.done.ignore();
  client.listen(server.add, onError: (Object _) {}, onDone: server.destroy);
  server.listen(client.add, onError: (Object _) {}, onDone: client.destroy);
}

Future<void> _run(List<int> ports, SendPort calm) async {
  List<PgNativePool> pools = <PgNativePool>[];
  for (int port in ports) {
    PgNativePool pool = PgNativePool.open(
      host: '127.0.0.1',
      port: port,
      user: 'u',
      database: 'd',
      maxConnections: 1,
    );
    pools.add(pool);
    PgCancelToken token = PgCancelToken();
    Timer(const Duration(milliseconds: 50), token.cancel);
    try {
      await pool
          .query('SELECT 1', cancelToken: token)
          .timeout(const Duration(seconds: 5));
      print('no error');
    } on PgQueryCancelledException {
      // right
    }
  }
  calm.send(null);
  await Future<void>.delayed(const Duration(milliseconds: 100));
  for (PgNativePool pool in pools) {
    // the first connection of the server gives no answer: it is another one
    await pool.query('SELECT 2').timeout(const Duration(seconds: 5));
  }
}

Future<void> main() async {
  ReceivePort ready = ReceivePort();
  await Isolate.spawn(_serve, ready.sendPort);
  var (List<int> ports, SendPort calm) =
      await ready.first as (List<int>, SendPort);
  await runZonedGuarded(() async {
    try {
      await _run(ports, calm);
      print('alive');
    } on Object catch (e) {
      print('failed: $e');
    }
    exit(0);
  }, (Object e, StackTrace _) => print('guarded: $e'));
}
