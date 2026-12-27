import 'dart:async';
import 'dart:io';
import 'dart:typed_data';

import 'package:dox_postgres_native/dox_postgres_native.dart';

/// Plays a Postgres server on a loopback port, for the fuzz targets: each
/// connection gets the same bytes, [stream], in pieces of [piece] bytes.
/// Then the server closes its side, so a query with no answer ends too.
class FakeServer {
  /// [greets]: the login goes well (no password), and [stream] is the answer
  /// to the first bytes after it. Else [stream] is the answer to the startup
  /// message.
  FakeServer({required this.greets});

  final bool greets;
  late ServerSocket _server;
  Uint8List stream = Uint8List(0);
  int piece = 1;

  /// AuthenticationOk and ReadyForQuery
  static const List<int> _welcome = <int>[
    0x52, 0, 0, 0, 8, 0, 0, 0, 0, //
    0x5a, 0, 0, 0, 5, 0x49,
  ];

  Future<void> start() async {
    _server = await ServerSocket.bind(InternetAddress.loopbackIPv4, 0);
    _server.listen(_serve);
  }

  Future<void> stop() => _server.close();

  void _serve(Socket socket) {
    socket.setOption(SocketOption.tcpNoDelay, true);
    // a client that left is not an error of the target
    socket.done.ignore();
    int turn = greets ? 0 : 1;
    // it reads to the end, so the client never gets a reset in place of
    // the bytes
    socket.listen(
      (Uint8List _) {
        if (turn == 0) socket.add(_welcome);
        if (turn == 1) unawaited(_send(socket, stream, piece));
        turn++;
      },
      onError: (_) {},
      onDone: socket.destroy,
    );
  }

  static Future<void> _send(Socket socket, Uint8List bytes, int piece) async {
    try {
      for (int at = 0; at < bytes.length; at += piece) {
        int end = at + piece < bytes.length ? at + piece : bytes.length;
        socket.add(Uint8List.sublistView(bytes, at, end));
        if (end < bytes.length) await socket.flush();
      }
      await socket.close();
    } on Object {
      // the client left
    }
  }

  /// Runs the requests of [setup] (one byte for each) on a new pool with one
  /// connection, with [stream] from the server in pieces of [piece] bytes.
  /// Gives what each request got, as text. Bit 0 of a setup byte: fast rows.
  /// Bit 2: a stream, 2 rows at a time. Bit 4: the same SQL as the others
  /// with this bit (a cached statement).
  Future<List<String>> run(List<int> setup, Uint8List stream, int piece) async {
    this.stream = stream;
    this.piece = piece;
    PgNativePool pool = PgNativePool.open(
      host: '127.0.0.1',
      port: _server.port,
      user: 'u',
      password: 'pw',
      database: 'd',
      maxConnections: 1,
    );
    try {
      return await Future.wait(<Future<String>>[
        for (int i = 0; i < setup.length; i++) _one(pool, i, setup[i]),
      ]);
    } finally {
      pool.close();
    }
  }

  static Future<String> _one(PgNativePool pool, int i, int kind) async {
    String sql = kind & 16 != 0 ? 'select 1' : 'select $i';
    bool fast = kind & 1 != 0;
    List<Object?> rows = <Object?>[];
    try {
      if (kind & 4 == 0) {
        PgNativeResult r = fast
            ? await pool.queryRows(sql)
            : await pool.query(sql);
        return 'rows: ${r.columns} ${r.rows}';
      }
      Stream<PgNativeResult> chunks = fast
          ? pool.streamRows(sql, chunkSize: 2)
          : pool.stream(sql, chunkSize: 2);
      await for (PgNativeResult r in chunks) {
        rows.addAll(r.rows);
      }
      return 'stream: $rows';
    } on PgException catch (e) {
      // every other type of error is a failure of the target
      return '$rows ${e.runtimeType}: $e';
    }
  }
}
