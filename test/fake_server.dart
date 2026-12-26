import 'dart:async';
import 'dart:io';
import 'dart:typed_data';

/// A server that says what a test wants: for answers that Postgres does not
/// give at a known moment.
final class FakeServer {
  FakeServer._(this._server, this._answer) {
    _server.listen((Socket client) {
      int number = connections++;
      int step = 0;
      client.setOption(SocketOption.tcpNoDelay, true);
      client.listen(
        (Uint8List b) => _answer(client, number, step++, b),
        onError: (Object _) {},
        onDone: client.destroy,
      );
    });
  }

  final ServerSocket _server;
  final void Function(Socket client, int number, int step, Uint8List b) _answer;
  int connections = 0;

  int get port => _server.port;

  /// [answer] gets each part that a client sends: the number of the client, and
  /// of the part.
  static Future<FakeServer> start(
    void Function(Socket client, int number, int step, Uint8List b) answer, {
    Object host = '127.0.0.1',
    int port = 0,
  }) async => FakeServer._(await ServerSocket.bind(host, port), answer);

  Future<void> stop() => _server.close();

  static List<int> message(String type, List<int> body) {
    Uint8List length = Uint8List(4);
    ByteData.sublistView(length).setUint32(0, body.length + 4);
    return <int>[...type.codeUnits, ...length, ...body];
  }

  static final List<int> idle = message('Z', const <int>[0x49]);

  static final List<int> login = <int>[
    ...message('R', const <int>[0, 0, 0, 0]),
    ...message('K', const <int>[0, 0, 0, 1, 0, 0, 0, 2]),
    ...idle,
  ];

  /// of a query with no rows and no columns
  static final List<int> done = <int>[
    ...message('1', const <int>[]),
    ...message('n', const <int>[]),
    ...message('2', const <int>[]),
    ...message('C', 'SELECT 0\x00'.codeUnits),
    ...idle,
  ];
}

/// Between the driver and a real server. It counts the connections that are
/// open at the server, so a moment with too many can not be missed.
final class CountingProxy {
  CountingProxy._(this._server, this._host, this._to) {
    _server.listen(_forward);
  }

  final ServerSocket _server;
  final int _to;
  final String _host;
  int open = 0;
  int most = 0;

  /// of all connections, not the cancel requests
  int all = 0;

  int get port => _server.port;

  /// On the first address of `localhost`, which the driver tries first. A
  /// connect that is refused takes 2 s on Windows, so on another address each
  /// new connection would wait for that long.
  static Future<CountingProxy> start(String host, int to) async =>
      CountingProxy._(await ServerSocket.bind('localhost', 0), host, to);

  Future<void> stop() => _server.close();

  Future<void> _forward(Socket client) async {
    bool counted = false;
    client.done.ignore();
    Completer<Socket> connected = Completer<Socket>();
    Future<void> out = Future<void>.value();
    client.listen(
      (Uint8List b) {
        // A CancelRequest is no connection of the pool.
        if (!counted &&
            !(b.length >= 8 &&
                ByteData.sublistView(b).getUint32(4) == 80877102)) {
          counted = true;
          all++;
          if (++open > most) most = open;
        }
        out = out.then((_) async => (await connected.future).add(b));
      },
      onError: (Object _) {},
      onDone: () => out.then((_) async => (await connected.future).close()),
    );
    Socket server = await Socket.connect(_host, _to);
    client.setOption(SocketOption.tcpNoDelay, true);
    server
      ..setOption(SocketOption.tcpNoDelay, true)
      ..done.ignore();
    connected.complete(server);
    void end() {
      // before the driver can see it
      if (counted) open--;
      counted = false;
      client.destroy();
      server.destroy();
    }

    server.listen(client.add, onError: (Object _) {}, onDone: end);
  }
}
