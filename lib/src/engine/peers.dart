part of '../pool.dart';

/// The requests of this isolate for transactions of other isolates.
///
/// The id of a transaction has the tag of its isolate. The keeper gives the
/// port for a tag once, and then the requests go straight to that isolate. It
/// sends the messages of the server back as they are, see [_Relay], and this
/// isolate reads them. So a value that can not go to another isolate group (a
/// `DateTime`, a [PgNativeRow]) never has to.
final class _Peers {
  _Peers(this._engine);

  final _Engine _engine;

  /// by tag
  final Map<int, _Peer> _peers = <int, _Peer>{};

  /// the requests with no answer
  final Map<int, _Asked> _open = <int, _Asked>{};
  int _lastKey = 0;

  /// [request] has its [_Request.tail], or needs none. Throws when there is no
  /// keeper.
  void send(_Request request, int transaction, _Pool pool) {
    int tag = transaction >> 32;
    _Peer? peer = _peers[tag];
    if (peer == null) {
      _engine.link.post(Say.find, <Object>[tag]);
      peer = _peers[tag] = _Peer();
    }
    int key = ++_lastKey;
    _open[key] = _Asked(request, tag, pool);
    List<Object?> message = <Object?>[
      Say.run,
      _engine.link.port,
      key,
      transaction,
      request.kind,
      request.sql.sql,
      request.binary,
      request.tail,
    ];
    SendPort? port = peer.port;
    port == null ? peer.waiting.add(message) : port.send(message);
  }

  /// The isolate of [tag] has [port].
  void found(int tag, SendPort port) {
    _Peer? peer = _peers[tag];
    if (peer == null) return;
    peer.port = port;
    peer.waiting.forEach(port.send);
    peer.waiting.clear();
  }

  /// There is no isolate with [tag], or it ended. The keeper ended its
  /// connections: the server rolls its transactions back, after the statement
  /// that runs there.
  void left(int tag) {
    _peers.remove(tag);
    for (int key in _open.keys.toList()) {
      if (_open[key]?.tag != tag) continue;
      _open.remove(key)?.request.fail(_Engine.closedTx());
    }
  }

  /// The answer to request [key]. [failure]: an ErrorResponse of the server.
  /// [error]: the text of another error.
  void done(
    int key,
    Uint8List? head,
    Uint8List rows,
    Uint8List? failure,
    String? error,
  ) {
    // null: it was over its time
    _Request? request = _open.remove(key)?.request;
    if (request == null) return;
    if (error != null) return request.fail(PgException(error));
    try {
      if (failure != null) {
        return request.fail(_Conn._serverError(failure, 0, failure.length));
      }
      if (head != null) {
        request.columns = _Columns.of(request.sql.sql, head, 0, head.length);
      }
      ByteData data = ByteData.sublistView(rows);
      int at = 0;
      while (at < rows.length) {
        int next = _Conn._endOf(data, at, rows.length);
        if (next < 0) _Broken.badMessage();
        _Conn._row(request, rows, data, at + 5, next);
        at = next;
      }
    } on _Broken catch (e) {
      return request.fail(e.error);
    } on Object catch (e, stack) {
      return request.fail(_Conn._unreadable(e), stack);
    }
    request.complete();
  }

  /// Fails what is over its time: the other isolate can be busy with Dart code.
  /// Gives the next time.
  int expire(int now) {
    int next = _Engine._never;
    for (int key in _open.keys.toList()) {
      _Asked? asked = _open[key];
      if (asked == null) continue;
      int at = asked.request.at + asked.pool.timeout;
      if (now < at) {
        next = min(next, at);
      } else {
        _open.remove(key);
        asked.request.fail(asked.pool.timedOut());
      }
    }
    return next;
  }

  /// Another isolate has a request for a transaction of this one.
  void run(_Relay request, int transaction) {
    _Conn? conn = _engine._txs[transaction];
    if (conn == null) return request.refuse(_Engine.closedTx());
    if (request.kind != _Request.isQuery) {
      return _engine.end(request, transaction);
    }
    conn.add(request);
    _engine._count(request, conn.pool);
  }
}

/// Another isolate with transactions that this one uses.
final class _Peer {
  /// null: the keeper did not answer yet
  SendPort? port;

  /// the messages for it until then, in their order
  final List<List<Object?>> waiting = <List<Object?>>[];
}

final class _Asked {
  _Asked(this.request, this.tag, this.pool);

  final _Request request;
  final int tag;

  /// for the timeout
  final _Pool pool;
}

/// A request of another isolate. It keeps the messages of the server.
final class _Relay extends _Request {
  _Relay(this._to, this._key, int kind, ParsedSql sql)
    : super(kind, null, sql, false);

  final SendPort _to;
  final int _key;

  // ponytail: all rows in one block, and a copy on the way. The other isolate
  // makes all rows of a query at once too.
  /// null: no row yet, as for each commit
  _ParamWriter? _rows;
  Uint8List? _failure;

  /// The DataRow in `b[at..end]`, with its head.
  void row(Uint8List b, int at, int end) => (_rows ??= _ParamWriter(
    1 << 10,
  ))._bytes(Uint8List.sublistView(b, at, end));

  /// The ErrorResponse in `b[at..end]`.
  void refused(Uint8List b, int at, int end) => _failure ??= b.sublist(at, end);

  @override
  void refuse(Object error) => _answer(error);

  @override
  void fail(Object error, [StackTrace? stack]) {
    _answer(error);
    _Engine.instance.less();
  }

  @override
  void complete() {
    _answer(null);
    _Engine.instance.less();
  }

  void _answer(Object? error) {
    bool works = error == null;
    _ParamWriter? rows = _rows;
    _to.send(<Object?>[
      Say.done,
      _key,
      works ? (columns ?? stmt?.columns)?.head : null,
      works && rows != null ? rows._out.sublist(0, rows._len) : _none,
      works ? null : _failure,
      works || _failure != null
          ? null
          : (error is PgException ? error.message : '$error'),
    ]);
  }

  static final Uint8List _none = Uint8List(0);
}
