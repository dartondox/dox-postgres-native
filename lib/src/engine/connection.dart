part of '../pool.dart';

/// A prepared statement of one connection.
final class _Stmt {
  _Stmt(this.key, this.sql, this.binary, this.name, [this._head, this.at = -1]);

  final int key;

  /// in UTF-8, as the server got it
  Uint8List sql;

  /// see [_Request.binary]
  final Uint8List? binary;

  /// with the zero byte at its end
  final Uint8List name;

  /// Its place in [MovedStatements], -1 for one that this isolate prepared.
  final int at;

  /// The RowDescription of a statement that another isolate prepared, until
  /// its first use here.
  Uint8List? _head;
  _Columns? _columns;

  /// from its Describe
  _Columns? get columns {
    Uint8List? head = _head;
    if (head != null) {
      _head = null;
      _columns = _Columns.of(sql, head, 0, head.length);
    }
    return _columns;
  }

  set columns(_Columns? columns) => _columns = columns;

  /// the tick of its last use
  int used = 0;

  bool isFor(_Request request) {
    Uint8List other = request.sql.sql;
    if (!identical(sql, other)) {
      if (!_same(sql, other)) return false;
      // the next check needs no bytes
      sql = other;
    }
    return _same(binary, request.binary);
  }

  static bool _same(Uint8List? a, Uint8List? b) {
    if (identical(a, b)) return true;
    if (a == null || b == null || a.length != b.length) return false;
    for (int i = 0; i < a.length; i++) {
      if (a[i] != b[i]) return false;
    }
    return true;
  }
}

/// The connection can not go on.
final class _Broken implements Exception {
  _Broken(this.error);

  final Object error;

  static Never badMessage() => throw _Broken(
    PgException('dox_postgres_native: bad message from the server'),
  );
}

/// One Postgres connection.
///
/// Queries use the extended query protocol, pipelined: many can wait for
/// their answers. Each one ends with its own Sync, so an error fails only
/// that query. A statement is prepared once (Parse and Describe), later uses
/// send only Bind and Execute. All result columns are binary.
///
/// A [_Solo] request is never pipelined with another one: it waits until the
/// ones before it are done, and the ones after it wait for its end.
final class _Conn extends _ParamWriter {
  /// A new one, see [dial].
  _Conn(this.pool, this.slot) : _born = Timeline.now {
    _until = _born + _connectTime;
    _Engine.instance.dueAt(_until);
  }

  /// One that another isolate had, see [take].
  _Conn.taken(this.pool, this.slot, this._born, this._last);

  // The steps, in their order. [asking]: the server says if it has TLS.
  static const int dialing = 0;
  static const int asking = 1;
  static const int shaking = 2;
  static const int greeting = 3;
  static const int ready = 4;
  static const int closed = 5;

  /// connect and login, in microseconds
  static const int _connectTime = 15000000;

  /// Most statements of one connection. For a new one over that, the one
  /// used longest ago is closed.
  static const int _maxStmts = 512;

  /// A query can be in the socket of the server, not read yet, when its
  /// CancelRequest comes. Then the server ignores the cancel. So while the
  /// query still runs, the cancel is sent again after this long.
  static const int _cancelAgain = 50000;

  final _Pool pool;
  late final Login _login = Login(pool.config);
  int state = dialing;

  /// Its number at the keeper, 0 when the keeper took it back. The keeper owns
  /// the socket: this isolate only uses it, and never closes it.
  int slot;

  /// connect and login must be done by then
  int _until = 0;

  /// The connect to this address must be done by then: the next one gets its
  /// part of the time too.
  int _dialUntil = _Engine._never;

  /// -1: none now
  int _fd = -1;

  /// see [Poller.newUse]
  int use = 0;

  /// Where the socket goes: an IP address, or the path of a Unix socket.
  String _address = '';

  /// the host can have another address by now
  bool _stale = false;

  /// null: plain text
  _Secure? _tls;

  /// for the [Tls] object of this socket, see [Tls.borrow]. 0: none.
  int _ticket = 0;

  /// the process id and the secret of the server, for a CancelRequest
  Uint8List? _key;

  /// the id of the transaction that owns this connection, or 0
  int tx = 0;

  /// the time of the last answer
  int _last = 0;

  final int _born;

  /// Over the greatest age: it takes no new request, and closes when it is free.
  bool _old = false;

  /// in the list of connections to flush
  bool dirty = false;

  /// how many bytes of the out buffer the socket has
  int _sent = 0;

  /// the socket is full: the poller tells when it is not
  bool _blocked = false;

  /// the requests that wait for their answers, the first one next
  _Request? _head;
  _Request? _newest;

  /// The requests that wait: for the login, for a [_Solo] one before them, or
  /// for a cancel. A [_Solo] one always comes here first.
  List<_Request> _early = <_Request>[];

  /// the request that has the connection for itself now
  _Solo? _solo;

  /// A CancelRequest is on the way. Until its end, no other query runs here: it
  /// would stop that one.
  bool _cancelling = false;

  /// when the last one was sent
  int _cancelAt = 0;

  /// New requests go to [_early].
  bool holds = true;

  /// The pool gives it no new request, see [_Pool.pick].
  bool alone = false;

  /// requests with no answer
  int load = 0;

  /// the ones that this isolate used
  final Map<int, _Stmt> _stmts = <int, _Stmt>{};

  /// The ones of the isolates before. In memory of the keeper, so null after
  /// [close].
  MovedStatements? _moved;

  /// how many the server has, also the ones that are only in [_moved]
  int _count = 0;

  /// The names of statements that are not in [_stmts] after an error, but the
  /// server may still have them. The next query closes them.
  List<Uint8List> _closing = <Uint8List>[];
  int _uses = 0;
  int _names = 0;

  // ---- connect ----

  /// The connect of the socket [fd] to [address] is on the way. [more]: how many
  /// addresses come after it.
  void dial(int fd, String address, int ticket, int more) {
    _Engine engine = _Engine.instance;
    if (more > 0) {
      // the first request has not more time than [_Pool.timeout]
      int now = Timeline.now;
      int whole = min(_connectTime, pool.timeout);
      int left = max(0, _born + whole - now);
      _dialUntil = now + left ~/ (more + 1);
      engine.dueAt(_dialUntil);
    }
    _ticket = ticket;
    _fd = fd;
    _address = address;
    use = engine.poller.newUse();
    engine.conns[fd] = this;
    engine.poller.set(fd, c.epollOut, add: true, use: use);
    engine.watch();
  }

  /// It is ready: another isolate used the socket [fd] and gave it to the pool.
  /// [ticket]: 0 for plain text. [state]: of its [_save]. [log], [length]: see
  /// [MovedStatements].
  void take(
    int fd,
    String address,
    int ticket,
    Uint8List? key,
    List<Object?> state,
    int log,
    int length,
  ) {
    _Engine engine = _Engine.instance;
    _fd = fd;
    _address = address;
    use = engine.poller.newUse();
    engine.conns[fd] = this;
    _key = key;
    if (ticket != 0) _tls = _Secure(Tls.borrow(ticket), fd);
    _names = state[0]! as int;
    _uses = state[1]! as int;
    _count = state[2]! as int;
    Uint8List closing = state[3]! as Uint8List;
    for (int at = 0; at < closing.length;) {
      int end = closing.indexOf(0, at) + 1;
      _closing.add(closing.sublist(at, end));
      at = end;
    }
    if (length > 0) _moved = MovedStatements(log, length);
    this.state = ready;
    _update();
    if (pool.maxAge != 0) engine.dueAt(_born + pool.maxAge);
    if (pool.idle != 0) engine.dueAt(_last + pool.idle);
    engine.poller.set(fd, c.epollIn, add: true, use: use);
    engine.watch();
  }

  /// The state for [take] of the next isolate, and in [fresh] the statements
  /// that the keeper does not have yet.
  List<Object?> _save(BytesBuilder fresh) {
    for (_Stmt stmt in _stmts.values) {
      if (stmt.at >= 0) {
        _moved!.use(stmt.at, stmt.used);
        continue;
      }
      fresh.add(
        MovedStatements.record(
          stmt.key,
          stmt.used,
          stmt.sql,
          stmt.binary,
          stmt.name,
          stmt.columns!.head,
        ),
      );
    }
    BytesBuilder closing = BytesBuilder();
    _closing.forEach(closing.add);
    return <Object?>[_names, _uses, _count, closing.takeBytes()];
  }

  /// Nothing uses it, and nothing is on the way: another isolate can have it.
  bool get isFree =>
      state == ready &&
      load == 0 &&
      tx == 0 &&
      !_cancelling &&
      _len == 0 &&
      _heldLen == 0;

  /// The pool gets this free connection for another isolate.
  void give() {
    _Secure? tls = _tls;
    // With a part of a record on the way only this isolate can go on. That is
    // rare, so a new connection takes this place.
    if (_old || tls != null && !tls.isIdle) return close();
    BytesBuilder fresh = BytesBuilder(copy: false);
    List<Object?> state = _save(fresh);
    int slot = this.slot;
    // no [Say.lost] for it
    this.slot = 0;
    // Nothing here uses the [Tls] object and [_moved] after this, and only then
    // the message says so.
    close();
    _Engine.instance.link.give(
      slot,
      _last,
      tls != null,
      state,
      fresh.takeBytes(),
    );
  }

  /// Gives the socket back for one to the next address. [why]: what this one
  /// said.
  void _redial(String why) {
    _dialUntil = _Engine._never;
    _leaveSocket();
    _Engine.instance.link.send(Say.redial, <Object>[slot, why]);
  }

  void _dialed(int events) {
    int error = c.socketError(_fd);
    int up = error != 0 ? -1 : c.dialState(_fd, events);
    if (up == 0) return;
    if (up < 0) {
      return _redial(error != 0 ? c.errorText(error) : 'the connect failed');
    }
    _dialUntil = _Engine._never;
    _Engine.instance.poller.set(_fd, c.epollIn, use: use);
    if (_ticket != 0) {
      state = asking;
      _bytes(_sslRequest);
      _Engine.instance.touch(this);
    } else {
      _startup();
    }
  }

  void _startup() {
    state = greeting;
    _bytes(_login.startup());
    _Engine.instance.touch(this);
  }

  // ---- TLS ----

  static final Uint8List _sslRequest = Uint8List.fromList(const <int>[
    0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f, //
  ]);

  /// The one byte that answers the [_sslRequest].
  void _sslAnswer() {
    Uint8List b = Uint8List(2);
    int count = c.recv(_fd, b, b.length);
    if (count < 0) {
      int error = c.errno();
      if (c.isWait(error)) return;
      return lost(_talkError(error));
    }
    if (count == 0) return lost(PgException('connection closed'));
    if (count > 1) {
      // someone in the middle
      return lost(
        pool.config.error('the server sent data before the TLS handshake'),
      );
    }
    switch (b[0]) {
      case 0x53: // S
        try {
          _tls = _Secure(Tls.borrow(_ticket), _fd);
        } on TlsException catch (e) {
          return lost(pool.config.tlsError(e.message));
        }
        state = shaking;
        _shake();
      case 0x4e when pool.settings!.sslMode != 'prefer': // N
        lost(pool.config.tlsError('server does not support TLS'));
      case 0x4e:
        _startup();
      default:
        lost(pool.config.error('bad answer to the SSLRequest'));
    }
  }

  void _shake() {
    _Secure secure = _tls!;
    Tls tls = secure.tls;
    while (true) {
      switch (secure.shake()) {
        case Tls.wait:
          // some records can wait for the socket
          return _Engine.instance.touch(this);
        case Tls.ask when !Ssl.checks(pool.settings!.sslMode):
          tls.accept(true);
          secure.judged();
        case Tls.ask:
          return _refused(tls.verifyError);
        case Tls.evaluate:
          tls.evaluated().then(_judged, onError: _notJudged);
          return;
        case Tls.closed:
          return lost(pool.config.tlsError('connection closed'));
        case Tls.failed:
          return lost(
            pool.config.tlsError(
              _Secure.why(tls.verifyError, tls.failure.message),
            ),
          );
        default:
          _startup();
          // no event says it
          if (secure.pending) _read();
          return;
      }
    }
  }

  /// The system checked the certificate.
  void _judged(int error) {
    if (state != shaking) return;
    if (error != 0) return _refused(error);
    _Secure secure = _tls!;
    secure.tls.judge(0);
    secure.judged();
    try {
      _shake();
    } on _Broken catch (e) {
      lost(e.error);
    }
  }

  void _notJudged(Object error) => lost(pool.config.tlsError(error));

  /// The certificate is bad.
  void _refused(int error) {
    lost(pool.config.tlsError(_Secure.why(error, 'bad certificate ($error)')));
  }

  // ---- requests ----

  /// Takes a request that has its [_Request.tail], or needs none.
  void add(_Request request) {
    bool solo = request is _Solo;
    if (!holds && !solo) return write(request, const <Object?>[]);
    if (solo) request.conn = this;
    _early.add(request);
    load++;
    _update();
    // a cancel in this turn still finds it in [_early]
    if (state == ready) _Engine.instance.touch(this);
  }

  void _update() {
    bool busy = _cancelling || _solo != null;
    holds = state != ready || busy || _early.isNotEmpty;
    alone = _old || busy || _early.isNotEmpty && _early.first is _Solo;
  }

  /// Writes the requests that wait, as far as they can go now.
  void proceed() {
    if (state != ready) return;
    int count = 0;
    while (count < _early.length && _solo == null && !_cancelling) {
      _Request request = _early[count];
      if (request is _Solo && _head != null) break;
      count++;
      load--;
      write(request, const <Object?>[]);
      _Engine.instance.dueAt(request.at + pool.timeout);
    }
    _early.removeRange(0, count);
    _update();
  }

  /// After a request left it with no message of the server.
  void _freed() {
    if (pool.retires && load == 0 && tx == 0) _rest();
    pool.settle();
    if (pool.tight) pool.release();
  }

  /// It is free, and the pool has a limit for its time.
  void _rest() {
    if (state != ready || _cancelling) return;
    if (_old) return close();
    if (pool.idle != 0) _Engine.instance.dueAt(_last + pool.idle);
  }

  // ---- streams and cancels ----

  void more(_Solo request) {
    if (request.phase != _Solo.suspended) return;
    request
      ..phase = _Solo.running
      ..at = Timeline.now;
    _execute(request.chunk);
    _Engine.instance.touch(this);
  }

  /// Execute of the unnamed portal for [rows] rows, and Flush.
  void _execute(int rows) {
    int at = _begins(0x45); // E
    _ensure(10);
    _out[_len++] = 0;
    _outData.setUint32(_len, rows);
    _len += 4;
    _ends(at);
    _ends(_begins(0x48)); // H
  }

  /// Ends the portal of a stream.
  void _sync(_Solo request) {
    request.phase = _Solo.syncing;
    _ends(_begins(0x53)); // S
    _Engine.instance.touch(this);
  }

  /// See [_Solo.cancel].
  void cancel(_Solo request, bool soft) {
    if (_early.remove(request)) {
      load--;
      proceed();
      request.fail(PgQueryCancelledException());
      return _freed();
    }
    request.cancelled = true;
    if (soft && tx != 0) request.quiet = true;
    if (request.phase == _Solo.suspended) {
      _sync(request);
    } else if (request.wantsCancel) {
      _sendCancel();
    }
  }

  void _sendCancel() {
    if (_cancelling) return; // [_cancelSent] looks again
    _cancelling = true;
    _cancelAt = Timeline.now;
    _update();
    _stop().then(_cancelSent);
  }

  /// Sends a CancelRequest for the query that runs.
  Future<void> _stop() {
    Uint8List? key = _key;
    if (key == null) return Future<void>.value();
    return CancelRequest.send(_address, pool.config.port, key);
  }

  void _cancelSent(void _) {
    _cancelling = false;
    if (state == closed) return;
    if (_solo?.wantsCancel ?? false) {
      return _Engine.instance.dueAt(_cancelAt + _cancelAgain);
    }
    proceed();
    _freed();
  }

  /// Writes [request] to the buffer. [values]: used when it has no tail. The
  /// app does not change this list later.
  void write(_Request request, List<Object?> values) {
    switch (request.kind) {
      case _Request.isQuery:
        _encode(request, values);
      case _Request.isBegin:
        _bytes(_begin);
      case _Request.isCommit:
        _bytes(_commit);
      default:
        _bytes(_rollback);
    }
    request.next = null;
    _Request? last = _newest;
    if (last == null) {
      _head = request;
    } else {
      last.next = request;
    }
    _newest = request;
    if (request is _Solo) _solo = request;
    load++;
    _Engine.instance.touch(this);
  }

  static final Uint8List _begin = _simple('BEGIN');
  static final Uint8List _commit = _simple('COMMIT');
  static final Uint8List _rollback = _simple('ROLLBACK');

  /// A Query message.
  static Uint8List _simple(String sql) => Uint8List.fromList(<int>[
    0x51, // Q
    0, 0, 0, sql.length + 5,
    ...sql.codeUnits,
    0,
  ]);

  /// Execute of the unnamed portal with no row limit, and Sync.
  static final Uint8List _run = Uint8List.fromList(const <int>[
    0x45, 0, 0, 0, 9, 0, 0, 0, 0, 0, // E
    0x53, 0, 0, 0, 4, // S
  ]);

  /// The key of the statement of [request]. After a CREATE, ALTER or DROP it
  /// is a new one, so the statement is prepared again. Postgres keeps the
  /// types of the parameters of a prepared statement: '007' for a column
  /// that was an int and is a text now would be stored as '7'. The old
  /// statements stay until they are used longest ago.
  int _keyOf(_Request request) {
    int key = request.sql.hash ^ (pool.schema.value * 0x9e3779b97f4a7c15);
    Uint8List? binary = request.binary;
    return binary == null ? key : key ^ ParsedSql.hashOf(binary);
  }

  void _encode(_Request request, List<Object?> values) {
    int start = _len;
    // the second try: the unnamed statement, with its own Parse
    bool named = !request.again;
    int key = named ? _keyOf(request) : 0;
    _Stmt? stmt = named ? _stmts[key] ?? _fromMoved(key, request) : null;
    _Stmt? evicted;
    bool cached = stmt != null && stmt.isFor(request);
    try {
      if (!cached) {
        if (named) evicted = stmt ?? _oldest();
        stmt = _Stmt(
          key,
          request.sql.sql,
          request.binary,
          named ? ascii.encode('s${++_names}\x00') : _unnamed,
        );
        for (Uint8List name in _closing) {
          _statement(0x43, name); // Close
        }
        if (evicted != null) _statement(0x43, evicted.name);
        _parse(stmt);
        _statement(0x44, stmt.name); // Describe
      }
      int bind = _begins(0x42); // B
      _ensure(1);
      _out[_len++] = 0; // the unnamed portal
      _bytes(stmt.name);
      Uint8List? tail = request.tail;
      if (tail != null) {
        _bytes(tail);
      } else {
        int at = _len;
        _tail(values, request.binary);
        // For the second try. The app can change a list or a map until then.
        if (_fixed) {
          request.values = values;
        } else {
          request.tail = _out.sublist(at, _len);
        }
      }
      _ends(bind);
      if (request is _Solo && request.chunk > 0) {
        _execute(request.chunk);
      } else {
        _bytes(_run);
      }
    } on Object {
      // a bad value: nothing of this request is sent
      _len = start;
      rethrow;
    }
    request.parsing = !cached;
    if (!named) return;
    request.stmt = stmt;
    stmt.used = ++_uses;
    if (cached) return;
    if (_closing.isNotEmpty) _closing = <Uint8List>[];
    if (evicted != null) _drop(evicted);
    _stmts[key] = stmt;
    _count++;
  }

  static final Uint8List _unnamed = Uint8List(1);

  /// The statement to close for a new one, or null while there is room.
  // ponytail: a scan, only for a new statement over the limit
  _Stmt? _oldest() {
    if (_count < _maxStmts) return null;
    _Stmt? oldest;
    for (_Stmt stmt in _stmts.values) {
      if (oldest == null || stmt.used < oldest.used) oldest = stmt;
    }
    MovedStatements? moved = _moved;
    if (moved == null) return oldest;
    int least = oldest?.used ?? _uses + 1;
    int found = -1;
    for (int at = 0; at < moved.end; at = moved.next(at)) {
      if (!moved.isLive(at) || moved.used(at) >= least) continue;
      // it has a newer time here
      if (_stmts.containsKey(moved.key(at))) continue;
      least = moved.used(at);
      found = at;
    }
    return found < 0 ? oldest : _movedAt(moved, found, _unnamed, null);
  }

  /// The statement of another isolate for [key]. The caller checks if it is for
  /// this request: a hash can be the same for two.
  _Stmt? _fromMoved(int key, _Request request) {
    MovedStatements? moved = _moved;
    if (moved == null) return null;
    int at = moved.find(key);
    if (at < 0) return null;
    Uint8List sql = request.sql.sql;
    Uint8List? binary = request.binary;
    return moved.isFor(at, sql, binary)
        ? _stmts[key] = _movedAt(moved, at, sql, binary)
        : _movedAt(moved, at, _unnamed, null);
  }

  /// [_unnamed] as [sql]: no request has it.
  static _Stmt _movedAt(
    MovedStatements moved,
    int at,
    Uint8List sql,
    Uint8List? binary,
  ) => _Stmt(moved.key(at), sql, binary, moved.name(at), moved.head(at), at);

  /// The next query prepares the statement again.
  void _forget(_Stmt stmt) {
    if (!identical(_stmts[stmt.key], stmt)) return;
    _drop(stmt);
    _closing.add(stmt.name);
  }

  /// The server does not have [stmt] any more, or soon.
  void _drop(_Stmt stmt) {
    _stmts.remove(stmt.key);
    if (stmt.at >= 0) _moved?.remove(stmt.at);
    _count--;
  }

  /// The start of a message: where its length goes.
  int _begins(int type) {
    _ensure(5);
    _out[_len] = type;
    _len += 5;
    return _len - 4;
  }

  void _ends(int at) => _outData.setUint32(at, _len - at);

  /// Close or Describe of a statement.
  void _statement(int type, Uint8List name) {
    int at = _begins(type);
    _ensure(1);
    _out[_len++] = 0x53; // S
    _bytes(name);
    _ends(at);
  }

  void _parse(_Stmt stmt) {
    int at = _begins(0x50); // P
    _bytes(stmt.name);
    _bytes(stmt.sql);
    // Only bytea has a type. The server picks the others from the SQL.
    Uint8List? binary = stmt.binary;
    int count = binary == null ? 0 : binary.length;
    _ensure(3 + 4 * count);
    _out[_len++] = 0;
    _outData.setUint16(_len, count);
    _len += 2;
    for (int i = 0; i < count; i++) {
      _outData.setUint32(_len, binary![i] == 1 ? 17 : 0);
      _len += 4;
    }
    _ends(at);
  }

  /// Sends the buffer. What the socket does not take goes when it is
  /// writable.
  void flush() {
    if (state == closed || state == dialing) return;
    _Secure? tls = _tls;
    if (tls != null) return _flushTls(tls);
    while (_sent < _len) {
      int count = c.sendPartAt(_fd, _out, _sent, _len - _sent);
      if (count < 0) {
        int error = c.errno();
        if (c.isWait(error)) break;
        return lost(_talkError(error));
      }
      _sent += count;
    }
    bool blocked = _sent < _len;
    if (!blocked) {
      _sent = 0;
      _reset();
    } else if (_sent * 2 > _len) {
      // the bytes that are gone do not stay in the buffer for ever
      _out.setRange(0, _len - _sent, _out, _sent);
      _len -= _sent;
      _sent = 0;
    }
    if (blocked != _blocked) _setBlocked(blocked);
  }

  void _flushTls(_Secure tls) {
    bool sent;
    try {
      sent = tls.send();
      if (sent && _len > 0) {
        tls.write(Uint8List.sublistView(_out, 0, _len));
        _reset();
        sent = tls.send();
      }
    } on _Broken catch (e) {
      return lost(e.error);
    }
    if (sent == _blocked) _setBlocked(!sent);
  }

  void _setBlocked(bool blocked) {
    _blocked = blocked;
    int events = blocked ? c.epollIn | c.epollOut : c.epollIn;
    _Engine.instance.poller.set(_fd, events, use: use);
  }

  static PgException _talkError(int error) =>
      PgException('error communicating with the server: ${c.errorText(error)}');

  // ---- receive ----

  /// The start of a message whose rest is not there yet. A big message has a
  /// buffer of its own ([_own]), and the reads go into it. The bytes of a
  /// small one go to the start of the shared buffer for the next read.
  Uint8List? _held;
  ByteData? _own;
  int _heldLen = 0;

  /// A message that is longer than this gets its own buffer.
  static const int _smallMax = 1 << 14;

  /// The first size of that buffer. The server says the length, so the rest
  /// of the memory comes only when the bytes are there.
  static const int _ownSize = 1 << 17;

  /// Reads of one connection in one tick, so the others get their turn.
  static const int _maxReads = 16;

  /// where the next message starts
  int _at = 0;

  void onEvents(int events) {
    if (state < greeting) {
      return switch (state) {
        dialing => _dialed(events),
        asking => _sslAnswer(),
        _ => _shake(),
      };
    }
    if (events & ~c.epollOut != 0) _read();
    if (events & c.epollOut != 0) flush();
  }

  void _read() {
    _Engine engine = _Engine.instance;
    Uint8List b = engine.buffer;
    ByteData d = engine.data;
    _Secure? tls = _tls;
    int filled = _heldLen;
    ByteData? own = _own;
    if (own != null) {
      b = _held!;
      d = own;
    } else if (filled > 0) {
      b.setRange(0, filled, _held!);
    }
    // no event says that TLS has more, so it goes on until it has none
    for (int i = 0; i < _maxReads || tls != null && tls.pending; i++) {
      int room = b.length - filled;
      int count = tls == null
          ? c.recvAt(_fd, b, filled, room)
          : tls.recv(filled == 0 ? b : Uint8List.sublistView(b, filled), room);
      if (count < 0) {
        if (count == _Secure.wait) break;
        int error = c.errno();
        if (c.isWait(error)) break;
        return lost(_talkError(error));
      }
      if (count == 0) return lost(PgException('connection closed'));
      filled += count;
      _at = 0;
      if (!_messages(b, d, filled)) return;
      int rest = filled - _at;
      if (rest > 0 && _at > 0) b.setRange(0, rest, b, _at);
      filled = rest;
      int need = rest < 5 ? 5 : 1 + d.getUint32(1);
      if (need > _smallMax) {
        // room for all of it, but at most two times what is there
        if (_own == null || filled == b.length) {
          int size = min(need, max(2 * filled, _ownSize));
          b = Uint8List(size)..setRange(0, filled, b);
          d = ByteData.sublistView(b);
          _held = b;
          _own = d;
        }
      } else if (_own != null) {
        // the big message is done
        engine.buffer.setRange(0, filled, b);
        b = engine.buffer;
        d = engine.data;
        _held = _own = null;
      }
      // a short read took all there was
      if (count < room && (tls == null || !tls.pending)) break;
    }
    _heldLen = filled;
    if (_own == null && filled > 0) {
      Uint8List? held = _held;
      if (held == null || held.length < filled) {
        held = _held = Uint8List(max(1024, 2 * filled));
      }
      held.setRange(0, filled, b);
    }
  }

  /// Reads the whole messages in `b[_at..end]`. False: the connection is
  /// closed.
  bool _messages(Uint8List b, ByteData d, int end) {
    while (true) {
      try {
        if (state == greeting) _greet(b, d, end);
        if (state == ready) _replies(b, d, end);
        break;
      } on _Broken catch (e) {
        lost(e.error);
        return false;
      } on Object catch (e, stack) {
        // one bad value fails its own request, and the next message goes on
        _Request? request = _head;
        PgException error = _unreadable(e);
        if (request == null) {
          lost(error);
          return false;
        }
        if (request.error == null) {
          request.error = error;
          request.stack = stack;
        }
      }
    }
    // [isFree] needs it now: a part of a message must stay with this isolate
    _heldLen = end - _at;
    if (pool.retires && load == 0 && tx == 0) _rest();
    if (pool.queue.isNotEmpty || pool.closed) pool.settle();
    if (pool.tight && load == 0 && tx == 0) pool.release();
    return state != closed;
  }

  static PgException _unreadable(Object why) =>
      PgException('dox_postgres_native: can not read the result: $why');

  /// The end of the message at [at], or -1 when it is not all there.
  static int _endOf(ByteData d, int at, int end) {
    if (end - at < 5) return -1;
    int length = d.getUint32(at + 1);
    if (length < 4 || length > 0x7fffffff) _Broken.badMessage();
    int next = at + 1 + length;
    return next > end ? -1 : next;
  }

  /// The messages of the login.
  void _greet(Uint8List b, ByteData d, int end) {
    while (state == greeting) {
      int at = _at;
      int next = _endOf(d, at, end);
      if (next < 0) return;
      _at = next;
      switch (b[at]) {
        case 0x52: // R
          Uint8List? answer;
          try {
            answer = _login.answer(Uint8List.sublistView(b, at + 5, next));
          } on PgException catch (e) {
            throw _Broken(e);
          }
          if (answer != null) {
            _bytes(answer);
            _Engine.instance.touch(this);
          }
        case 0x45: // E
          throw _Broken(_serverError(b, at + 5, next));
        case 0x4b: // K
          if (next - at < 13) _Broken.badMessage();
          Uint8List key = _key = b.sublist(at + 5, next);
          _Engine.instance.link.send(Say.key, <Object>[slot, key]);
        case 0x5a: // Z
          if (!_login.isDone) {
            throw _Broken(
              pool.config.error(
                'the server is ready before the end of the login',
              ),
            );
          }
          state = ready;
          _last = _Engine.instance.now;
          if (pool.maxAge != 0) _Engine.instance.dueAt(_born + pool.maxAge);
          proceed();
      }
    }
  }

  /// The answers of the requests.
  void _replies(Uint8List b, ByteData d, int end) {
    while (true) {
      int start = _at;
      int next = _endOf(d, start, end);
      if (next < 0) return;
      // before the work: after a bad value the loop goes on behind it
      _at = next;
      int type = b[start];
      int at = start + 5;
      _Request? request = _head;
      if (request == null) {
        // ParameterStatus, Notice, Notification: for no request
        if (type == 0x53 || type == 0x4e || type == 0x41) continue;
        // eg. the server shuts down
        if (type == 0x45) throw _Broken(_serverError(b, at, next));
        throw _Broken(
          PgException('dox_postgres_native: an answer for no request'),
        );
      }
      switch (type) {
        case 0x44: // D
          if (request is _Relay) {
            request.row(b, start, next);
          } else if (request.error == null) {
            _row(request, b, d, at, next);
          }
        case 0x43: // C
          if (_isDdl(b, at, next)) pool.schemaChanged();
          if (request is _Solo) _lastRows(request);
        case 0x49: // I, an empty query
          if (request is _Solo) _lastRows(request);
        case 0x73 when request is _Solo && request.chunk > 0: // s
          if (request.cancelled || request.error != null) {
            _sync(request);
          } else {
            request.suspend();
          }
        case 0x5a: // Z
          _head = request.next;
          if (_head == null) _newest = null;
          request.next = null;
          load--;
          _finish(request, at < next && b[at] == 0x49); // I
          if (holds && _head == null) proceed();
        case 0x54: // T
          _setColumns(request, _Columns.of(request.sql.sql, b, at, next));
        case 0x6e: // n, no columns
          _setColumns(request, _Columns.none);
        case 0x45: // E
          if (request is _Relay) request.refused(b, at, next);
          _onError(request, _serverError(b, at, next));
        default:
        // ParseComplete, BindComplete, CloseComplete and the like
      }
    }
  }

  /// The portal of a stream has no more rows.
  void _lastRows(_Solo request) {
    if (request.chunk > 0 && request.isRunning) _sync(request);
  }

  /// [idle]: the server is in no transaction.
  void _finish(_Request request, bool idle) {
    _Stmt? stmt = request.stmt;
    if (request.parsing && stmt != null && stmt.columns == null) {
      // the server did not say them, so nobody can use it again
      _forget(stmt);
    }
    _last = _Engine.instance.now;
    Object? error = request.error;
    bool again = request.again;
    if (request is _Solo) {
      _solo = null;
      // a query that ended before its cancel keeps its result
      if (request.cancelled && (error != null || request.chunk > 0)) {
        return request.fail(PgQueryCancelledException());
      }
      if (request.given) again = false;
      request.phase = _Solo.running;
    }
    if (error == null) return request.complete();
    if (again && request.stmt != null && idle) {
      request
        ..error = null
        ..stack = null
        ..stmt = null
        ..columns = null
        ..rows = null
        ..maps = null;
      return write(request, request.values ?? const <Object?>[]);
    }
    // a failed BEGIN: no transaction on this connection
    if (request.kind == _Request.isBegin && tx == request.tx) {
      _Engine.instance.forget(this);
    }
    request.fail(error, request.stack);
  }

  /// The server refused a request: its Parse failed, its statement is gone
  /// (26000), or the plan of it is out of date (0A000, eg. after ALTER
  /// TABLE). Then the next query prepares the statement again. A statement
  /// whose Bind or Execute failed (eg. a unique violation) is fine.
  ///
  /// A request with an old statement is sent once more. It does not run two
  /// times: the check comes before the query runs, and an error rolls back
  /// what the query did. Not in a transaction: the error ended it.
  void _onError(_Request request, PgServerException error) {
    _Stmt? stmt = request.stmt;
    if (stmt != null) {
      bool old = error.code == '26000' || error.code == '0A000';
      if (old || request.parsing && stmt.columns == null) _forget(stmt);
      if (old && !request.parsing) request.again = true;
    }
    request.error ??= error;
    // a stream sent no Sync: the server skips all until it comes
    if (request is _Solo && request.chunk > 0 && !request.isSyncing) {
      _sync(request);
    }
  }

  static PgServerException _serverError(Uint8List b, int at, int end) {
    Map<int, String> fields = <int, String>{};
    while (at < end && b[at] != 0) {
      int zero = b.indexOf(0, at + 1);
      if (zero < 0 || zero >= end) _Broken.badMessage();
      // a bad byte must not hide the real error behind a FormatException
      fields[b[at]] = const Utf8Decoder(allowMalformed: true)
          .convert(b, at + 1, zero);
      at = zero + 1;
    }
    return PgServerException.fromFields(fields);
  }

  /// The tag of a schema change. `DO` counts too: it is mostly used for
  /// migrations.
  // ponytail: DDL inside a function or from another process is not seen. A
  // changed result type is still caught by the second try, see [_onError].
  static bool _isDdl(Uint8List b, int at, int end) {
    if (end - at < 3) return false;
    int two = b[at] << 8 | b[at + 1];
    return two == 0x4352 || // CREATE
        two == 0x414c || // ALTER
        two == 0x4452 || // DROP
        two == 0x444f && b[at + 2] == 0; // DO
  }

  // ---- rows ----

  void _setColumns(_Request request, _Columns columns) {
    // rows came before their columns
    if (request.rows != null || request.maps != null) _Broken.badMessage();
    request.columns = columns;
    if (request.parsing) request.stmt?.columns = columns;
  }

  /// A DataRow: count u16, then per value i32 length (-1: null) and bytes.
  /// The values come straight from the receive buffer.
  static void _row(_Request request, Uint8List b, ByteData d, int at, int end) {
    _Columns? columns = request.columns ??= request.stmt?.columns;
    if (columns == null) _Broken.badMessage();
    List<int> oids = columns.oids;
    List<int> sizes = columns.sizes;
    int count = oids.length;
    if (end - at < 2 || d.getUint16(at) != count) _Broken.badMessage();
    at += 2;
    if (!request.fast) {
      List<String> names = columns.names;
      Map<String, dynamic> row = <String, dynamic>{};
      for (int i = 0; i < count; i++) {
        if (end - at < 4) _Broken.badMessage();
        int length = d.getInt32(at);
        at += 4;
        if (length < 0) {
          row[names[i]] = null;
          continue;
        }
        if (length > end - at) _Broken.badMessage();
        int size = sizes[i];
        if (size != length && size != 0) {
          _ValueCheck.check(oids[i], size, d, at, length);
        }
        row[names[i]] = _Values._decode(oids[i], b, d, at, length);
        at += length;
      }
      (request.maps ??= <Map<String, dynamic>>[]).add(row);
      return;
    }
    List<Object?> values = List<Object?>.filled(count, null);
    for (int i = 0; i < count; i++) {
      if (end - at < 4) _Broken.badMessage();
      int length = d.getInt32(at);
      at += 4;
      if (length < 0) continue; // null
      if (length > end - at) _Broken.badMessage();
      int size = sizes[i];
      if (size != length && size != 0) {
        _ValueCheck.check(oids[i], size, d, at, length);
      }
      values[i] = _Values._decode(oids[i], b, d, at, length);
      at += length;
    }
    List<int> hidden = columns.hidden;
    if (hidden.isNotEmpty) {
      for (int i in hidden) {
        values[i] = null;
      }
    }
    (request.rows ??= <PgNativeRow>[]).add(PgNativeRow._(columns, values));
  }

  // ---- the end ----

  /// Does what is due. Gives the next time.
  int expire() {
    _Engine engine = _Engine.instance;
    int now = engine.now;
    int next = _early.isEmpty ? _Engine._never : _expireEarly(now);
    if (state != ready) {
      if (state == closed) return _Engine._never;
      if (now >= _until) {
        _stale = true;
        lost(pool.config.error('connection timed out'));
        return _Engine._never;
      }
      if (now >= _dialUntil) _redial('connection timed out');
      return min(next, min(_until, _dialUntil));
    }
    if (pool.maxAge != 0 && !_old) {
      int at = _born + pool.maxAge;
      if (now >= at) {
        // the host can have another address after such a time
        _old = _stale = true;
        _update();
      } else {
        next = min(next, at);
      }
    }
    _Request? first = _head;
    if (first != null) {
      int at = first.at + pool.timeout;
      if (now >= at) {
        // the keeper stops the query, see [Say.lost]
        lost(pool.timedOut());
        return _Engine._never;
      }
      if (!_cancelling && (_solo?.wantsCancel ?? false)) {
        if (now >= _cancelAt + _cancelAgain) {
          _sendCancel();
        } else {
          next = min(next, _cancelAt + _cancelAgain);
        }
      }
      return min(next, at);
    }
    if (load != 0 || _cancelling) return next;
    if (tx != 0) {
      int at = _last + pool.timeout;
      if (now < at) return min(next, at);
      // The app did not end its transaction in time.
      engine.forget(this);
      _Request request = _Request(
        _Request.isRollback,
        null,
        ParsedSql.none,
        false,
      );
      write(request, const <Object?>[]);
      engine._count(request, pool);
      return next;
    }
    int rested = pool.idle == 0 ? _Engine._never : _last + pool.idle;
    if (!_old && now < rested) return min(next, rested);
    close();
    return _Engine._never;
  }

  /// Fails the requests that wait here over their time. Gives the next time.
  int _expireEarly(int now) {
    int next = _Engine._never;
    List<_Request> late = <_Request>[];
    List<_Request> others = <_Request>[];
    for (_Request request in _early) {
      int at = request.at + pool.timeout;
      (now < at ? others : late).add(request);
      if (now < at) next = min(next, at);
    }
    if (late.isEmpty) return next;
    // Nobody waits for the login any more, or a transaction would stay open: its
    // end is not sent.
    if (state != ready && others.isEmpty ||
        late.any((_Request request) => request.isEnd)) {
      _stale = true;
      lost(pool.timedOut());
      return _Engine._never;
    }
    _early = others;
    load -= late.length;
    for (_Request request in late) {
      if (request.kind == _Request.isBegin) _Engine.instance.forget(this);
      // a late cancel must not stop another one
      if (request is _Solo) request.conn = null;
      request.fail(pool.timedOut());
    }
    proceed();
    _update();
    _freed();
    return next;
  }

  /// The connection broke: its requests fail. One that has an error of the
  /// server already (eg. an admin ended the connection) fails with that one.
  void lost(Object error) {
    if (state == closed) return;
    _Request? request = _head;
    List<_Request> early = _early;
    close();
    while (request != null) {
      _Request? next = request.next;
      request.fail(request.error ?? error);
      request = next;
    }
    for (_Request request in early) {
      request.fail(error);
    }
    pool.settle();
  }

  void close() {
    bool young = state < ready;
    bool running = _head != null;
    state = closed;
    _leaveSocket();
    pool.conns.remove(this);
    _Engine.instance.forget(this);
    _head = _newest = null;
    _early = <_Request>[];
    _solo = null;
    _held = _own = null;
    _moved = null;
    load = 0;
    if (slot != 0) {
      _Engine.instance.link.lost(
        this,
        stale: _stale,
        young: young,
        running: running,
      );
    }
  }

  /// Nothing here uses the socket and the [Tls] object after this. Only then the
  /// keeper gets them back: it closes them, or lends them to the next one.
  void _leaveSocket() {
    if (_fd < 0) return;
    _Engine.instance.poller.ignore(_fd);
    _Engine.instance.conns.remove(_fd);
    _fd = -1;
    _tls?.tls.close();
    _tls = null;
  }
}

/// Checks a value before [_Values] reads it, which goes by its type and not by
/// its length.
abstract final class _ValueCheck {
  static const int _numeric = 1700;

  static const Map<int, int> _sizes = <int, int>{
    16: 1, // bool
    20: 8, // int8
    21: 2, // int2
    23: 4, // int4
    26: 4, // oid
    700: 4, // float4
    701: 8, // float8
    1082: 4, // date
    1083: 8, // time
    1114: 8, // timestamp
    1184: 8, // timestamptz
    _numeric: -1,
  };

  static const Set<int> _arrays = <int>{
    199, 1000, 1001, 1003, 1005, 1007, 1009, 1014, 1015, 1016, //
    1021, 1022, 1115, 1182, 1183, 1185, 1187, 1231, 2951, 3807,
  };

  /// The bytes of a value of type [oid]. 0: any count is fine. -1: the bytes
  /// say it, see [check].
  static int sizeOf(int oid) => _arrays.contains(oid) ? -1 : _sizes[oid] ?? 0;

  /// Throws when `d[at..at + length]` is no good value of [oid]. [size]: its
  /// [sizeOf], when that is not [length] and not 0.
  static void check(int oid, int size, ByteData d, int at, int length) {
    if (size > 0) _bad();
    if (oid == _numeric) {
      if (length < 8 || 8 + 2 * d.getUint16(at) > length) _bad();
    } else {
      _array(d, at, length);
    }
  }

  static void _array(ByteData d, int at, int length) {
    if (length < 12) _bad();
    int end = at + length;
    int dims = d.getInt32(at);
    int oid = d.getUint32(at + 8);
    if (dims < 0 || dims > 6 || 12 + 8 * dims > length) _bad();
    if (dims == 0) return;
    int items = 1;
    for (int i = 0; i < dims; i++) {
      int size = d.getInt32(at + 12 + 8 * i);
      if (size < 0) _bad();
      items *= size;
      // each item has 4 bytes for its length
      if (size > length || items * 4 > length) _bad();
    }
    int size = sizeOf(oid);
    if (size < 0 && oid != _numeric) _bad(); // no arrays in arrays
    int p = at + 12 + 8 * dims;
    for (int i = 0; i < items; i++) {
      if (end - p < 4) _bad();
      int count = d.getInt32(p);
      p += 4;
      if (count < 0) continue;
      if (count > end - p) _bad();
      if (size != 0 && size != count) check(oid, size, d, p, count);
      p += count;
    }
  }

  static Never _bad() => throw const FormatException('a value of a bad length');
}
