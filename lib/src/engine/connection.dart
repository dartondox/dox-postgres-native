part of '../pool.dart';

/// One request, from the call of the app to its answer.
final class _Request {
  _Request(this.kind, this.done, this.sql, this.fast);

  static const int isQuery = 0;
  static const int isBegin = 1;
  static const int isCommit = 2;
  static const int isRollback = 3;

  final int kind;

  /// null: nobody waits for it
  final Completer<Object?>? done;
  final ParsedSql sql;

  /// the rows are [PgNativeRow]s, not plain maps
  final bool fast;

  /// when it came
  int at = 0;

  /// the next request on the same connection
  _Request? next;

  /// The formats and values of its Bind message: for a request that waits,
  /// and for the second try. Null when it was not encoded yet.
  Uint8List? tail;

  /// Per parameter 1 for `bytea`, else 0. Null when all are 0, as in most
  /// queries.
  Uint8List? binary;

  /// a begin: the id of its transaction
  int tx = 0;

  /// its statement, null for the unnamed one
  _Stmt? stmt;

  /// it sent the Parse of its statement
  bool parsing = false;

  /// the server refused its old statement: send it once more
  bool again = false;

  /// from its own RowDescription, or of its statement
  _Columns? columns;
  List<PgNativeRow>? rows;
  List<Map<String, dynamic>>? maps;
  Object? error;
  StackTrace? stack;

  static Uint8List? binaryOf(List<Object?> values) {
    Uint8List? binary;
    for (int i = 0; i < values.length; i++) {
      if (values[i] is Uint8List) {
        (binary ??= Uint8List(values.length))[i] = 1;
      }
    }
    return binary;
  }

  /// Fails it before it was counted.
  void refuse(Object error) => done?.completeError(error);

  void fail(Object error, [StackTrace? stack]) {
    done?.completeError(error, stack);
    _Engine.instance.less();
  }

  void complete() {
    if (kind == isBegin) {
      done?.complete(tx);
    } else if (kind != isQuery) {
      done?.complete(null);
    } else {
      _Columns? columns = this.columns ?? stmt?.columns;
      if (columns == null) {
        return fail(PgException('dox_postgres_native: no columns'));
      }
      done?.complete(
        fast
            ? PgNativeRows._(columns.names, rows ?? <PgNativeRow>[])
            : PgNativeResult(columns.names, maps ?? <Map<String, dynamic>>[]),
      );
    }
    _Engine.instance.less();
  }
}

/// A prepared statement of one connection.
final class _Stmt {
  _Stmt(this.key, this.sql, this.binary, this.name);

  final int key;
  final ParsedSql sql;

  /// see [_Request.binary]
  final Uint8List? binary;

  /// with the zero byte at its end
  final Uint8List name;

  /// from its Describe
  _Columns? columns;

  /// the tick of its last use
  int used = 0;

  bool isFor(_Request request) =>
      (identical(sql, request.sql) || _same(sql.sql, request.sql.sql)) &&
      _same(binary, request.binary);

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
final class _Conn extends _ParamWriter {
  _Conn(this.pool) : _login = Login(pool.config);

  static const int dialing = 0;
  static const int greeting = 1;
  static const int ready = 2;
  static const int closed = 3;

  /// connect and login, in microseconds
  static const int _connectTime = 15000000;

  /// Most statements of one connection. For a new one over that, the one
  /// used longest ago is closed.
  static const int _maxStmts = 512;

  final _Pool pool;
  final Login _login;
  int state = dialing;

  /// connect and login must be done by then, set in [open]
  int _until = _Engine._never;

  int _fd = -1;

  /// see [Poller.newUse]
  int use = 0;
  List<InternetAddress> _addresses = const <InternetAddress>[];
  int _address = 0;

  /// the id of the transaction that owns this connection, or 0
  int tx = 0;

  /// the time of the last answer in a transaction
  int _last = 0;

  /// in the list of connections to flush
  bool dirty = false;

  /// how many bytes of the out buffer the socket has
  int _sent = 0;

  /// the socket is full: the poller tells when it is not
  bool _blocked = false;

  /// the requests that wait for their answers, the first one next
  _Request? _head;
  _Request? _newest;

  /// the requests that wait for the login
  List<_Request> _early = <_Request>[];

  /// requests with no answer
  int load = 0;

  final Map<int, _Stmt> _stmts = <int, _Stmt>{};

  /// Statements that are not in [_stmts] after an error, but the server may
  /// still have them. The next query closes them.
  List<_Stmt> _closing = <_Stmt>[];
  int _uses = 0;
  int _names = 0;

  // ---- connect ----

  Future<void> open() async {
    // the pool can be closed already
    if (state != dialing) return;
    LoginConfig config = pool.config;
    _until = Timeline.now + _connectTime;
    _Engine.instance.dueAt(_until);
    try {
      InternetAddress? address = InternetAddress.tryParse(config.host);
      _addresses = address != null
          ? <InternetAddress>[address]
          : await (pool.addresses ??= InternetAddress.lookup(config.host));
    } on Object catch (e) {
      pool.addresses = null;
      return lost(config.error(e));
    }
    if (state == dialing) _dial('no address');
  }

  /// Starts a connect to the next address. [why]: what the last one said.
  void _dial(String why) {
    _Engine engine = _Engine.instance;
    while (_address < _addresses.length) {
      InternetAddress address = _addresses[_address++];
      int fd = c.dialSocket(address.rawAddress);
      if (fd < 0) {
        why = c.errorText(c.callError());
        continue;
      }
      if (!c.connect(fd, address.rawAddress, pool.config.port)) {
        why = 'can not connect to ${address.address}';
        c.closeSocket(fd);
        continue;
      }
      _fd = fd;
      use = engine.poller.newUse();
      engine.conns[fd] = this;
      engine.poller.set(fd, c.epollOut, add: true, use: use);
      return engine.watch();
    }
    // the name can have another address by now
    pool.addresses = null;
    lost(pool.config.error(why));
  }

  void _dialed(int events) {
    int error = c.socketError(_fd);
    int up = error != 0 ? -1 : c.dialState(_fd, events);
    if (up == 0) return;
    if (up < 0) {
      _closeSocket();
      return _dial(error != 0 ? c.errorText(error) : 'the connect failed');
    }
    state = greeting;
    _Engine.instance.poller.set(_fd, c.epollIn, use: use);
    _bytes(_login.startup());
    _Engine.instance.touch(this);
  }

  // ---- requests ----

  /// Takes a request that has its [_Request.tail], or needs none.
  void add(_Request request) {
    if (state == ready) return write(request, const <Object?>[]);
    _early.add(request);
    load++;
  }

  /// Writes [request] to the buffer. [values]: used when it has no tail.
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
    int key = request.sql.hash ^ (pool.schema * 0x9e3779b97f4a7c15);
    Uint8List? binary = request.binary;
    return binary == null ? key : key ^ ParsedSql.hashOf(binary);
  }

  void _encode(_Request request, List<Object?> values) {
    int start = _len;
    // the second try: the unnamed statement, with its own Parse
    bool named = !request.again;
    int key = named ? _keyOf(request) : 0;
    _Stmt? stmt = named ? _stmts[key] : null;
    _Stmt? evicted;
    bool cached = stmt != null && stmt.isFor(request);
    try {
      if (!cached) {
        if (named) evicted = stmt ?? _oldest();
        stmt = _Stmt(
          key,
          request.sql,
          request.binary,
          named ? ascii.encode('s${++_names}\x00') : _unnamed,
        );
        for (_Stmt old in _closing) {
          _statement(0x43, old.name); // Close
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
        // For the second try. The app can change its values until then.
        request.tail = _out.sublist(at, _len);
      }
      _ends(bind);
      _bytes(_run);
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
    if (_closing.isNotEmpty) _closing = <_Stmt>[];
    if (evicted != null) _stmts.remove(evicted.key);
    _stmts[key] = stmt;
  }

  static final Uint8List _unnamed = Uint8List(1);

  /// The statement to close for a new one, or null while there is room.
  // ponytail: a scan, only for a new statement over the limit
  _Stmt? _oldest() {
    if (_stmts.length < _maxStmts) return null;
    _Stmt? oldest;
    for (_Stmt stmt in _stmts.values) {
      if (oldest == null || stmt.used < oldest.used) oldest = stmt;
    }
    return oldest;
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
    _bytes(stmt.sql.sql);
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
    while (_sent < _len) {
      int count = c.sendPart(_fd, Uint8List.sublistView(_out, _sent, _len));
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
    if (blocked == _blocked) return;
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
    if (state == dialing) return _dialed(events);
    if (events & ~c.epollOut != 0) _read();
    if (events & c.epollOut != 0) flush();
  }

  void _read() {
    _Engine engine = _Engine.instance;
    Uint8List b = engine.buffer;
    ByteData d = engine.data;
    int filled = _heldLen;
    ByteData? own = _own;
    if (own != null) {
      b = _held!;
      d = own;
    } else if (filled > 0) {
      b.setRange(0, filled, _held!);
    }
    for (int i = 0; i < _maxReads; i++) {
      int room = b.length - filled;
      int count = c.recv(
        _fd,
        filled == 0 ? b : Uint8List.sublistView(b, filled),
        room,
      );
      if (count < 0) {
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
      if (count < room) break;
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
        PgException error = PgException(
          'dox_postgres_native: can not read the result: $e',
        );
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
    if (pool.queue.isNotEmpty || pool.closed) pool.settle();
    return state != closed;
  }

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
        case 0x5a: // Z
          state = ready;
          _last = _Engine.instance.now;
          List<_Request> early = _early;
          _early = <_Request>[];
          load -= early.length;
          for (_Request request in early) {
            write(request, const <Object?>[]);
          }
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
          if (request.error == null) _row(request, b, d, at, next);
        case 0x43: // C
          if (_isDdl(b, at, next)) pool.schema++;
        case 0x5a: // Z
          _head = request.next;
          if (_head == null) _newest = null;
          request.next = null;
          load--;
          _finish(request, at < next && b[at] == 0x49); // I
        case 0x54: // T
          _describe(request, b, d, at, next);
        case 0x6e: // n, no columns
          _setColumns(request, _noColumns);
        case 0x45: // E
          _onError(request, _serverError(b, at, next));
        default:
        // ParseComplete, BindComplete, CloseComplete and the like
      }
    }
  }

  /// [idle]: the server is in no transaction.
  void _finish(_Request request, bool idle) {
    if (tx != 0) _last = _Engine.instance.now;
    Object? error = request.error;
    if (error == null) return request.complete();
    if (request.again && request.stmt != null && idle) {
      request
        ..error = null
        ..stack = null
        ..stmt = null
        ..columns = null
        ..rows = null
        ..maps = null;
      return write(request, const <Object?>[]);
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
      if ((old || request.parsing && stmt.columns == null) &&
          identical(_stmts[stmt.key], stmt)) {
        _stmts.remove(stmt.key);
        _closing.add(stmt);
      }
      if (old && !request.parsing) request.again = true;
    }
    request.error ??= error;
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

  /// The columns of the last result of each sql. The same query gives the
  /// same columns on each connection, so all rows of it share the names and
  /// the column index. It goes away with its sql.
  static final Expando<_Columns> _known = Expando<_Columns>();

  static final _Columns _noColumns = _Columns(
    Uint8List(2),
    const <String>[],
    const <int>[],
  );

  void _setColumns(_Request request, _Columns columns) {
    // rows came before their columns
    if (request.rows != null || request.maps != null) _Broken.badMessage();
    request.columns = columns;
    if (request.parsing) request.stmt?.columns = columns;
  }

  /// A RowDescription: count u16, then per column its name, a zero byte,
  /// table u32, column u16, type u32, size u16, modifier u32, format u16.
  void _describe(_Request request, Uint8List b, ByteData d, int at, int end) {
    _Columns? known = _known[request.sql.sql];
    // the bytes are checked: the columns change after eg. ALTER TABLE
    if (known != null &&
        _Stmt._same(known.head, Uint8List.sublistView(b, at, end))) {
      return _setColumns(request, known);
    }
    if (end - at < 2) _Broken.badMessage();
    int count = d.getUint16(at);
    List<String> names = <String>[];
    List<int> oids = <int>[];
    int p = at + 2;
    for (int i = 0; i < count; i++) {
      int zero = p < end ? b.indexOf(0, p) : -1;
      if (zero < 0 || end - zero < 19) _Broken.badMessage();
      names.add(const Utf8Decoder(allowMalformed: true).convert(b, p, zero));
      oids.add(d.getUint32(zero + 7));
      p = zero + 19;
    }
    known = _known[request.sql.sql] = _Columns(
      b.sublist(at, end),
      List<String>.unmodifiable(names), // shared by results
      List<int>.of(oids, growable: false),
    );
    _setColumns(request, known);
  }

  /// A DataRow: count u16, then per value i32 length (-1: null) and bytes.
  /// The values come straight from the receive buffer.
  void _row(_Request request, Uint8List b, ByteData d, int at, int end) {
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
    if (state != ready) {
      if (now < _until) return _until;
      pool.addresses = null;
      lost(pool.config.error('connection timed out'));
      return _Engine._never;
    }
    _Request? first = _head;
    if (first == null && tx == 0) return _Engine._never;
    int at = (first == null ? _last : first.at) + pool.timeout;
    if (now < at) return at;
    if (first != null) {
      lost(pool.timedOut());
      return _Engine._never;
    }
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
    return _Engine._never;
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
    state = closed;
    _closeSocket();
    pool.conns.remove(this);
    _Engine.instance.forget(this);
    _head = _newest = null;
    _early = <_Request>[];
    _held = _own = null;
    load = 0;
  }

  void _closeSocket() {
    if (_fd < 0) return;
    _Engine.instance.poller.remove(_fd);
    _Engine.instance.conns.remove(_fd);
    c.closeSocket(_fd);
    _fd = -1;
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
