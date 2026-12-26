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

/// One Postgres connection.
///
/// Queries use the extended query protocol, pipelined: many can wait for
/// their answers. Each one ends with its own Sync, so an error fails only
/// that query. A statement is prepared once (Parse and Describe), later uses
/// send only Bind and Execute. All result columns are binary.
///
/// A [_Solo] request is never pipelined with another one: it waits until the
/// ones before it are done, and the ones after it wait for its end.
final class _Conn extends PoolConnection with _Params {
  _Conn(super.pool, super.slot, super.born, super.last);

  /// Most statements of one connection. For a new one over that, the one
  /// used longest ago is closed.
  static const int _maxStmts = 512;

  late final LoginConfig _config = (pool.settings! as PgSettings).config;
  late final Login _login = Login(_config);

  /// the ones that this isolate used
  final Map<int, _Stmt> _stmts = <int, _Stmt>{};

  /// how many the server has, also the ones that are only in [moved]
  int _count = 0;

  /// The names of statements that are not in [_stmts] after an error, but the
  /// server may still have them. The next query closes them.
  List<Uint8List> _closing = <Uint8List>[];
  int _uses = 0;
  int _names = 0;

  // ---- moves ----

  @override
  void restore(List<Object?> state) {
    _names = state[0]! as int;
    _uses = state[1]! as int;
    _count = state[2]! as int;
    Uint8List closing = state[3]! as Uint8List;
    for (int at = 0; at < closing.length;) {
      int end = closing.indexOf(0, at) + 1;
      _closing.add(closing.sublist(at, end));
      at = end;
    }
  }

  @override
  List<Object?> save(BytesBuilder fresh) {
    for (_Stmt stmt in _stmts.values) {
      if (stmt.at >= 0) {
        moved!.use(stmt.at, stmt.used);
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

  // ---- login ----

  @override
  void connected() {
    if (!hasTls) return secured();
    state = PoolConnection.asking;
    bytes(_sslRequest);
    engine.touch(this);
  }

  @override
  void secured() {
    state = PoolConnection.greeting;
    bytes(_login.startup());
    engine.touch(this);
  }

  static final Uint8List _sslRequest = Uint8List.fromList(const <int>[
    0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f, //
  ]);

  /// The one byte that answers the [_sslRequest].
  @override
  void asked() {
    Uint8List b = Uint8List(2);
    int count = c.recv(fd, b, b.length);
    if (count < 0) {
      int error = c.errno();
      if (c.isWait(error)) return;
      return lost(_driver.talkError(error));
    }
    if (count == 0) return lost(PgException('connection closed'));
    if (count > 1) {
      // someone in the middle
      return lost(
        _config.error('the server sent data before the TLS handshake'),
      );
    }
    switch (b[0]) {
      case 0x53: // S
        startTls();
      case 0x4e when (pool.settings! as PgSettings).sslMode != 'prefer': // N
        lost(_config.tlsError('server does not support TLS'));
      case 0x4e:
        secured();
      default:
        lost(_config.error('bad answer to the SSLRequest'));
    }
  }

  // ---- streams and cancels ----

  void more(_Solo request) {
    if (request.phase != _Solo.suspended) return;
    request
      ..phase = _Solo.running
      ..at = Timeline.now;
    _execute(request.chunk);
    engine.touch(this);
  }

  /// Execute of the unnamed portal for [rows] rows, and Flush.
  void _execute(int rows) {
    int at = _begins(0x45); // E
    ensure(10);
    out[len++] = 0;
    outData.setUint32(len, rows);
    len += 4;
    _ends(at);
    _ends(_begins(0x48)); // H
  }

  /// Ends the portal of a stream.
  void _sync(_Solo request) {
    request.phase = _Solo.syncing;
    _ends(_begins(0x53)); // S
    engine.touch(this);
  }

  @override
  void stopping(StopRequest request) {
    _Solo solo = request as _Solo;
    if (solo.phase == _Solo.suspended) {
      _sync(solo);
    } else if (solo.wantsCancel) {
      sendCancel();
    }
  }

  /// Sends a CancelRequest for the query that runs.
  @override
  Future<void> stop() {
    Uint8List? key = this.key;
    if (key == null) return Future<void>.value();
    return CancelRequest.send(address, _config.port, key);
  }

  // ---- requests ----

  /// The app does not change the list [values] later.
  @override
  void put(covariant _Request request, List<Object?> values) {
    switch (request.kind) {
      case PoolRequest.isQuery:
        _encode(request, values);
      case PoolRequest.isBegin:
        bytes(_begin);
      case PoolRequest.isCommit:
        bytes(_commit);
      default:
        bytes(_rollback);
    }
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
    int start = len;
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
      ensure(1);
      out[len++] = 0; // the unnamed portal
      bytes(stmt.name);
      Uint8List? tail = request.tail;
      if (tail != null) {
        bytes(tail);
      } else {
        int at = len;
        _tail(values, request.binary);
        // For the second try. The app can change a list or a map until then.
        if (_fixed) {
          request.values = values;
        } else {
          request.tail = out.sublist(at, len);
        }
      }
      _ends(bind);
      if (request is _Solo && request.chunk > 0) {
        _execute(request.chunk);
      } else {
        bytes(_run);
      }
    } on Object {
      // a bad value: nothing of this request is sent
      len = start;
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
    MovedStatements? moved = this.moved;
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
    MovedStatements? moved = this.moved;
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
    if (stmt.at >= 0) moved?.remove(stmt.at);
    _count--;
  }

  /// The start of a message: where its length goes.
  int _begins(int type) {
    ensure(5);
    out[len] = type;
    len += 5;
    return len - 4;
  }

  void _ends(int at) => outData.setUint32(at, len - at);

  /// Close or Describe of a statement.
  void _statement(int type, Uint8List name) {
    int at = _begins(type);
    ensure(1);
    out[len++] = 0x53; // S
    bytes(name);
    _ends(at);
  }

  void _parse(_Stmt stmt) {
    int at = _begins(0x50); // P
    bytes(stmt.name);
    bytes(stmt.sql);
    // Only bytea has a type. The server picks the others from the SQL.
    Uint8List? binary = stmt.binary;
    int count = binary == null ? 0 : binary.length;
    ensure(3 + 4 * count);
    out[len++] = 0;
    outData.setUint16(len, count);
    len += 2;
    for (int i = 0; i < count; i++) {
      outData.setUint32(len, binary![i] == 1 ? 17 : 0);
      len += 4;
    }
    _ends(at);
  }

  // ---- receive ----

  @override
  int needOf(ByteData d, int rest) => rest < 5 ? 5 : 1 + d.getUint32(1);

  /// The end of the message at [at], or -1 when it is not all there.
  static int _endOf(ByteData d, int at, int end) {
    if (end - at < 5) return -1;
    int length = d.getUint32(at + 1);
    if (length < 4 || length > 0x7fffffff) _driver.badMessage();
    int next = at + 1 + length;
    return next > end ? -1 : next;
  }

  /// The messages of the login.
  @override
  void greet(Uint8List b, ByteData d, int end) {
    while (state == PoolConnection.greeting) {
      int at = this.at;
      int next = _endOf(d, at, end);
      if (next < 0) return;
      this.at = next;
      switch (b[at]) {
        case 0x52: // R
          Uint8List? answer;
          try {
            answer = _login.answer(Uint8List.sublistView(b, at + 5, next));
          } on PgException catch (e) {
            throw Broken(e);
          }
          if (answer != null) {
            bytes(answer);
            engine.touch(this);
          }
        case 0x45: // E
          throw Broken(_serverError(b, at + 5, next));
        case 0x4b: // K
          if (next - at < 13) _driver.badMessage();
          tellKey(b.sublist(at + 5, next));
        case 0x5a: // Z
          if (!_login.isDone) {
            throw Broken(
              _config.error('the server is ready before the end of the login'),
            );
          }
          opened();
      }
    }
  }

  /// The answers of the requests.
  @override
  void replies(Uint8List b, ByteData d, int end) {
    // Read again only after an answer: this runs for each row.
    _Request? request = head as _Request?;
    while (true) {
      int start = this.at;
      int next = _endOf(d, start, end);
      if (next < 0) return;
      // before the work: after a bad value the loop goes on behind it
      this.at = next;
      int type = b[start];
      int at = start + 5;
      if (request == null) {
        // ParameterStatus, Notice, Notification: for no request
        if (type == 0x53 || type == 0x4e || type == 0x41) continue;
        // eg. the server shuts down
        if (type == 0x45) throw Broken(_serverError(b, at, next));
        throw Broken(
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
          pop(request);
          _finish(request, at < next && b[at] == 0x49); // I
          if (holds && head == null) proceed();
          request = head as _Request?;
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
    Object? error = request.error;
    bool again = request.again;
    if (request is _Solo) {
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
    if (request.kind == PoolRequest.isBegin && tx == request.tx) {
      engine.forget(this);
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
      if (zero < 0 || zero >= end) _driver.badMessage();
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
    if (request.rows != null || request.maps != null) _driver.badMessage();
    request.columns = columns;
    if (request.parsing) request.stmt?.columns = columns;
  }

  /// A DataRow: count u16, then per value i32 length (-1: null) and bytes.
  /// The values come straight from the receive buffer.
  static void _row(_Request request, Uint8List b, ByteData d, int at, int end) {
    _Columns? columns = request.columns ??= request.stmt?.columns;
    if (columns == null) _driver.badMessage();
    List<int> oids = columns.oids;
    List<int> sizes = columns.sizes;
    int count = oids.length;
    if (end - at < 2 || d.getUint16(at) != count) _driver.badMessage();
    at += 2;
    if (!request.fast) {
      List<String> names = columns.names;
      Map<String, dynamic> row = <String, dynamic>{};
      for (int i = 0; i < count; i++) {
        if (end - at < 4) _driver.badMessage();
        int length = d.getInt32(at);
        at += 4;
        if (length < 0) {
          row[names[i]] = null;
          continue;
        }
        if (length > end - at) _driver.badMessage();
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
      if (end - at < 4) _driver.badMessage();
      int length = d.getInt32(at);
      at += 4;
      if (length < 0) continue; // null
      if (length > end - at) _driver.badMessage();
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
