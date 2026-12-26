part of '../pool.dart';

/// One request, from the call of the app to its answer.
base class _Request extends PoolRequest {
  _Request(super.kind, this.done, this.sql, this.fast);

  /// null: nobody waits for it
  final Completer<Object?>? done;
  final ParsedSql sql;

  /// the rows are [PgNativeRow]s, not plain maps
  final bool fast;

  /// For the second try: its values, when nobody can change them.
  List<Object?>? values;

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

  /// For [binary]: per parameter 1 for `bytea`, else 0. Null when all are 0, as
  /// in most queries.
  static Uint8List? binaryOf(List<Object?> values) {
    Uint8List? binary;
    for (int i = 0; i < values.length; i++) {
      if (values[i] is Uint8List) {
        (binary ??= Uint8List(values.length))[i] = 1;
      }
    }
    return binary;
  }

  @override
  Uint8List get statement => sql.sql;

  @override
  bool get changesSchema => kind == PoolRequest.isQuery
      ? !_isPlain(sql.sql)
      : kind == PoolRequest.isCommit;

  /// Starts with SELECT, INSERT, UPDATE, DELETE, VALUES or WITH, or something
  /// else that changes no table (eg. SET). False for one that it does not know,
  /// eg. behind a comment: then the statements are only prepared once more.
  static bool _isPlain(Uint8List sql) {
    int at = 0;
    while (at < sql.length && sql[at] <= 0x20) {
      at++;
    }
    if (at + 1 >= sql.length) return false;
    return switch (sql[at] | 0x20) {
      0x73 || 0x69 || 0x75 || 0x76 || 0x77 => true, // s, i, u, v, w
      0x64 => sql[at + 1] | 0x20 == 0x65, // de: no DROP, no DO
      _ => false,
    };
  }

  static final _ParamWriter _scratch = _ParamWriter();

  /// Its [tail] has the formats and values of its Bind message.
  @override
  void encode(List<Object?> values) {
    _scratch.reset();
    _scratch._tail(values, binary);
    tail = _scratch.out.sublist(0, _scratch.len);
  }

  @override
  void refuse(Object error) => done?.completeError(error);

  @override
  void fail(Object error, [StackTrace? stack]) {
    done?.completeError(error, stack);
    _engine.less();
  }

  @override
  void complete() {
    if (kind == PoolRequest.isBegin) {
      done?.complete(tx);
    } else if (kind != PoolRequest.isQuery) {
      done?.complete(null);
    } else {
      PgNativeResult? result = _result();
      if (result == null) return fail(_noResult());
      done?.complete(result);
    }
    _engine.less();
  }

  /// See [_Relay]: the RowDescription, the rows, the ErrorResponse, and the text
  /// of another error.
  @override
  void answered(List<Object?> answer) {
    if (answer case [
      Uint8List? head,
      Uint8List rows,
      Uint8List? failure,
      String? error,
    ]) {
      return _read(head, rows, failure, error);
    }
    fail(_driver.unreadable('a bad answer of another isolate'));
  }

  void _read(
    Uint8List? head,
    Uint8List rows,
    Uint8List? failure,
    String? error,
  ) {
    if (error != null) return fail(PgException(error));
    if (failure != null) {
      return fail(_Conn._serverError(failure, 0, failure.length));
    }
    Object? bad = _decode(head, rows);
    bad == null ? complete() : fail(bad);
  }

  /// Reads the messages with the columns and the rows. Gives an error, or null.
  Object? _decode(Uint8List? head, Uint8List rows) {
    try {
      if (head != null) columns = _Columns.of(sql.sql, head, 0, head.length);
      ByteData data = ByteData.sublistView(rows);
      int at = 0;
      while (at < rows.length) {
        int next = _Conn._endOf(data, at, rows.length);
        if (next < 0) _driver.badMessage();
        _Conn._row(this, rows, data, at + 5, next);
        at = next;
      }
      return null;
    } on Broken catch (e) {
      return e.error;
    } on Object catch (e) {
      return _driver.unreadable(e);
    }
  }

  /// Its rows. Null when the server sent no columns.
  PgNativeResult? _result() {
    _Columns? columns = this.columns ?? stmt?.columns;
    if (columns == null) return null;
    return fast
        ? PgNativeRows._(columns.names, rows ?? <PgNativeRow>[])
        : PgNativeResult(columns.names, maps ?? <Map<String, dynamic>>[]);
  }

  static PgException _noResult() =>
      PgException('dox_postgres_native: no columns');
}

/// A query that has its connection for itself, so a CancelRequest can stop only
/// this one: a query with a cancel token, or a stream.
///
/// A stream reads from a portal: Execute has a row limit and Flush comes after
/// it, not Sync. The next Execute goes only when the listener is ready, so the
/// server never runs far ahead. After the last row or an error, a Sync ends it.
base class _Solo extends _Request with StopRequest {
  _Solo(
    Completer<Object?>? done,
    ParsedSql sql,
    bool fast,
    this.pool,
    this._token,
    this._stream,
    this.chunk,
  ) : super(PoolRequest.isQuery, done, sql, fast);

  _Solo._relayed(int kind, ParsedSql sql, this.chunk)
    : _token = null,
      _stream = null,
      super(kind, null, sql, false);

  /// the server works on it
  static const int running = 0;

  /// a stream: the server sent a chunk and waits for the next Execute
  static const int suspended = 1;

  /// a stream: the Sync is on the way
  static const int syncing = 2;

  @override
  late Pool pool;

  @override
  bool get alone => true;

  @override
  List<Object?> get extra => <Object?>[chunk];

  final PgCancelToken? _token;

  /// null: a query
  final _RowStream<PgNativeResult>? _stream;

  /// rows per chunk of a stream, else 0
  final int chunk;
  int phase = running;

  /// The listener has rows already: it is never sent again.
  bool given = false;

  bool get isRunning => phase == running;
  bool get isSyncing => phase == syncing;

  @override
  bool get wantsCancel => super.wantsCancel && isRunning;

  /// Its end calls [_leave].
  @override
  void enter() => _token?._requests.add(this);

  void _leave() => _token?._requests.remove(this);

  /// The server stopped after a chunk.
  void suspend() {
    PgNativeResult? result = _result();
    if (result == null) _driver.badMessage();
    rows = null;
    maps = null;
    given = true;
    phase = suspended;
    // the listener has the chunk: the timeout counts again from now
    at = _engine.now;
    _stream!.chunk(result);
  }

  /// See [_Relay.suspend].
  @override
  void part(List<Object?> part) {
    if (cancelled) return;
    if (part case [Uint8List? head, Uint8List rows]) {
      Object? bad = _decode(head, rows);
      if (bad == null) return suspend();
      // the other isolate ends the request
      _stream!.fail(bad);
      cancel();
    }
  }

  @override
  void answered(List<Object?> answer) {
    // the other isolate stopped it, as in [_Conn._finish]
    if (cancelled && (answer[2] != null || answer[3] != null || chunk > 0)) {
      return fail(PgQueryCancelledException());
    }
    super.answered(answer);
  }

  @override
  void refuse(Object error) {
    _RowStream<PgNativeResult>? stream = _stream;
    stream == null ? super.refuse(error) : stream.fail(error);
  }

  @override
  void fail(Object error, [StackTrace? stack]) {
    _leave();
    _stream?.fail(error, stack);
    super.fail(error, stack);
  }

  @override
  void complete() {
    _RowStream<PgNativeResult>? stream = _stream;
    if (stream == null) {
      _leave();
      return super.complete();
    }
    PgNativeResult? result = _result();
    if (result == null) return fail(_Request._noResult());
    _leave();
    stream.end(result);
    _engine.less();
  }
}

/// One stream of [PgNativePool.stream] or [PgNativePoolRows.streamRows]. It
/// asks for the next chunk only when the listener is ready for it, so at most
/// about two chunks are in memory: one with the listener, one on the way.
final class _RowStream<R extends PgNativeResult> {
  _RowStream(
    this._pool,
    this._tx,
    this._sql,
    this._values,
    this._chunk,
    this._token,
    this._fast,
  ) {
    controller = StreamController<R>(
      onListen: _start,
      onResume: _resume,
      onCancel: _stop,
    );
  }

  final PgNativePool _pool;
  final int _tx;
  final ParsedSql _sql;
  final List<Object?> _values;
  final int _chunk;
  final PgCancelToken? _token;

  /// The rows are [PgNativeRow]s, not plain maps. Then [R] is [PgNativeRows].
  final bool _fast;
  late final StreamController<R> controller;

  /// null before the start
  _Solo? _request;

  /// the stream is closed (its request can still run)
  bool _done = false;

  /// a chunk came while the listener was paused: ask on resume
  bool _wantMore = false;

  void _start() {
    if (_pool._closed || (_token?._cancelled ?? false)) {
      return fail(_pool._refusal());
    }
    if (_sql.hasZero) return fail(PgNativePool._zeroByte());
    Pool pool = _pool._pool;
    _Solo request = _request = _Solo(
      null,
      _sql,
      _fast,
      pool,
      _token,
      this,
      _chunk,
    );
    try {
      request.binary = _Request.binaryOf(_values);
      _engine.query(pool, request, _values, _tx);
    } on Object catch (error, stack) {
      fail(error, stack);
    }
  }

  void _resume() {
    if (!_wantMore || _done) return;
    _wantMore = false;
    _request!.more();
  }

  /// The listener left: the connection gets free.
  void _stop() {
    if (_done) return;
    _done = true;
    _request?.cancel(soft: true);
  }

  /// Some rows, more come.
  void chunk(R result) {
    if (_done) return;
    controller.add(result);
    if (controller.isPaused) {
      _wantMore = true;
    } else {
      _request!.more();
    }
  }

  /// The last rows.
  void end(R result) {
    if (_done) return;
    _done = true;
    if (result.rows.isNotEmpty) controller.add(result);
    controller.close();
  }

  void fail(Object error, [StackTrace? stack]) {
    if (_done) return;
    _done = true;
    controller.addError(error, stack);
    controller.close();
  }
}
