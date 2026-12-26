part of '../pool.dart';

/// One request, from the call of the app to its answer.
base class _Request {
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

  /// The formats and values of its Bind message: for a request that waits, and
  /// for the second try when it has no [values].
  Uint8List? tail;

  /// For the second try: its values, when nobody can change them.
  List<Object?>? values;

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

  /// of a transaction
  bool get isEnd => kind == isCommit || kind == isRollback;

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
      PgNativeResult? result = _result();
      if (result == null) return fail(_noResult());
      done?.complete(result);
    }
    _Engine.instance.less();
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
final class _Solo extends _Request {
  _Solo(
    Completer<Object?>? done,
    ParsedSql sql,
    bool fast,
    this._pool,
    this._token,
    this._stream,
    this.chunk,
  ) : super(_Request.isQuery, done, sql, fast);

  /// the server works on it
  static const int running = 0;

  /// a stream: the server sent a chunk and waits for the next Execute
  static const int suspended = 1;

  /// a stream: the Sync is on the way
  static const int syncing = 2;

  _Pool _pool;
  final PgCancelToken? _token;

  /// null: a query
  final _RowStream<PgNativeResult>? _stream;

  /// rows per chunk of a stream, else 0
  final int chunk;
  int phase = running;

  /// where it runs or waits. Null while it waits in the queue of the pool.
  _Conn? conn;
  bool cancelled = false;

  /// Cancelled with no CancelRequest: the listener of a stream in a transaction
  /// left. The stream ends at its next chunk, so a late cancel can not stop the
  /// next query of the transaction.
  bool quiet = false;

  /// The listener has rows already: it is never sent again.
  bool given = false;

  bool get isRunning => phase == running;
  bool get isSyncing => phase == syncing;

  bool get wantsCancel => cancelled && !quiet && isRunning;

  /// It counts from now on. Its end calls [_leave].
  void enter() => _token?._requests.add(this);

  void _leave() => _token?._requests.remove(this);

  /// [soft]: the listener of the stream left, see [quiet].
  void cancel({bool soft = false}) {
    _Conn? conn = this.conn;
    if (conn != null) {
      conn.cancel(this, soft);
    } else if (_pool.queue.remove(this)) {
      fail(PgQueryCancelledException());
      _pool.settle();
      // it can be the last one: the next free slot is for others
      if (_pool.tight) _pool.release();
    }
  }

  /// The listener is ready for the next chunk.
  void more() => conn?.more(this);

  /// The server stopped after a chunk.
  void suspend() {
    PgNativeResult? result = _result();
    if (result == null) _driver.badMessage();
    rows = null;
    maps = null;
    given = true;
    phase = suspended;
    // the listener has the chunk: the timeout counts again from now
    at = _Engine.instance.now;
    _stream!.chunk(result);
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
    _Engine.instance.less();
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
    _Pool pool = _pool._pool;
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
      _Engine.instance.query(pool, request, _values, _tx);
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
