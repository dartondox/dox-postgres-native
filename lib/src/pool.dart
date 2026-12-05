import 'dart:async';
import 'dart:collection';
import 'dart:convert';
import 'dart:ffi';
import 'dart:isolate';
import 'dart:typed_data';

import 'package:dox_postgres_native/src/bindings.dart';
import 'package:dox_postgres_native/src/exceptions.dart';
import 'package:dox_postgres_native/src/sql.dart';

/// The rows of one query. Values are Dart types: `int`, `double`, `bool`,
/// `String` (also for `numeric`, `uuid` and `time`), `DateTime` in UTC,
/// `Duration` for `interval`, a decoded JSON value, `Uint8List` for
/// `bytea`, and a `List` for an array.
class PgNativeResult {
  PgNativeResult(this.columns, this.rows);

  /// column names, in the order of the select
  final List<String> columns;

  /// one map per row, column name to value
  final List<Map<String, dynamic>> rows;
}

/// The result of [PgNativePoolRows.queryRows] and
/// [PgNativePoolRows.streamRows]. It is a [PgNativeResult], but each of
/// its [rows] is a [PgNativeRow], not a plain map.
final class PgNativeRows extends PgNativeResult {
  PgNativeRows._(super.columns, List<PgNativeRow> super.rows);

  @override
  List<PgNativeRow> get rows => super.rows as List<PgNativeRow>;
}

/// Stops a running query or stream. Give it as `cancelToken` to
/// [PgNativePool.query] or [PgNativePool.stream], then call [cancel].
///
/// - Before the query starts: it does not run.
/// - While it runs: the driver sends a Postgres CancelRequest for it. Its
///   future (or stream) fails with [PgQueryCancelledException].
/// - After it ended: nothing happens, you keep its result.
///
/// A query with a token gets a connection for itself, so the cancel can
/// not stop another query. Inside a transaction, a cancelled query is an
/// error, so Postgres aborts the transaction: roll it back. One token can
/// stop many queries. Use it in the isolate that made it.
class PgCancelToken {
  bool _cancelled = false;

  /// the requests of this token that wait for their answer
  final Set<int> _ids = <int>{};

  /// true after [cancel]
  bool get isCancelled => _cancelled;

  /// Cancels the queries of this token. Calling it again does nothing.
  void cancel() {
    if (_cancelled) return;
    _cancelled = true;
    for (int id in _ids) {
      _Link.instance.cancel(id);
    }
    _ids.clear();
  }
}

/// A pool of Postgres connections, owned by Rust. The Postgres work of
/// each isolate runs on its own thread, with no extra runtime thread.
///
/// ```
/// PgNativePool pool = PgNativePool.open(
///   host: 'localhost', user: 'postgres', password: 'postgres',
///   database: 'postgres',
/// );
/// PgNativeResult r = await pool.query(
///   'SELECT * FROM users WHERE id = @id',
///   parameters: <String, dynamic>{'id': 1},
/// );
/// ```
///
/// Connections open when they are needed. Isolates that open the same
/// settings share one pool in Rust, so `maxConnections` is for the whole
/// process. Or give [handle] to another isolate and use
/// [PgNativePool.fromHandle] there.
class PgNativePool {
  PgNativePool.fromHandle(this.handle);

  /// the pool id in Rust. Works in every isolate of this process.
  final int handle;

  /// true after [close]. The Rust pool can stay open for other users of
  /// the same settings, so this object must refuse new work by itself.
  bool _closed = false;

  Future<T> _send<T>(
    int transaction,
    int kind,
    Uint8List sql,
    List<Object?> values, [
    PgCancelToken? token,
  ]) {
    if (_closed) {
      return Future<T>.error(StateError('PgNativePool is closed'));
    }
    if (token != null && token.isCancelled) {
      return Future<T>.error(PgQueryCancelledException());
    }
    return _Link.instance.send<T>(
      handle,
      transaction,
      kind,
      sql,
      values,
      token,
    );
  }

  static bool? _available;
  static String? _loadError;

  /// true when the native library is loaded and works.
  static bool get isAvailable => _available ??= _load();

  /// why [isAvailable] is false, or null.
  static String? get loadError {
    isAvailable;
    return _loadError;
  }

  static bool _load() {
    try {
      int version = dpgVersion();
      if (version != abiVersion) {
        _loadError = 'native library ABI $version, expected $abiVersion';
        return false;
      }
      int rc = dpgInit(NativeApi.initializeApiDLData);
      if (rc != 0) {
        _loadError = 'dpg_init failed ($rc)';
        return false;
      }
      return true;
    } catch (error) {
      // the build hook found no library for this platform
      _loadError =
          'the native library is not in the build ($error). If `skip: true` '
          'is set for dox_postgres_native under `hooks: user_defines:` in the '
          "app's root pubspec.yaml, remove it.";
      return false;
    }
  }

  /// Makes a pool of up to [maxConnections] connections. The same
  /// settings in another isolate give the same pool.
  ///
  /// A [host] that starts with `/` is a Unix socket folder, like libpq.
  /// Eg. `/cloudsql/project:region:instance` on Google Cloud Run.
  ///
  /// [threads] is not used any more: each isolate runs its Postgres work
  /// on its own thread. It stays so code that sets it still works.
  ///
  /// [sslMode] is like libpq: `disable` (no TLS), `prefer` (TLS when the
  /// server has it), `require` (TLS, no certificate check), `verify-ca`
  /// (TLS, the certificate chain is checked, not the host name) or
  /// `verify-full` (TLS, the certificate and the host name are checked).
  ///
  /// [sslRootCert] is the path of a PEM file with the CA certificates to
  /// trust, like libpq `sslrootcert`. Eg. the CA bundle of AWS RDS, or the
  /// CA of a self-signed dev setup. With it, `verify-ca` and `verify-full`
  /// trust only the certificates in that file. Without it, they use the
  /// Mozilla roots and the roots of the system. `prefer` and `require` do
  /// not use it. A file that is missing or has no valid certificate throws
  /// [PgException].
  ///
  /// [requestTimeout] is the longest wait for one request: a free
  /// connection, the connect and the query. Over it the request fails with
  /// a timeout [PgException], and its connection is closed. A transaction
  /// with no request for this long is rolled back. A stream that waits
  /// this long for its listener (paused) fails the same way.
  ///
  /// [maxConnectionAge]: a connection older than this is closed when it is
  /// next free, never while a query or transaction uses it. A new one opens
  /// when it is needed. Null (the default): no limit. Useful behind a load
  /// balancer, or to pick up new DNS after a failover.
  ///
  /// [idleTimeout]: a free connection that is not used for this long is
  /// closed. A new one opens when it is needed. Null (the default): free
  /// connections stay open.
  ///
  /// Pools are shared only when all these settings are the same.
  factory PgNativePool.open({
    String host = 'localhost',
    int port = 5432,
    required String user,
    String password = '',
    required String database,
    int maxConnections = 10,
    String timeZone = 'UTC',
    String? applicationName,
    int threads = 1,
    String sslMode = 'disable',
    String? sslRootCert,
    Duration requestTimeout = const Duration(seconds: 300),
    Duration? maxConnectionAge,
    Duration? idleTimeout,
  }) {
    for (MapEntry<String, Duration?> e in <String, Duration?>{
      'requestTimeout': requestTimeout,
      'maxConnectionAge': maxConnectionAge,
      'idleTimeout': idleTimeout,
    }.entries) {
      if (e.value != null && e.value!.inMilliseconds < 1) {
        throw ArgumentError.value(e.value, e.key, 'Must be at least 1 ms');
      }
    }
    // Rust knows disable, prefer and require. verify-ca and verify-full
    // are require with the certificate check on.
    String? mode = const <String, String>{
      'disable': 'disable',
      'prefer': 'prefer',
      'require': 'require',
      'verify-ca': 'require',
      'verify-full': 'require',
    }[sslMode];
    if (mode == null) {
      throw ArgumentError.value(
        sslMode,
        'sslMode',
        'Must be disable, prefer, require, verify-ca or verify-full',
      );
    }
    if (!isAvailable) {
      throw UnsupportedError(
        'dox_postgres_native is not available: $_loadError',
      );
    }
    String config = <String>[
      'host=${_quote(host)}',
      'port=$port',
      'user=${_quote(user)}',
      'password=${_quote(password)}',
      'dbname=${_quote(database)}',
      // the session time zone, UTC by default
      'options=${_quote('-c TimeZone=$timeZone')}',
      // connect timeout in seconds
      'connect_timeout=15',
      'sslmode=$mode',
      if (applicationName != null)
        'application_name=${_quote(applicationName)}',
    ].join(' ');
    Uint8List bytes = utf8.encode(config);
    Uint8List rootCert = utf8.encode(sslRootCert ?? '');
    Uint8List error = Uint8List(1024);
    int handle = dpgConnect(
      bytes.address,
      bytes.length,
      maxConnections,
      const <String, int>{'verify-full': 1, 'verify-ca': 2}[sslMode] ?? 0,
      requestTimeout.inMilliseconds,
      maxConnectionAge?.inMilliseconds ?? 0,
      idleTimeout?.inMilliseconds ?? 0,
      rootCert.address,
      rootCert.length,
      error.address,
      error.length,
    );
    if (handle == -2) {
      int end = error.indexOf(0);
      throw PgException(
        utf8.decode(
          error.sublist(0, end < 0 ? null : end),
          allowMalformed: true,
        ),
      );
    }
    if (handle <= 0) {
      throw ArgumentError('dox_postgres_native: bad connection config');
    }
    return PgNativePool.fromHandle(handle);
  }

  /// Makes a pool from a url like
  /// `postgres://user:password@host:5432/database?sslmode=require`.
  /// Reads `sslmode`, `sslrootcert` and `application_name` from the query.
  /// A missing port is 5432.
  factory PgNativePool.fromUrl(
    String url, {
    int maxConnections = 10,
    String timeZone = 'UTC',
    int threads = 1,
    Duration requestTimeout = const Duration(seconds: 300),
    Duration? maxConnectionAge,
    Duration? idleTimeout,
  }) {
    Uri uri = Uri.parse(url);
    if (uri.scheme != 'postgres' && uri.scheme != 'postgresql') {
      throw ArgumentError.value(url, 'url', 'Must start with postgres://');
    }
    int colon = uri.userInfo.indexOf(':');
    String user = colon < 0 ? uri.userInfo : uri.userInfo.substring(0, colon);
    Map<String, String> q = uri.queryParameters;
    return PgNativePool.open(
      host: uri.host.isEmpty ? 'localhost' : uri.host,
      port: uri.hasPort ? uri.port : 5432,
      user: Uri.decodeComponent(user),
      password: colon < 0
          ? ''
          : Uri.decodeComponent(uri.userInfo.substring(colon + 1)),
      database: Uri.decodeComponent(
        uri.path.startsWith('/') ? uri.path.substring(1) : uri.path,
      ),
      maxConnections: maxConnections,
      timeZone: timeZone,
      applicationName: q['application_name'],
      threads: threads,
      sslMode: q['sslmode'] ?? 'disable',
      sslRootCert: q['sslrootcert'],
      requestTimeout: requestTimeout,
      maxConnectionAge: maxConnectionAge,
      idleTimeout: idleTimeout,
    );
  }

  static String _quote(String v) =>
      "'${v.replaceAll(r'\', r'\\').replaceAll("'", r"\'")}'";

  /// Runs [sql] and returns its rows.
  ///
  /// [parameters] is a map for `@name` parameters, or a list for
  /// `$1, $2...`. A value can be null, `bool`, `int`, `double`, `String`,
  /// `DateTime`, `Duration` (an interval), `Uint8List` (bytea), a `Map`
  /// (json) or a `List` (an array, eg. for `int4[]`; its items can be the
  /// same types, a `Map` item is json). Other types throw [ArgumentError].
  /// All but `Uint8List` go as text without a type, so the server picks
  /// the type from the SQL. Add a cast (`@id::int8`) when it can not.
  ///
  /// Throws [PgServerException] for errors from the server (eg. code
  /// `23505` for a unique violation), [PgException] for others.
  ///
  /// [cancelToken] can stop the query (see [PgCancelToken]). Then it
  /// throws [PgQueryCancelledException].
  Future<PgNativeResult> query(
    String sql, {
    Object? parameters,
    int transaction = 0,
    PgCancelToken? cancelToken,
  }) => _query<PgNativeResult>(sql, parameters, transaction, cancelToken);

  /// [R] is [PgNativeRows]: each row is a [PgNativeRow], see
  /// [_Link._onBatch].
  Future<R> _query<R extends PgNativeResult>(
    String sql,
    Object? parameters,
    int transaction,
    PgCancelToken? cancelToken,
  ) {
    ParsedSql parsed = parameters is List
        ? ParsedSql.direct(sql)
        : ParsedSql.named(sql);
    List<Object?> values = parsed.bind(parameters);
    return _send<R>(transaction, 0, parsed.sql, values, cancelToken);
  }

  /// Runs [sql] and gives its rows in chunks of up to [chunkSize] rows.
  /// Each chunk has the same columns and row maps as [query]. Use it for a
  /// big result: only about two chunks are in memory at a time.
  ///
  /// The query runs on a server-side portal. The next chunk is read from
  /// the server only when the listener is ready for it, so a slow (or
  /// paused) listener makes the server wait.
  ///
  /// The query starts when you listen. Cancel the subscription to stop it:
  /// its connection is free again. [cancelToken] stops it too: then the
  /// stream fails with [PgQueryCancelledException]. Errors (eg.
  /// [PgServerException]) come as a stream error, then the stream ends.
  ///
  /// It holds one connection until it ends. In a [transaction], other
  /// queries of the same transaction wait until the stream ends, and the
  /// stream works only in the isolate that started the transaction.
  Stream<PgNativeResult> stream(
    String sql, {
    Object? parameters,
    int transaction = 0,
    int chunkSize = 1000,
    PgCancelToken? cancelToken,
  }) => _stream<PgNativeResult>(
    sql,
    parameters,
    transaction,
    chunkSize,
    cancelToken,
    false,
  );

  Stream<R> _stream<R extends PgNativeResult>(
    String sql,
    Object? parameters,
    int transaction,
    int chunkSize,
    PgCancelToken? cancelToken,
    bool fast,
  ) {
    if (chunkSize < 1 || chunkSize > 0x7fffffff) {
      throw ArgumentError.value(chunkSize, 'chunkSize', 'Must be at least 1');
    }
    ParsedSql parsed = parameters is List
        ? ParsedSql.direct(sql)
        : ParsedSql.named(sql);
    List<Object?> values = parsed.bind(parameters);
    return _RowStream<R>(
      this,
      transaction,
      parsed.sql,
      values,
      chunkSize,
      cancelToken,
      fast,
    ).controller.stream;
  }

  /// Starts a transaction on one connection. Use its id as `transaction`
  /// of [query], then [commit] or [rollback] it.
  Future<int> begin() => _send<int>(0, 1, _noSql, const <Object?>[]);

  static final Uint8List _noSql = Uint8List(0);

  /// Commits the transaction and gives its connection back to the pool.
  Future<void> commit(int transaction) => _end(transaction, 2);

  /// Rolls the transaction back and gives its connection back to the pool.
  Future<void> rollback(int transaction) => _end(transaction, 3);

  Future<void> _end(int transaction, int kind) =>
      _send<void>(transaction, kind, _noSql, const <Object?>[]);

  /// Gives back this open of the pool. Isolates that open the same
  /// settings share one pool, and the last [close] closes it for all of
  /// them. Running queries finish. Call it once per [PgNativePool.open];
  /// a pool from [PgNativePool.fromHandle] is closed by the isolate that
  /// opened it.
  void close() {
    if (_closed) return;
    _closed = true;
    dpgClose(handle);
  }
}

/// The faster rows of a [PgNativePool]: `queryRows` and `streamRows`.
///
/// They are in an extension, so a class that implements [PgNativePool]
/// needs no new member. They do not call [PgNativePool.query] or
/// [PgNativePool.stream], so they do not see an override of these in a
/// subclass. They work only on a pool that this package made.
extension PgNativePoolRows on PgNativePool {
  /// Like [PgNativePool.query], but each row is a [PgNativeRow]: faster
  /// to make and smaller than a plain map. Code that reads each row once
  /// (like an ORM that makes a model of it) uses this. See [PgNativeRow]
  /// for what such a row can not do.
  Future<PgNativeRows> queryRows(
    String sql, {
    Object? parameters,
    int transaction = 0,
    PgCancelToken? cancelToken,
  }) => _query<PgNativeRows>(sql, parameters, transaction, cancelToken);

  /// Like [PgNativePool.stream], but each row is a [PgNativeRow], as in
  /// [queryRows].
  Stream<PgNativeRows> streamRows(
    String sql, {
    Object? parameters,
    int transaction = 0,
    int chunkSize = 1000,
    PgCancelToken? cancelToken,
  }) => _stream<PgNativeRows>(
    sql,
    parameters,
    transaction,
    chunkSize,
    cancelToken,
    true,
  );
}

/// One stream of [PgNativePool.stream] or [PgNativePoolRows.streamRows].
/// It asks Rust for the next chunk only when the listener is ready for
/// it, so at most about two chunks are in memory: one with the listener,
/// one on the way.
class _RowStream<R extends PgNativeResult> {
  _RowStream(
    this._pool,
    this._tx,
    this._sql,
    this._values,
    this._chunk,
    this._token,
    this.fast,
  ) {
    controller = StreamController<R>(
      onListen: _start,
      onResume: _resume,
      onCancel: _stop,
    );
  }

  final PgNativePool _pool;
  final int _tx;
  final Uint8List _sql;
  final List<Object?> _values;
  final int _chunk;
  final PgCancelToken? _token;

  /// the rows are [PgNativeRow]s, not plain maps. Then [R] is
  /// [PgNativeRows].
  final bool fast;
  late final StreamController<R> controller;

  /// the request id in the link, -1 before the start
  int _id = -1;

  /// the stream is closed (Rust may still send its last record)
  bool _done = false;

  /// a chunk came while the listener was paused: ask on resume
  bool _wantMore = false;

  void _start() {
    if (_pool._closed) return fail(StateError('PgNativePool is closed'));
    if (_token?.isCancelled ?? false) return fail(PgQueryCancelledException());
    try {
      _id = _Link.instance.open(this, _pool.handle, _tx, _sql, _values, _chunk);
    } catch (error, stack) {
      fail(error, stack);
      return;
    }
    _token?._ids.add(_id);
  }

  void _resume() {
    if (!_wantMore || _done) return;
    _wantMore = false;
    _Link.instance.more(_id);
  }

  /// The listener is gone: stop the query. Rust frees the connection. In
  /// a transaction it sends no CancelRequest (soft): the stream ends at
  /// its next chunk, so a late cancel can not stop the next query.
  void _stop() {
    if (_done || _id < 0) return;
    _done = true;
    _Link.instance.cancel(_id, soft: true);
  }

  /// A chunk from Rust, more come.
  void chunk(R r) {
    if (_done) return;
    controller.add(r);
    if (controller.isPaused) {
      _wantMore = true;
    } else {
      _Link.instance.more(_id);
    }
  }

  /// The last chunk from Rust.
  void end(R r) {
    if (_done) return;
    _done = true;
    if (r.rows.isNotEmpty) controller.add(r);
    controller.close();
  }

  void fail(Object error, [StackTrace? stack]) {
    if (_done) return;
    _done = true;
    controller.addError(error, stack);
    controller.close();
  }
}

/// The link of this isolate to Rust: one link in Rust (its sockets), and
/// one buffer for the requests that go out in the next microtask.
class _Link {
  _Link._() {
    _port = RawReceivePort(_onMessage, 'dox_postgres_native');
    _port.keepIsolateAlive = false;
    _link = dpgOpen(_port.sendPort.nativePort);
    if (_link == 0) {
      throw StateError('dox_postgres_native: can not open the native link');
    }
  }

  static final _Link instance = _Link._();

  late final RawReceivePort _port;

  /// the link in Rust
  late final int _link;

  /// the results, written by Rust
  Uint8List _in = Uint8List(1 << 16);

  /// The waiting requests: a `Completer`, or a [_RowStream]. The id of a
  /// request is its slot here. Rust answers each id once (a stream: its
  /// chunks, then one last record), so a slot is free again after that.
  final List<Object?> _pending = <Object?>[];

  /// the sql of each waiting request, to find the columns it had before
  final List<Uint8List> _sqls = <Uint8List>[];

  /// the cancel token of each waiting request, or null
  final List<PgCancelToken?> _tokens = <PgCancelToken?>[];
  final List<int> _free = <int>[];
  int _waiting = 0;

  /// where the record of a request with a cancel token starts in [_out],
  /// until the next flush. A cancel before the flush marks it there.
  final Map<int, int> _unsent = <int, int>{};

  Uint8List _out = Uint8List(1 << 14);
  late ByteData _outData = ByteData.sublistView(_out);
  int _len = 0;
  bool _flushQueued = false;

  Future<T> send<T>(
    int pool,
    int tx,
    int kind,
    Uint8List sql,
    List<Object?> values,
    PgCancelToken? token,
  ) {
    Completer<T> done = Completer<T>();
    int id = _add(done, pool, tx, kind, sql, values, token != null, 0);
    if (token != null) {
      token._ids.add(id);
      _tokens[id] = token;
    }
    return done.future;
  }

  /// Starts stream [s]. Gives back its request id.
  int open(
    _RowStream<PgNativeResult> s,
    int pool,
    int tx,
    Uint8List sql,
    List<Object?> values,
    int chunk,
  ) {
    int id = _add(s, pool, tx, 4, sql, values, true, chunk);
    _tokens[id] = s._token;
    return id;
  }

  int _add(
    Object slot,
    int pool,
    int tx,
    int kind,
    Uint8List sql,
    List<Object?> values,
    bool solo,
    int chunk,
  ) {
    int id = _free.isEmpty ? _pending.length : _free.last;
    int start = _len;
    // encode first: a bad value throws before anything is queued
    _write(id, pool, tx, kind, solo ? 1 : 0, sql, values, chunk);
    if (solo) _unsent[id] = start;
    if (id == _pending.length) {
      _pending.add(slot);
      _sqls.add(sql);
      _tokens.add(null);
    } else {
      _free.removeLast();
      _pending[id] = slot;
      _sqls[id] = sql;
    }
    if (_waiting++ == 0) _port.keepIsolateAlive = true;
    _queueFlush();
    return id;
  }

  void _queueFlush() {
    if (!_flushQueued) {
      _flushQueued = true;
      scheduleMicrotask(_flush);
    }
  }

  /// Cancels request [id]. Not sent yet: it is marked, and Rust does not
  /// run it. Else a cancel record goes to Rust. [soft]: see
  /// [_RowStream._stop].
  void cancel(int id, {bool soft = false}) {
    int? start = _unsent.remove(id);
    if (start != null) {
      _out[start + 25] |= 2;
      return;
    }
    _write(
      id,
      0,
      0,
      5,
      soft ? 4 : 0,
      PgNativePool._noSql,
      const <Object?>[],
      0,
    );
    _queueFlush();
  }

  /// Asks Rust for the next chunk of stream [id].
  void more(int id) {
    _write(id, 0, 0, 6, 0, PgNativePool._noSql, const <Object?>[], 0);
    _queueFlush();
  }

  /// Frees the slot of request [id].
  void _release(int id) {
    _pending[id] = null;
    _sqls[id] = PgNativePool._noSql;
    PgCancelToken? token = _tokens[id];
    if (token != null) {
      token._ids.remove(id);
      _tokens[id] = null;
    }
    _free.add(id);
    _waiting--;
  }

  void _ensure(int extra) {
    int need = _len + extra;
    if (need <= _out.length) return;
    int size = _out.length * 2;
    while (size < need) {
      size *= 2;
    }
    _out = Uint8List(size)..setRange(0, _len, _out);
    _outData = ByteData.sublistView(_out);
  }

  void _bytes(List<int> b) {
    _ensure(b.length);
    _out.setRange(_len, _len + b.length, b);
    _len += b.length;
  }

  void _write(
    int id,
    int pool,
    int tx,
    int kind,
    int flags,
    Uint8List sql,
    List<Object?> values,
    int chunk,
  ) {
    int start = _len;
    _ensure(32);
    ByteData d = _outData;
    d.setUint64(start, id, Endian.little);
    d.setUint64(start + 8, pool, Endian.little);
    d.setUint64(start + 16, tx, Endian.little);
    d.setUint8(start + 24, kind);
    d.setUint8(start + 25, flags);
    d.setUint16(start + 26, values.length, Endian.little);
    d.setUint32(start + 28, sql.length, Endian.little);
    _len += 32;
    _bytes(sql);
    try {
      for (Object? v in values) {
        _ensure(9);
        int at = _len;
        _len += 9;
        int oid = 0;
        if (v == null) {
          _outData.setInt32(at + 5, -1, Endian.little);
        } else {
          if (v is Uint8List) {
            oid = 17; // bytea, binary: the bytes as they are
            _bytes(v);
          } else {
            _text(v, false);
          }
          _outData.setInt32(at + 5, _len - at - 9, Endian.little);
        }
        _outData.setUint32(at, oid, Endian.little);
        _outData.setUint8(at + 4, oid == 17 ? 1 : 0);
      }
      if (kind == 4) {
        _ensure(4);
        _outData.setUint32(_len, chunk, Endian.little);
        _len += 4;
      }
    } catch (_) {
      _len = start; // a bad value: nothing of this request is sent
      rethrow;
    }
  }

  /// Writes [v] in the Postgres text format. [inArray]: as an item of an
  /// array literal, so strings get double quotes.
  void _text(Object? v, bool inArray) {
    if (v is String) {
      if (inArray) return _quoted(v);
      _bytes(utf8.encode(v));
    } else if (v is int) {
      _digits(v);
    } else if (v is double) {
      // NaN, Infinity and 1e+21 are all valid float text
      _bytes(v.toString().codeUnits);
    } else if (v is bool) {
      _bytes(v ? _true : _false);
    } else if (v is DateTime) {
      // ponytail: years before 1 AD are not supported
      String text = v.toUtc().toIso8601String();
      _bytes(inArray ? '"$text"'.codeUnits : text.codeUnits);
    } else if (v is Duration) {
      _digits(v.inMicroseconds);
      _bytes(' microseconds'.codeUnits);
    } else if (v is Map) {
      if (inArray) return _quoted(json.encode(v));
      // one pass to UTF-8, with no String between
      _bytes(_jsonOut.convert(v));
    } else if (v is List && v is! Uint8List) {
      _ensure(1);
      _out[_len++] = 0x7b; // {
      for (int i = 0; i < v.length; i++) {
        if (i > 0) _bytes(const <int>[0x2c]); // ,
        Object? item = v[i];
        if (item == null) {
          _bytes(_null);
        } else {
          _text(item, true);
        }
      }
      _bytes(const <int>[0x7d]); // }
    } else {
      throw ArgumentError.value(
        v,
        'parameters',
        'dox_postgres_native can not send a ${v.runtimeType}',
      );
    }
  }

  /// [v] in double quotes, with `\` before `"` and `\`: an array item.
  void _quoted(String v) {
    _bytes(
      utf8.encode('"${v.replaceAll(r'\', r'\\').replaceAll('"', r'\"')}"'),
    );
  }

  static final Uint8List _true = Uint8List.fromList('TRUE'.codeUnits);
  static final Uint8List _false = Uint8List.fromList('FALSE'.codeUnits);
  static final Uint8List _null = Uint8List.fromList('NULL'.codeUnits);
  static final JsonUtf8Encoder _jsonOut = JsonUtf8Encoder();

  /// Writes [v] as decimal text, without a String in between.
  void _digits(int v) {
    // the minus of the smallest int64 can not be flipped
    if (v == -0x8000000000000000) return _bytes('$v'.codeUnits);
    _ensure(20);
    Uint8List o = _out;
    int at = _len;
    if (v < 0) {
      o[at++] = 0x2d; // -
      v = -v;
    }
    int n = 1;
    for (int t = v; t >= 10; t ~/= 10) {
      n++;
    }
    for (int i = at + n - 1; i >= at; i--) {
      o[i] = 0x30 + v % 10;
      v ~/= 10;
    }
    _len = at + n;
  }

  void _flush() {
    _flushQueued = false;
    if (_len == 0) return;
    // some results are ready at once (eg. an error): read them soon
    if (dpgSubmit(_link, _out.address, _len) != 0) scheduleMicrotask(_run);
    _len = 0;
    _unsent.clear();
    if (_out.length > 1 << 20) {
      _out = Uint8List(1 << 14); // do not keep a big buffer forever
      _outData = ByteData.sublistView(_out);
    }
  }

  // ---- results from Rust ----

  /// From Rust: `[1]` when there are results to read, empty to check
  /// that the isolate is alive.
  void _onMessage(Object? message) {
    if ((message as Uint8List).isNotEmpty) _run();
  }

  /// Reads the results that are there. Never waits.
  void _run() {
    int n = dpgRun(_link, _in.address, _in.length);
    // -n: the results need n bytes. Rust keeps them for the next call.
    while (n < 0) {
      int size = _in.length * 2;
      while (size < -n) {
        size *= 2;
      }
      _in = Uint8List(size);
      n = dpgRun(_link, _in.address, _in.length);
    }
    // a view, no copy: _onBatch reads all it needs before it returns
    if (n > 0) _onBatch(Uint8List.sublistView(_in, 0, n));
    if (_in.length > 1 << 20) _in = Uint8List(1 << 16);
  }

  void _onBatch(Uint8List b) {
    ByteData d = ByteData.sublistView(b);
    int p = 0;
    while (p + 13 <= b.length) {
      int id = d.getUint64(p, Endian.little);
      int status = d.getUint8(p + 8);
      int len = d.getUint32(p + 9, Endian.little);
      int at = p + 13;
      p = at + len;
      Object? slot = id < _pending.length ? _pending[id] : null;
      if (slot == null) continue;
      Uint8List sql = _sqls[id];
      if (slot is _RowStream<PgNativeResult>) {
        _onStream(slot, id, status, b, d, at, p, sql);
        continue;
      }
      Completer<Object?> done = slot as Completer<Object?>;
      _release(id);
      // one bad record fails its own request, not the rest of the batch
      try {
        switch (status) {
          case 0:
            // queryRows() waits for a PgNativeRows
            done.complete(
              _rows(b, d, at, sql, done is Completer<PgNativeRows>),
            );
          case 1:
            done.completeError(PgServerException.fromFields(_fields(b, d, at)));
          case 2:
            done.completeError(
              PgException(
                utf8.decode(
                  Uint8List.sublistView(b, at, p),
                  allowMalformed: true,
                ),
              ),
            );
          case 5:
            done.completeError(PgQueryCancelledException());
          default:
            done.complete(d.getUint64(at, Endian.little));
        }
      } catch (error, stack) {
        done.completeError(
          PgException('dox_postgres_native: can not read the result: $error'),
          stack,
        );
      }
    }
    if (_waiting == 0) _port.keepIsolateAlive = false;
  }

  /// A record for stream [s]: status 4 is a chunk (more come), any other
  /// ends it.
  void _onStream(
    _RowStream<PgNativeResult> s,
    int id,
    int status,
    Uint8List b,
    ByteData d,
    int at,
    int end,
    Uint8List sql,
  ) {
    if (status != 4) _release(id);
    try {
      switch (status) {
        case 4:
          s.chunk(_rows(b, d, at, sql, s.fast));
        case 0:
          s.end(_rows(b, d, at, sql, s.fast));
        case 1:
          s.fail(PgServerException.fromFields(_fields(b, d, at)));
        case 5:
          s.fail(PgQueryCancelledException());
        default:
          s.fail(
            PgException(
              utf8.decode(
                Uint8List.sublistView(b, at, end),
                allowMalformed: true,
              ),
            ),
          );
      }
    } catch (error, stack) {
      s.fail(
        PgException('dox_postgres_native: can not read the result: $error'),
        stack,
      );
      // stop the query; its last record frees the slot
      if (status == 4) cancel(id);
    }
  }

  static Map<int, String> _fields(Uint8List b, ByteData d, int at) {
    int count = b[at++];
    Map<int, String> fields = <int, String>{};
    for (int i = 0; i < count; i++) {
      int len = d.getUint32(at + 1, Endian.little);
      // a bad byte must not hide the real error behind a FormatException
      fields[b[at]] = const Utf8Decoder(allowMalformed: true)
          .convert(b, at + 5, at + 5 + len);
      at += 5 + len;
    }
    return fields;
  }

  /// the columns of the last result of each sql (the `Uint8List` of
  /// [ParsedSql], one per sql text). The same query gives the same columns,
  /// so most results skip the decode. The same name strings also keep
  /// their hash code for the row maps, and the rows of [PgNativeRows]
  /// share its column index. It goes away with its sql.
  static final Expando<_Columns> _columns = Expando<_Columns>();

  /// [fast]: a [PgNativeRows] with a [PgNativeRow] for each row, and no
  /// plain map is made.
  static PgNativeResult _rows(
    Uint8List b,
    ByteData d,
    int at,
    Uint8List sql,
    bool fast,
  ) {
    int count = d.getUint16(at, Endian.little);
    int start = at;
    at += 2;
    for (int c = 0; c < count; c++) {
      at += 6 + d.getUint16(at + 4, Endian.little);
    }
    _Columns? known = _columns[sql];
    // the bytes are checked: the columns change after eg. ALTER TABLE
    if (known == null || !_same(known.head, b, start, at)) {
      List<String> names = List<String>.filled(count, '');
      List<int> oids = List<int>.filled(count, 0);
      int p = start + 2;
      for (int c = 0; c < count; c++) {
        oids[c] = d.getUint32(p, Endian.little);
        int len = d.getUint16(p + 4, Endian.little);
        names[c] = utf8.decoder.convert(b, p + 6, p + 6 + len);
        p += 6 + len;
      }
      known = _columns[sql] = _Columns(
        Uint8List.fromList(Uint8List.sublistView(b, start, at)),
        List<String>.unmodifiable(names), // shared by results
        oids,
      );
    }
    List<String> names = known.names;
    List<int> oids = known.oids;
    int rowCount = d.getUint32(at, Endian.little);
    at += 4;
    if (!fast) {
      // plain maps in a list of a fixed length, as before
      List<Map<String, dynamic>> rows = List<Map<String, dynamic>>.filled(
        rowCount,
        const <String, dynamic>{},
      );
      for (int r = 0; r < rowCount; r++) {
        Map<String, dynamic> row = rows[r] = <String, dynamic>{};
        for (int c = 0; c < count; c++) {
          int len = d.getInt32(at, Endian.little);
          at += 4;
          if (len < 0) {
            row[names[c]] = null;
            continue;
          }
          row[names[c]] = _decode(oids[c], b, d, at, len);
          at += len;
        }
      }
      return PgNativeResult(names, rows);
    }
    // read once: no cost per row when no name repeats
    List<int> hidden = known.hidden;
    List<PgNativeRow> rows = <PgNativeRow>[];
    for (int r = 0; r < rowCount; r++) {
      List<Object?> values = List<Object?>.filled(count, null);
      for (int c = 0; c < count; c++) {
        int len = d.getInt32(at, Endian.little);
        at += 4;
        if (len < 0) continue; // null
        values[c] = _decode(oids[c], b, d, at, len);
        at += len;
      }
      if (hidden.isNotEmpty) {
        for (int c in hidden) {
          values[c] = null;
        }
      }
      rows.add(PgNativeRow._(known, values));
    }
    return PgNativeRows._(names, rows);
  }

  /// true when [b] from [start] to [end] has the bytes of [head]
  static bool _same(Uint8List head, Uint8List b, int start, int end) {
    if (head.length != end - start) return false;
    for (int i = 0; i < head.length; i++) {
      if (head[i] != b[start + i]) return false;
    }
    return true;
  }

  static const int _y2kMicros = 946684800000000;
  static const int _dayMicros = 86400000000;
  static const int _infinity = 0x7fffffffffffffff;
  static final Converter<List<int>, Object?> _json = utf8.decoder.fuse(
    json.decoder,
  );
  static const String _hex = '0123456789abcdef';

  /// The UTF-8 text in `b[at..end]`. ASCII text skips the decoder
  /// object that each `utf8.decoder.convert` call makes. [d] views [b]:
  /// the check reads 8 bytes at a time, so the check of a long ASCII
  /// text costs little next to the copy.
  static String _textOf(Uint8List b, ByteData d, int at, int end) {
    int i = at;
    for (int last = end - 8; i <= last; i += 8) {
      if (d.getUint64(i, Endian.little) & 0x8080808080808080 != 0) {
        return utf8.decoder.convert(b, at, end);
      }
    }
    for (; i < end; i++) {
      if (b[i] >= 0x80) return utf8.decoder.convert(b, at, end);
    }
    return String.fromCharCodes(b, at, end);
  }

  /// The JSON text in `b[at..end]`. Simple JSON goes through
  /// [_QuickJson], the rest through the Dart decoder.
  static Object? _jsonOf(Uint8List b, int at, int end) {
    // a big value gains little, and a value that is not simple near its
    // end would be read twice
    if (end - at <= _QuickJson.maxLength) {
      Object? v = _QuickJson.parse(b, at, end);
      if (!identical(v, _QuickJson.no)) return v;
    }
    return _json.convert(Uint8List.sublistView(b, at, end));
  }

  /// One binary value. A type it does not know comes back as its binary
  /// bytes (`Uint8List`).
  static Object? _decode(int oid, Uint8List b, ByteData d, int at, int len) {
    switch (oid) {
      case 16: // bool
        return b[at] != 0;
      case 20: // int8
        return d.getInt64(at);
      case 23: // int4
        return d.getInt32(at);
      case 21: // int2
        return d.getInt16(at);
      case 25 || 1043 || 19 || 1042: // text, varchar, name, bpchar
        return _textOf(b, d, at, at + len);
      case 701: // float8
        return d.getFloat64(at);
      case 700: // float4
        return d.getFloat32(at);
      case 1114 || 1184: // timestamp, timestamptz
        int micros = d.getInt64(at);
        if (micros != _infinity && micros != -_infinity - 1) {
          return DateTime.fromMicrosecondsSinceEpoch(
            _y2kMicros + micros,
            isUtc: true,
          );
        }
        return micros > 0 ? 'infinity' : '-infinity';
      case 1082: // date
        int days = d.getInt32(at);
        if (days != 0x7fffffff && days != -0x80000000) {
          return DateTime.fromMicrosecondsSinceEpoch(
            _y2kMicros + days * _dayMicros,
            isUtc: true,
          );
        }
        return days > 0 ? 'infinity' : '-infinity';
      case 2950 when len == 16: // uuid
        return _uuid(b, at);
      case 1700: // numeric
        return _numeric(d, at);
      case 114: // json
        return _jsonOf(b, at, at + len);
      case 3802 when len > 0 && b[at] == 1: // jsonb, version 1
        return _jsonOf(b, at + 1, at + len);
      case 1186 when len == 16: // interval
        // ponytail: a month is 30 days, like Postgres justify_days
        return Duration(
          microseconds: d.getInt64(at),
          days: d.getInt32(at + 8) + 30 * d.getInt32(at + 12),
        );
      case 1083: // time, as text like Postgres: 13:45:01.5
        return _time(d.getInt64(at));
      case 26: // oid
        return d.getUint32(at);
      case 18 || 142: // "char", xml
        return utf8.decoder.convert(b, at, at + len);
      case 1000 || // bool[]
          1005 || // int2[]
          1007 || // int4[]
          1016 || // int8[]
          1009 || // text[]
          1015 || // varchar[]
          1014 || // bpchar[]
          1021 || // float4[]
          1022 || // float8[]
          1231 || // numeric[]
          1182 || // date[]
          1115 || // timestamp[]
          1185 || // timestamptz[]
          1183 || // time[]
          1187 || // interval[]
          2951 || // uuid[]
          199 || // json[]
          3807 || // jsonb[]
          1001 || // bytea[]
          1003: // name[]
        return _array(b, d, at);
    }
    // bytea, and the types it does not know. A copy: the value must not
    // keep the whole batch alive.
    return Uint8List.fromList(Uint8List.sublistView(b, at, at + len));
  }

  /// An array: i32 dimensions, i32 has nulls, u32 item type, per dimension
  /// i32 size and i32 lower bound, then per item i32 length and bytes. More
  /// dimensions give lists in lists.
  static List<Object?> _array(Uint8List b, ByteData d, int at) {
    int dims = d.getInt32(at);
    int oid = d.getUint32(at + 8);
    if (dims == 0) return <Object?>[];
    List<int> sizes = <int>[
      for (int i = 0; i < dims; i++) d.getInt32(at + 12 + 8 * i),
    ];
    int p = at + 12 + 8 * dims;
    List<Object?> read(int dim) {
      return List<Object?>.generate(sizes[dim], (_) {
        if (dim + 1 < dims) return read(dim + 1);
        int len = d.getInt32(p);
        p += 4;
        if (len < 0) return null;
        Object? v = _decode(oid, b, d, p, len);
        p += len;
        return v;
      });
    }

    return read(0);
  }

  /// micros since midnight as `HH:MM:SS`, with `.ffffff` when it has them
  static String _time(int micros) {
    String two(int v) => v.toString().padLeft(2, '0');
    int s = micros ~/ 1000000;
    int f = micros % 1000000;
    String out = '${two(s ~/ 3600)}:${two(s ~/ 60 % 60)}:${two(s % 60)}';
    if (f == 0) return out;
    String frac = f.toString().padLeft(6, '0').replaceFirst(RegExp(r'0+$'), '');
    return '$out.$frac';
  }

  /// `xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx`, lower case
  static String _uuid(Uint8List b, int at) {
    List<int> out = List<int>.filled(36, 0x2d); // -
    int o = 0;
    for (int i = 0; i < 16; i++) {
      if (i == 4 || i == 6 || i == 8 || i == 10) o++;
      int v = b[at + i];
      out[o++] = _hex.codeUnitAt(v >> 4);
      out[o++] = _hex.codeUnitAt(v & 15);
    }
    return String.fromCharCodes(out);
  }

  /// numeric as text, with all its digits. Postgres sends groups of 4
  /// decimal digits: the first one times 10000^weight.
  static String _numeric(ByteData d, int at) {
    int count = d.getInt16(at);
    int weight = d.getInt16(at + 2);
    int sign = d.getUint16(at + 4);
    int scale = d.getInt16(at + 6);
    if (sign == 0xc000) return 'NaN';
    if (sign == 0xd000) return 'Infinity';
    if (sign == 0xf000) return '-Infinity';
    int group(int i) => i >= 0 && i < count ? d.getInt16(at + 8 + 2 * i) : 0;
    StringBuffer out = StringBuffer(sign == 0x4000 ? '-' : '');
    if (weight < 0) {
      out.write('0');
    } else {
      out.write(group(0)); // no leading zeros
      for (int i = 1; i <= weight; i++) {
        out.write(group(i).toString().padLeft(4, '0'));
      }
    }
    if (scale > 0) {
      StringBuffer fraction = StringBuffer();
      for (int i = weight + 1; fraction.length < scale; i++) {
        fraction.write(group(i).toString().padLeft(4, '0'));
      }
      out
        ..write('.')
        ..write(fraction.toString().substring(0, scale));
    }
    return out.toString();
  }
}

/// The columns of one result: the bytes they came in, names and type oids.
class _Columns {
  _Columns(this.head, this.names, this.oids)
    : index = _indexOf(names),
      _seen = List<String?>.filled(names.length, null);

  final Uint8List head;
  final List<String> names;
  final List<int> oids;

  /// column name to the place of its value in a row, in the order of the
  /// columns. Shared by all rows of this sql, so it never changes.
  final Map<String, int> index;

  /// Two columns with the same name (eg. `select a.id, b.id`): the key
  /// keeps the place of the first one and gets the value of the last one,
  /// like a map that gets the columns one after the other.
  static Map<String, int> _indexOf(List<String> names) {
    Map<String, int> index = <String, int>{};
    for (int c = 0; c < names.length; c++) {
      index[names[c]] = c;
    }
    return index;
  }

  /// the places that a later column with the same name hides. No key
  /// finds them, so a row keeps no value there.
  late final List<int> hidden = <int>[
    for (int c = 0; c < names.length; c++)
      if (index[names[c]] != c) c,
  ];

  /// per place: the last key object that found it. Code reads a row
  /// with the same constant keys each time (like a generated
  /// `fromMap`), so the next read finds the place by `identical`, with
  /// no hash and no compare of the text. On the HttpArena async-db test
  /// the map lookup was 4% of the server CPU.
  // ponytail: a scan of all places, so a key that is never identical
  // (made at run time) costs that scan too. Fine for normal tables.
  final List<String?> _seen;

  /// the place of the value of [key] in a row, or null
  int? place(Object? key) {
    if (key is! String) return null;
    List<String?> seen = _seen;
    for (int c = 0; c < seen.length; c++) {
      if (identical(seen[c], key)) return c;
    }
    int? i = index[key];
    if (i != null) seen[i] = key;
    return i;
  }
}

/// One row of [PgNativePoolRows.queryRows] and
/// [PgNativePoolRows.streamRows]: a map of column name to value. All rows
/// of one sql share the column [_index], so a row holds only a list of
/// its values. A plain row of [PgNativePool.query] is a new
/// `LinkedHashMap` that gets each column one by one (and grows on the
/// way). On the HttpArena async-db test that was 14% of the server CPU.
///
/// It acts like a normal [Map]: a new value for a column changes the row
/// only. When a key is added or removed, the row first makes its own map,
/// so the shared index never changes.
///
/// It is not a `LinkedHashMap`, so Dart can not send it to an isolate of
/// another isolate group (`Isolate.spawnUri`). `Map.of(row)` gives a plain
/// map with the same keys and values.
final class PgNativeRow extends MapBase<String, dynamic> {
  PgNativeRow._(this._columns, this._values);

  final _Columns _columns;
  Map<String, int> get _index => _columns.index;
  List<Object?> _values;

  /// the row after a key was added or removed. Then it has all keys.
  Map<String, dynamic>? _own;

  Map<String, dynamic> _ownMap() {
    Map<String, dynamic>? own = _own;
    if (own != null) return own;
    own = <String, dynamic>{};
    for (MapEntry<String, int> e in _index.entries) {
      own[e.key] = _values[e.value];
    }
    // the map has the values now: a removed one must not stay in memory
    _values = const <Object?>[];
    return _own = own;
  }

  @override
  dynamic operator [](Object? key) {
    Map<String, dynamic>? own = _own;
    if (own != null) return own[key];
    int? i = _columns.place(key);
    return i == null ? null : _values[i];
  }

  @override
  void operator []=(String key, dynamic value) {
    Map<String, dynamic>? own = _own;
    if (own != null) {
      own[key] = value;
      return;
    }
    int? i = _columns.place(key);
    if (i == null) {
      _ownMap()[key] = value;
    } else {
      _values[i] = value;
    }
  }

  @override
  dynamic remove(Object? key) {
    // not a column: no change, so an open iterator goes on
    if (_own == null && !_index.containsKey(key)) return null;
    return _ownMap().remove(key);
  }

  @override
  void clear() {
    Map<String, dynamic>? own = _own;
    if (own == null) {
      _own = <String, dynamic>{};
      _values = const <Object?>[];
    } else {
      own.clear(); // so its open iterators see the change
    }
  }

  /// a live view, like the keys of a normal map
  @override
  Iterable<String> get keys => _RowKeys(this);

  /// straight over the shared index, with no lookup for each key. So
  /// `Map.of(row)` is cheap.
  @override
  void forEach(void Function(String key, dynamic value) action) {
    Map<String, dynamic>? own = _own;
    if (own != null) return own.forEach(action);
    for (MapEntry<String, int> e in _index.entries) {
      action(e.key, _values[e.value]);
      // a key was added or removed, as on a normal map
      if (_own != null) throw ConcurrentModificationError(this);
    }
  }

  @override
  int get length => _own?.length ?? _index.length;

  @override
  bool get isEmpty => length == 0;

  @override
  bool get isNotEmpty => length != 0;

  @override
  bool containsKey(Object? key) =>
      _own?.containsKey(key) ?? _index.containsKey(key);
}

/// A parser for the simple JSON that most json and jsonb values are:
/// ASCII strings with no escapes, integers of up to 18 digits, lists,
/// maps, true, false and null. It gives the same values as the Dart
/// decoder. For other JSON (an escape, a non-ASCII byte, a decimal or
/// exponent, deep nesting, bad JSON) it gives [no], and the caller lets
/// the Dart decoder parse all of the value.
///
/// The Dart decoder makes several objects for each call. For a small
/// value like `["a", "b"]` that is most of the cost. On the HttpArena
/// async-db test (a jsonb list in each row) this made the server 17%
/// faster.
abstract final class _QuickJson {
  /// the JSON is not simple
  static const Object no = _QuickNo();

  /// the longest JSON text it tries, in bytes
  static const int maxLength = 4096;

  /// lists and maps in lists and maps, at most. The parser is recursive.
  static const int _maxDepth = 64;

  // ponytail: static state, as a parse is sync and does not call out
  static final Uint8List _none = Uint8List(0);
  static Uint8List _b = _none;
  static int _at = 0;
  static int _end = 0;

  static Object? parse(Uint8List b, int at, int end) {
    _b = b;
    _at = at;
    _end = end;
    Object? v = _value(0);
    if (!identical(v, no)) {
      _space();
      if (_at != _end) v = no;
    }
    _b = _none; // keep no row buffer alive
    return v;
  }

  // the loops below work on locals: a static field is a load (and a
  // store) for each byte
  static void _space() {
    Uint8List b = _b;
    int at = _at;
    int end = _end;
    while (at < end) {
      int c = b[at];
      if (c != 0x20 && c != 0x0a && c != 0x0d && c != 0x09) break;
      at++;
    }
    _at = at;
  }

  static Object? _value(int depth) {
    _space();
    if (_at >= _end) return no;
    int c = _b[_at];
    if (c == 0x22) return _string();
    if (c == 0x5b) return depth < _maxDepth ? _list(depth + 1) : no;
    if (c == 0x7b) return depth < _maxDepth ? _map(depth + 1) : no;
    if (c == 0x2d || (c >= 0x30 && c <= 0x39)) return _int();
    if (_word(c == 0x74 ? 'true' : (c == 0x66 ? 'false' : 'null'))) {
      return c == 0x74 ? true : (c == 0x66 ? false : null);
    }
    return no;
  }

  static bool _word(String w) {
    if (_end - _at < w.length) return false;
    for (int i = 0; i < w.length; i++) {
      if (_b[_at + i] != w.codeUnitAt(i)) return false;
    }
    _at += w.length;
    return true;
  }

  /// at the opening quote
  static Object? _string() {
    Uint8List b = _b;
    int end = _end;
    int start = _at + 1;
    for (int at = start; at < end; at++) {
      int c = b[at];
      if (c == 0x22) {
        _at = at + 1;
        return String.fromCharCodes(b, start, at);
      }
      // an escape, a control byte (bad JSON) or a non-ASCII byte
      if (c == 0x5c || c < 0x20 || c >= 0x80) return no;
    }
    return no;
  }

  static Object? _int() {
    Uint8List b = _b;
    int end = _end;
    int at = _at;
    bool minus = b[at] == 0x2d;
    if (minus) at++;
    int start = at;
    int v = 0;
    while (at < end) {
      int c = b[at];
      if (c < 0x30 || c > 0x39) break;
      v = v * 10 + (c - 0x30);
      at++;
    }
    _at = at;
    int digits = at - start;
    if (digits == 0 || digits > 18) return no;
    // a leading zero (bad JSON)
    if (digits > 1 && b[start] == 0x30) return no;
    // a decimal or an exponent
    if (at < end) {
      int c = b[at];
      if (c == 0x2e || c == 0x65 || c == 0x45) return no;
    }
    return minus ? -v : v;
  }

  /// at `[`
  static Object? _list(int depth) {
    _at++;
    List<dynamic> list = <dynamic>[];
    _space();
    if (_at < _end && _b[_at] == 0x5d) {
      _at++;
      return list;
    }
    while (true) {
      Object? v = _value(depth);
      if (identical(v, no)) return no;
      list.add(v);
      _space();
      if (_at >= _end) return no;
      int c = _b[_at++];
      if (c == 0x5d) return list;
      if (c != 0x2c) return no;
    }
  }

  /// at `{`
  static Object? _map(int depth) {
    _at++;
    Map<String, dynamic> map = <String, dynamic>{};
    _space();
    if (_at < _end && _b[_at] == 0x7d) {
      _at++;
      return map;
    }
    while (true) {
      _space();
      if (_at >= _end || _b[_at] != 0x22) return no;
      Object? key = _string();
      if (identical(key, no)) return no;
      _space();
      if (_at >= _end || _b[_at++] != 0x3a) return no;
      Object? v = _value(depth);
      if (identical(v, no)) return no;
      map[key as String] = v;
      _space();
      if (_at >= _end) return no;
      int c = _b[_at++];
      if (c == 0x7d) return map;
      if (c != 0x2c) return no;
    }
  }
}

final class _QuickNo {
  const _QuickNo();
}

/// The keys of a [PgNativeRow]. Like the keys of a normal map, it is a live
/// view, and an iterator throws when a key is added or removed.
final class _RowKeys extends Iterable<String> {
  _RowKeys(this._row);

  final PgNativeRow _row;

  @override
  Iterator<String> get iterator {
    Map<String, dynamic>? own = _row._own;
    if (own != null) return own.keys.iterator;
    return _IndexKeys(_row, _row._index.keys.iterator);
  }

  @override
  int get length => _row.length;

  @override
  bool get isEmpty => _row.isEmpty;

  @override
  bool contains(Object? element) => _row.containsKey(element);
}

/// The keys of a row with no map of its own. An add or a remove makes that
/// map, so the next step throws, as on a normal map.
final class _IndexKeys implements Iterator<String> {
  _IndexKeys(this._row, this._keys);

  final PgNativeRow _row;
  final Iterator<String> _keys;

  @override
  bool moveNext() {
    if (_row._own != null) throw ConcurrentModificationError(_row);
    return _keys.moveNext();
  }

  @override
  String get current => _keys.current;
}

/// Decodes one binary value of type [oid] like a result row does. For
/// tests.
Object? decodeValue(int oid, Uint8List bytes) =>
    _Link._decode(oid, bytes, ByteData.sublistView(bytes), 0, bytes.length);

/// For tests only (not exported by the package): the values that a row of a
/// result keeps.
List<Object?> debugRowValues(Map<String, dynamic> row) =>
    (row as PgNativeRow)._values;
