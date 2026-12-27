import 'dart:async';
import 'dart:collection';
import 'dart:convert' as sdk show utf8;
import 'dart:ffi' show Int64Pointer;
import 'dart:io'
    show
        Directory,
        File,
        FileSystemEntity,
        FileSystemException,
        Platform,
        TlsException;
import 'dart:math';
import 'dart:typed_data';

import 'package:dox_convert/dox_convert.dart';
import 'package:dox_io/libc.dart' as c;
import 'package:dox_io/pool.dart';
import 'package:dox_io/tls.dart';
import 'package:dox_postgres_native/src/engine/cancel.dart';
import 'package:dox_postgres_native/src/engine/login.dart';
import 'package:dox_postgres_native/src/engine/settings.dart';
import 'package:dox_postgres_native/src/exceptions.dart';
import 'package:dox_postgres_native/src/sql.dart';

part 'engine/connection.dart';
part 'engine/driver.dart';
part 'engine/param_writer.dart';
part 'engine/relay.dart';
part 'engine/request.dart';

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

  /// the requests of this token with no answer yet
  final List<_Solo> _requests = <_Solo>[];

  /// true after [cancel]
  bool get isCancelled => _cancelled;

  /// Cancels the queries of this token. Calling it again does nothing.
  void cancel() {
    if (_cancelled) return;
    _cancelled = true;
    // a copy: each one leaves the list
    for (_Solo request in _requests.toList()) {
      request.cancel();
    }
  }
}

/// A pool of Postgres connections. The Postgres work of each isolate runs
/// on its own thread, in Dart.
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
/// Connections open when they are needed. All isolates that open the same
/// settings share one pool: `maxConnections` is the limit of the process.
class PgNativePool {
  /// The pool with the [handle] of a pool of this isolate or another one.
  ///
  /// It works also after the isolate that opened the pool ended without a
  /// [close]. Only then can another isolate close the pool, see [close].
  PgNativePool.fromHandle(this.handle);

  /// The pool id. Send it to another isolate, and use it there with
  /// [PgNativePool.fromHandle].
  final int handle;

  /// Not a field: this object can go to another isolate, and a [Pool] can not.
  Pool get _pool => _engine.find(handle);

  /// true after [close]. The shared pool can stay open for other users of
  /// the same settings, so this object must refuse new work by itself.
  bool _closed = false;

  /// Why this pool takes no request now.
  Object _refusal() => _closed
      ? StateError('PgNativePool is closed')
      : PgQueryCancelledException();

  /// true when the driver runs on this system.
  static bool get isAvailable => c.isSupported;

  /// why [isAvailable] is false, or null.
  static String? get loadError =>
      isAvailable ? null : 'no sockets for this system';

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
  /// Mozilla roots and the roots of the system. If the environment variable
  /// `SSL_CERT_FILE` or `SSL_CERT_DIR` is set, the certificates of that file
  /// and of the files in those folders are in the place of the roots of the
  /// system. Without [sslRootCert], `verify-ca` also checks
  /// the host name, because a public authority signs certificates for all
  /// names. `prefer` and `require` do not use the file. A file that is missing
  /// or has no valid certificate throws [PgException].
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
    if (!const <String>{
      'disable',
      'prefer',
      'require',
      'verify-ca',
      'verify-full',
    }.contains(sslMode)) {
      throw ArgumentError.value(
        sslMode,
        'sslMode',
        'Must be disable, prefer, require, verify-ca or verify-full',
      );
    }
    if (!isAvailable) {
      throw UnsupportedError(
        'dox_postgres_native is not available: $loadError',
      );
    }
    return PgNativePool.fromHandle(
      _engine.open(
        PgSettings(
          LoginConfig(
            host: host,
            port: port,
            user: user,
            password: password,
            database: database,
            // the session time zone, UTC by default
            options: '-c TimeZone=$timeZone',
            applicationName: applicationName,
          ),
          max: max(1, maxConnections),
          timeout: requestTimeout.inMicroseconds,
          maxAge: maxConnectionAge?.inMicroseconds ?? 0,
          idle: idleTimeout?.inMicroseconds ?? 0,
          sslMode: sslMode,
          rootCert: sslRootCert ?? '',
        ),
      ),
    );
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
  }) =>
      _query<PgNativeResult>(sql, parameters, transaction, cancelToken, false);

  /// [fast]: [R] is [PgNativeRows], and each row is a [PgNativeRow].
  Future<R> _query<R extends PgNativeResult>(
    String sql,
    Object? parameters,
    int transaction,
    PgCancelToken? cancelToken,
    bool fast,
  ) {
    ParsedSql parsed = parameters is List
        ? ParsedSql.direct(sql)
        : ParsedSql.named(sql);
    List<Object?> values = parsed.bind(parameters);
    // a second try needs them, and the app can change its list until then
    if (parameters is List && values.isNotEmpty) {
      values = List<Object?>.of(values, growable: false);
    }
    if (_closed || (cancelToken?._cancelled ?? false)) {
      return Future<R>.error(_refusal());
    }
    if (parsed.hasZero) return Future<R>.error(_zeroByte());
    Pool pool = _pool;
    Completer<R> done = Completer<R>();
    _Request request = cancelToken == null
        ? _Request(PoolRequest.isQuery, done, parsed, fast)
        : _Solo(done, parsed, fast, pool, cancelToken, null, 0);
    request.binary = _Request.binaryOf(values);
    _engine.query(pool, request, values, transaction);
    return done.future;
  }

  static PgException _zeroByte() =>
      PgException('dox_postgres_native: the sql has a zero byte');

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
  /// queries of the same transaction wait until the stream ends.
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
    return _RowStream<R>(
      this,
      transaction,
      parsed,
      parsed.bind(parameters),
      chunkSize,
      cancelToken,
      fast,
    ).controller.stream;
  }

  /// Starts a transaction on one connection. Use its id as `transaction`
  /// of [query], then [commit] or [rollback] it.
  Future<int> begin() => _control<int>(PoolRequest.isBegin, 0);

  /// Commits the transaction and gives its connection back to the pool.
  Future<void> commit(int transaction) =>
      _control<void>(PoolRequest.isCommit, transaction);

  /// Rolls the transaction back and gives its connection back to the pool.
  Future<void> rollback(int transaction) =>
      _control<void>(PoolRequest.isRollback, transaction);

  Future<T> _control<T>(int kind, int transaction) {
    if (_closed) return Future<T>.error(_refusal());
    Completer<T> done = Completer<T>();
    _Request request = _Request(kind, done, ParsedSql.none, false);
    if (kind == PoolRequest.isBegin) {
      _engine.begin(_pool, request);
    } else {
      _engine.finish(_pool, request, transaction);
    }
    return done.future;
  }

  /// Gives back this open of the pool. Isolates that open the same
  /// settings share one pool, and the last [close] closes it for all of
  /// them. Running queries finish. Call it once per
  /// [PgNativePool.open], in the isolate that opened the pool.
  ///
  /// While that isolate lives, a pool from [PgNativePool.fromHandle] in another
  /// isolate, or a copy there, closes only itself. In the isolate that opened
  /// the pool, it gives back an open too.
  ///
  /// When that isolate ended without a [close], the pool stays open. Then any
  /// isolate that has the [handle] can close it. It needs one close for each
  /// open: after two opens of the same settings, one [close] is not enough.
  void close() {
    if (_closed) return;
    _closed = true;
    _engine.close(handle, _pool);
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
  }) => _query<PgNativeRows>(sql, parameters, transaction, cancelToken, true);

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

/// From this length, dox_convert is faster with UTF-8 than the SDK.
const int _longText = 64;

/// From this length, dox_convert is also faster with ASCII text than the
/// loop in [_Values._textOf].
const int _longAscii = 512;

/// The Dart values of the binary values of a row.
abstract final class _Values {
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
  /// text costs little next to the copy. Other text goes to [_utf8].
  static String _textOf(Uint8List b, ByteData d, int at, int end) {
    if (end - at >= _longAscii) return _utf8(b, at, end);
    int i = at;
    for (int last = end - 8; i <= last; i += 8) {
      if (d.getUint64(i, Endian.little) & 0x8080808080808080 != 0) {
        return _utf8(b, at, end);
      }
    }
    for (; i < end; i++) {
      if (b[i] >= 0x80) return _utf8(b, at, end);
    }
    return String.fromCharCodes(b, at, end);
  }

  /// The UTF-8 text in `b[at..end]`. For a short text, a view costs more
  /// than dox_convert gains.
  static String _utf8(Uint8List b, int at, int end) => end - at < _longText
      ? sdk.utf8.decoder.convert(b, at, end)
      : utf8.decode(Uint8List.sublistView(b, at, end));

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
        return _utf8(b, at, at + len);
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

/// The columns of one result: the message they came in, names and type oids.
class _Columns {
  _Columns(this.head, this.names, this.oids)
    : index = _indexOf(names),
      _seen = List<String?>.filled(names.length, null);

  /// The columns of the RowDescription in `b[at..end]` for [sql]: count u16,
  /// then per column its name, a zero byte, table u32, column u16, type u32,
  /// size u16, modifier u32, format u16.
  factory _Columns.of(Uint8List sql, Uint8List b, int at, int end) {
    _Columns? known = _known[sql];
    // the bytes are checked: the columns change after eg. ALTER TABLE
    if (known != null &&
        _Stmt._same(known.head, Uint8List.sublistView(b, at, end))) {
      return known;
    }
    if (end - at < 2) _driver.badMessage();
    ByteData d = ByteData.sublistView(b);
    int count = d.getUint16(at);
    List<String> names = <String>[];
    List<int> oids = <int>[];
    int p = at + 2;
    for (int i = 0; i < count; i++) {
      int zero = p < end ? b.indexOf(0, p) : -1;
      if (zero < 0 || end - zero < 19) _driver.badMessage();
      names.add(const Utf8Decoder(allowMalformed: true).convert(b, p, zero));
      oids.add(d.getUint32(zero + 7));
      p = zero + 19;
    }
    return _known[sql] = _Columns(
      b.sublist(at, end),
      List<String>.unmodifiable(names), // shared by results
      List<int>.of(oids, growable: false),
    );
  }

  /// The columns of the last result of each sql. The same query gives the
  /// same columns on each connection, so all rows of it share the names and
  /// the column index. It goes away with its sql.
  static final Expando<_Columns> _known = Expando<_Columns>();

  static final _Columns none = _Columns(
    Uint8List(2),
    const <String>[],
    const <int>[],
  );

  final Uint8List head;
  final List<String> names;
  final List<int> oids;

  /// per column: how [_Conn] checks the length of a value, see
  /// [_ValueCheck.sizeOf]
  late final List<int> sizes = <int>[
    for (int oid in oids) _ValueCheck.sizeOf(oid),
  ];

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
    _Values._decode(oid, bytes, ByteData.sublistView(bytes), 0, bytes.length);

/// For tests only (not exported by the package): the values that a row of a
/// result keeps.
List<Object?> debugRowValues(Map<String, dynamic> row) =>
    (row as PgNativeRow)._values;

/// For tests only (not exported by the package): the request and transaction
/// timeout of the pool [handle].
void debugSetTimeout(int handle, Duration timeout) =>
    _engine.find(handle).timeout = timeout.inMicroseconds;

/// For tests only (not exported by the package): how many messages this
/// isolate sent to the keeper of the pools.
int get debugKeeperMessages => _engine.sent;
