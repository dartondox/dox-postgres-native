part of '../pool.dart';

/// A pool of connections of this isolate.
final class _Pool {
  _Pool(
    this.handle,
    this.key,
    this.config,
    this.max,
    this.timeout,
    this.maxAge,
    this.idle,
    this.ssl,
  ) : retires = maxAge != 0 || idle != 0;

  final int handle;

  /// the settings: the same ones share a pool
  final String key;
  final LoginConfig config;

  /// the most connections
  final int max;

  /// the longest wait of a request, in microseconds
  int timeout;

  /// The most time of a connection, and the most time that it can be free, in
  /// microseconds. 0: no limit.
  final int maxAge;
  final int idle;
  final bool retires;

  /// null: plain text
  final _Ssl? ssl;

  /// how many [PgNativePool.open] calls use it
  int users = 0;
  bool closed = false;

  final List<_Conn> conns = <_Conn>[];

  /// the requests that no connection can take now
  final Queue<_Request> queue = Queue<_Request>();

  /// Counts the schema changes, see [_Conn._keyOf].
  int schema = 0;

  /// The lookup of the host. Null before the first one, and after a connect
  /// that failed: the address can be another one now.
  Future<List<InternetAddress>>? addresses;

  /// The connection for a new request, or null when it must wait. This is
  /// the only place that picks or opens one. [alone]: a transaction starts, or
  /// the request is a [_Solo] one: it can not share a connection.
  ///
  /// An idle one, else a new one while there is room, else the one with the
  /// fewest requests.
  _Conn? pick(bool alone) {
    _Conn? best;
    int least = 0;
    for (int i = 0; i < conns.length; i++) {
      _Conn conn = conns[i];
      if (conn.tx != 0 || conn.alone) continue;
      int load = conn.load;
      if (load == 0 && conn.state == _Conn.ready) return conn;
      if (best == null || load < least) {
        best = conn;
        least = load;
      }
    }
    if (conns.length < max) {
      _Conn conn = _Conn(this);
      conns.add(conn);
      scheduleMicrotask(conn.open);
      return conn;
    }
    return alone ? null : best;
  }

  /// After a connection got free or closed: the requests that wait go on.
  void settle() {
    if (closed) {
      while (queue.isNotEmpty) {
        queue.removeFirst().fail(PgException('the pool is closed'));
      }
      for (_Conn conn in conns.toList()) {
        if (conn.load == 0 && conn.tx == 0) conn.close();
      }
      return;
    }
    while (queue.isNotEmpty) {
      bool begin = queue.first.kind == _Request.isBegin;
      _Conn? conn = pick(begin || queue.first is _Solo);
      if (conn == null) return;
      _Request request = queue.removeFirst();
      if (begin) _Engine.instance.start(conn, request);
      conn.add(request);
    }
  }

  /// The error of a request with no answer within [timeout].
  PgException timedOut() {
    int ms = timeout ~/ 1000;
    String wait = ms % 1000 == 0 ? '${ms ~/ 1000} s' : '$ms ms';
    return PgException('dox_postgres_native: timeout, no answer in $wait');
  }
}

/// All Postgres work of this isolate: its pools, and the loop over their
/// sockets.
///
/// A query goes into the buffer of its connection at once. One microtask then
/// sends the buffers, so the queries of one batch go out with one send for
/// each connection. [_tick] reads the sockets that are ready. After a tick with
/// events, and while requests wait, the next one comes after a turn of the
/// event loop. Else the [Waker] wakes the engine.
final class _Engine {
  _Engine._();

  static final _Engine instance = _Engine._();

  late final Poller poller = Poller();
  late final Waker _waker = Waker(poller, _onWake, onDue: _onDue);

  /// the open sockets
  final Map<int, _Conn> conns = <int, _Conn>{};

  final Map<int, _Pool> _pools = <int, _Pool>{};
  final Map<String, _Pool> _byKey = <String, _Pool>{};

  /// the connections of the open transactions, by id
  final Map<int, _Conn> _txs = <int, _Conn>{};

  /// The high bits of the pool and transaction ids of this isolate: an id
  /// of another isolate must not hit one of this one.
  final int _tag = 1 + Random.secure().nextInt(0x3fffffff);
  int _lastId = 0;

  int _newId() => _tag << 32 | (_lastId = (_lastId + 1) & 0xffffffff);

  bool owns(int id) => id >> 32 == _tag;

  /// All connections read into this buffer. The rows are made from it before
  /// the next read, and nothing keeps a view of it.
  final Uint8List buffer = Uint8List(1 << 18);
  late final ByteData data = ByteData.sublistView(buffer);

  /// for the parameters of a request that waits
  final _ParamWriter _scratch = _ParamWriter();

  /// The time of the current batch or tick, on the clock of the waker.
  int now = 0;

  // ---- pools ----

  _Pool? find(int handle) => _pools[handle];

  int open(
    LoginConfig config,
    int max,
    int timeout,
    int maxAge,
    int idle,
    String sslMode,
    String rootCert,
  ) {
    if (max < 1) max = 1;
    String key =
        '$max $timeout $maxAge $idle $sslMode ${jsonEncode(rootCert)} '
        '${config.key}';
    _Pool? pool = _byKey[key];
    if (pool == null) {
      pool = _byKey[key] = _Pool(
        _newId(),
        key,
        config,
        max,
        timeout,
        maxAge,
        idle,
        sslMode == 'disable' ? null : _Ssl(config, sslMode, rootCert),
      );
      _pools[pool.handle] = pool;
    }
    pool.users++;
    return pool.handle;
  }

  void close(_Pool pool) {
    if (pool.closed || --pool.users > 0) return;
    pool.closed = true;
    _pools.remove(pool.handle);
    _byKey.remove(pool.key);
    pool.settle();
  }

  // ---- requests ----

  /// how many requests have no answer
  int _waiting = 0;

  void _count(_Request request, _Pool pool) {
    // one look at the clock for a batch, see [touch]
    if (!_flushQueued && !_running) now = Timeline.now;
    request.at = now;
    dueAt(now + pool.timeout);
    if (request is _Solo) request.enter();
    if (_waiting++ == 0) _waker.busy(true);
  }

  /// A request got its answer.
  void less() {
    if (--_waiting == 0) _waker.busy(false);
  }

  /// A value that can not be sent throws, and then nothing is queued.
  void query(
    _Pool pool,
    _Request request,
    List<Object?> values,
    int transaction,
  ) {
    request.binary = _Request.binaryOf(values);
    _Conn? conn;
    if (transaction != 0) {
      conn = _txs[transaction];
      if (conn == null) return _noTx(request, transaction);
    } else if (pool.closed) {
      return request.refuse(PgException('the pool is closed'));
    } else if (pool.queue.isEmpty) {
      conn = pool.pick(request is _Solo);
    }
    if (conn != null && !conn.holds && request is! _Solo) {
      conn.write(request, values);
    } else {
      // the app can change its values while the request waits
      _scratch._reset();
      _scratch._tail(values, request.binary);
      request.tail = _scratch._out.sublist(0, _scratch._len);
      if (conn != null) {
        conn.add(request);
      } else {
        pool.queue.add(request);
      }
    }
    _count(request, conn?.pool ?? pool);
  }

  void begin(_Pool pool, _Request request) {
    if (pool.closed) {
      return request.refuse(PgException('the pool is closed'));
    }
    _Conn? conn = pool.queue.isEmpty ? pool.pick(true) : null;
    if (conn == null) {
      pool.queue.add(request);
    } else {
      start(conn, request);
      conn.add(request);
    }
    _count(request, pool);
  }

  /// [conn] is for the transaction of [begin] now.
  void start(_Conn conn, _Request begin) {
    int id = _newId();
    begin.tx = conn.tx = id;
    _txs[id] = conn;
  }

  void end(_Request request, int transaction) {
    _Conn? conn = _txs[transaction];
    if (conn == null) return _noTx(request, transaction);
    // new requests of this transaction fail from now on
    forget(conn);
    conn.add(request);
    _count(request, conn.pool);
  }

  /// The transaction of [conn] is over.
  void forget(_Conn conn) {
    if (conn.tx == 0) return;
    _txs.remove(conn.tx);
    conn.tx = 0;
  }

  void _noTx(_Request request, int transaction) => request.refuse(
    transaction == 0
        ? PgException('no transaction to end')
        : owns(transaction)
        ? PgException('the transaction is closed')
        : UnsupportedError(
            'dox_postgres_native: a transaction of another isolate can not '
            'be used yet',
          ),
  );

  // ---- send ----

  /// the connections with bytes to send
  final List<_Conn> _dirty = <_Conn>[];
  bool _flushQueued = false;

  /// Sends the buffer of [conn] at the end of this tick, or in a microtask.
  void touch(_Conn conn) {
    if (conn.dirty) return;
    conn.dirty = true;
    _dirty.add(conn);
    if (_flushQueued || _running) return;
    _flushQueued = true;
    now = Timeline.now;
    scheduleMicrotask(_flushSoon);
  }

  void _flushSoon() {
    _flushQueued = false;
    _flush();
  }

  void _flush() {
    // by index: a connection that breaks can give its requests to others
    for (int i = 0; i < _dirty.length; i++) {
      _Conn conn = _dirty[i];
      if (conn.holds) conn.proceed();
      conn.dirty = false;
      conn.flush();
    }
    _dirty.clear();
  }

  // ---- the loop ----

  /// inside of a tick
  bool _running = false;

  /// a tick waits in the event loop
  bool _ticking = false;

  /// the waker will call [_onWake]
  bool _armed = false;

  /// A socket is in the poller: something must look at it.
  void watch() {
    if (_running || _ticking || _armed) return;
    _armed = true;
    _waker.arm();
  }

  void _onWake() {
    _armed = false;
    if (!_ticking) _tick();
  }

  void _nextTick() {
    _ticking = false;
    _tick();
  }

  void _tick() {
    _running = true;
    now = Timeline.now;
    Poller poller = this.poller;
    int count = poller.waitNow();
    for (int i = 0; i < count; i++) {
      _Conn? conn = conns[poller.fdAt(i)];
      // another use: the event of a closed socket with the same number
      if (conn == null || conn.use != poller.useAt(i)) continue;
      // the loop must go on for the other connections
      try {
        conn.onEvents(poller.eventsAt(i));
      } on _Broken catch (e) {
        conn.lost(e.error);
      } on Object catch (e) {
        conn.lost(PgException('dox_postgres_native: $e'));
      }
    }
    _flush();
    _running = false;
    if (count > 0 && _waiting > 0) {
      // more answers come soon: look again after a turn of the event loop,
      // with no hop over the waker. Not in the zone of the app.
      _ticking = true;
      Zone.root.createTimer(Duration.zero, _nextTick);
    } else {
      watch();
    }
  }

  // ---- the times ----

  static const int _never = 0x7fffffffffffffff;

  /// The next time that something is due. It can be over by then.
  int _due = _never;

  void dueAt(int at) {
    if (at >= _due) return;
    _due = at;
    _waker.due(at);
  }

  void _onDue() {
    _due = _never;
    now = Timeline.now;
    Set<_Pool> pools = <_Pool>{
      ..._pools.values,
      // a closed pool finishes its requests
      for (_Conn conn in conns.values) conn.pool,
    };
    int next = _never;
    for (_Pool pool in pools) {
      for (_Conn conn in pool.conns.toList()) {
        next = min(next, conn.expire());
      }
      while (pool.queue.isNotEmpty) {
        int at = pool.queue.first.at + pool.timeout;
        if (at > now) {
          next = min(next, at);
          break;
        }
        pool.queue.removeFirst().fail(pool.timedOut());
      }
    }
    if (next != _never) dueAt(next);
  }
}
