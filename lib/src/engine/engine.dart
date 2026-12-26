part of '../pool.dart';

/// What this isolate has of a pool: its connections and the requests that wait.
/// The keeper has the pool itself, and gives the slots.
final class _Pool {
  /// The pool [handle] of another isolate, until the keeper says its settings.
  _Pool(this.handle);

  /// Of the last open in this isolate, when [users] is not 0.
  int handle;

  /// the number that the keeper gave it, 0 before its answer
  int id = 0;

  /// The object that this isolate had for the same pool already: the keeper
  /// said that this one is no other.
  _Pool? same;

  // the settings, see [use]
  PoolSettings? settings;
  LoginConfig get config => settings!.config;

  /// the most connections of all isolates
  int max = 1;

  /// the longest wait of a request, in microseconds
  int timeout = const Duration(seconds: 300).inMicroseconds;

  /// The most time of a connection, and the most time that it can be free, in
  /// microseconds. 0: no limit.
  int maxAge = 0;
  int idle = 0;
  bool retires = false;

  /// null: plain text
  _Ssl? ssl;

  /// how many [PgNativePool.open] calls of this isolate use it
  int users = 0;
  bool closed = false;

  /// why it is closed
  Object refusal = PgException('the pool is closed');

  final List<_Conn> conns = <_Conn>[];

  /// the requests that no connection can take now
  final Queue<_Request> queue = Queue<_Request>();

  /// The slots that the keeper still owes, and see [Seat.stuck].
  int asked = 0;
  bool _stuck = false;

  /// The keeper had no slot for the last request. Now it gives each one that
  /// gets free, so nobody asks for more, see [_calm].
  bool full = false;

  /// The limits of the keeper, see [Seat]: only the first [keep] connections
  /// take new requests.
  int keep = Seat.noLimit;
  bool spare = false;

  /// [release] has something to do when a connection is free.
  bool tight = false;

  /// A connection that was not used for this long is spare, in microseconds. A
  /// pool that was idle for this long is [_calm].
  static const int _spareTime = 50000;

  /// in the list of pools that ask at the end of the batch
  bool asking = false;

  /// The closed handles that the keeper does not know of yet, see [leave].
  List<int> _leaving = <int>[];

  /// Another value after each schema change, for all isolates: see
  /// [_Conn._keyOf]. Set when the keeper knows the pool, so before the first
  /// connection.
  Pointer<Int64> schema = nullptr;

  /// Two isolates can do this at the same time. The word only needs a value that
  /// it never had.
  void schemaChanged() => schema.value = _Engine.instance.newId();

  void use(PoolSettings settings, _Ssl? ssl) {
    this.settings = settings;
    this.ssl = ssl;
    max = settings.max;
    timeout = settings.timeout;
    maxAge = settings.maxAge;
    idle = settings.idle;
    retires = maxAge != 0 || idle != 0;
  }

  /// The connection for a new request, or null when it must wait. This is
  /// the only place that picks one. [alone]: a transaction starts, or the
  /// request is a [_Solo] one: it can not share a connection.
  ///
  /// An idle one of the first [keep], else a new one while the keeper has slots
  /// (the request waits for it), else the one with the fewest requests.
  _Conn? pick(bool alone) {
    _Conn? best;
    int least = 0;
    int end = min(keep, conns.length);
    for (int i = 0; i < end; i++) {
      _Conn conn = conns[i];
      if (conn.tx != 0 || conn.alone) continue;
      int load = conn.load;
      if (load == 0 && conn.state == _Conn.ready) return conn;
      if (best == null || load < least) {
        best = conn;
        least = load;
      }
    }
    return alone || !full && conns.length < min(keep, max) ? null : best;
  }

  /// After a change of the connections, the slots or the queue: the requests
  /// that wait go on.
  void settle() {
    if (closed) {
      while (queue.isNotEmpty) {
        queue.removeFirst().fail(refusal);
      }
      for (_Conn conn in conns.toList()) {
        if (conn.load == 0 && conn.tx == 0) conn.close();
      }
      return;
    }
    while (queue.isNotEmpty) {
      _Request first = queue.first;
      _Conn? conn = pick(first.kind == _Request.isBegin || first is _Solo);
      if (conn == null) break;
      give(conn);
    }
    _Engine.instance.ask(this);
    if (_leaving.isNotEmpty) leave();
  }

  /// The next request goes to [conn].
  void give(_Conn conn) {
    _Request request = queue.removeFirst();
    if (request.kind == _Request.isBegin) {
      _Engine.instance.start(conn, request);
    }
    conn.add(request);
  }

  // [max] is the limit here
  static int _max(int a, int b) => a > b ? a : b;

  /// Tells the keeper what the queue wants, when that is not what it asked for.
  void askNow() {
    if (closed) return;
    int wanted = queue.isEmpty ? 0 : min(queue.length, max - conns.length);
    bool stuck = wanted > 0;
    int end = min(keep, conns.length);
    for (int i = 0; i < end && stuck; i++) {
      stuck = conns[i].tx != 0 || conns[i].alone;
    }
    if (wanted == 0) {
      // the others would give a connection for nothing
      if (asked == 0) return;
    } else {
      // Fewer than before are no news: the next slots find something to do.
      if (wanted <= asked && stuck == _stuck) return;
      wanted = _max(wanted, asked);
    }
    asked = wanted;
    _stuck = stuck;
    _Engine.instance.link.send(Say.want, <Object>[
      id,
      conns.length,
      wanted,
      stuck,
    ]);
  }

  /// New limits of the keeper.
  void limit(int keep, bool spare) {
    this.keep = keep;
    this.spare = spare;
    settle();
    release();
  }

  /// The keeper has no slot, see [full].
  void filled() {
    full = true;
    settle();
    release();
  }

  /// A slot came, or did not work.
  void got({required bool works}) {
    if (asked > 0) asked--;
    // the keeper does the same
    if (!works) full = false;
  }

  /// Gives the free connections that others need more: the last ones first, as
  /// the first ones take the new requests.
  void release() {
    tight = full || spare || keep < Seat.noLimit;
    if (closed || !tight) return;
    int now = _Engine.instance.now;
    int last = 0;
    bool busy = queue.isNotEmpty;
    for (int i = conns.length - 1; i >= 0; i--) {
      _Conn conn = conns[i];
      if (conn.load > 0) busy = true;
      last = _max(last, conn._last);
      if (!conn.isFree) continue;
      int unused = conn._last + _spareTime;
      if (conns.length > keep || spare && now >= unused) {
        conn.give();
      } else if (spare) {
        _Engine.instance.dueAt(unused);
      }
    }
    if (!full || busy) return;
    if (now < last + _spareTime) {
      _Engine.instance.dueAt(last + _spareTime);
    } else {
      calm();
    }
  }

  /// It has little to do: the slots that get free are for others.
  void calm() {
    if (!full) return;
    full = false;
    _Engine.instance.link.send(Say.calm, <Object>[id]);
  }

  /// One more connection would have nothing to do.
  bool get isCalm {
    if (queue.isNotEmpty) return false;
    for (_Conn conn in conns) {
      if (conn.load > 1) return false;
    }
    return true;
  }

  /// Tells the keeper of the closes. A request that came before a close still
  /// gets its new connection, so the close waits for the slots on the way.
  void leave([int? handle]) {
    if (handle != null) _leaving.add(handle);
    if (queue.isNotEmpty && !full && !closed) return;
    List<int> handles = _leaving;
    _leaving = <int>[];
    for (int handle in handles) {
      _Engine.instance.link.post(Say.close, <Object>[handle]);
    }
  }

  /// No request any more, only the running ones finish.
  void shut([Object? why]) {
    closed = true;
    asked = 0;
    if (why != null) refusal = why;
    settle();
  }

  /// This isolate has [known] for the same pool. No slot was asked for this
  /// one yet, so it has only requests.
  void merge(_Pool known) {
    same = known;
    known.users += users;
    for (_Request request in queue) {
      if (request is _Solo) request._pool = known;
      _Engine.instance.dueAt(request.at + known.timeout);
    }
    known.queue.addAll(queue);
    queue.clear();
    known._leaving.addAll(_leaving);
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

  late final _Link link = _Link(this);
  late final _Peers peers = _Peers(this);

  /// by handle
  final Map<int, _Pool> _pools = <int, _Pool>{};

  /// the ones that this isolate opened, by their settings
  final Map<String, _Pool> _byKey = <String, _Pool>{};

  /// the connections of the open transactions, by id
  final Map<int, _Conn> _txs = <int, _Conn>{};

  /// The high bits of the pool and transaction ids of this isolate: an id
  /// of another isolate must not hit one of this one.
  final int tag = 1 + Random.secure().nextInt(0x3fffffff);
  int _lastId = 0;

  /// A number that no isolate used before.
  int newId() => tag << 32 | (_lastId = (_lastId + 1) & 0xffffffff);

  bool owns(int id) => id >> 32 == tag;

  /// All connections read into this buffer. The rows are made from it before
  /// the next read, and nothing keeps a view of it.
  final Uint8List buffer = Uint8List(1 << 18);
  late final ByteData data = ByteData.sublistView(buffer);

  /// for the parameters of a request that waits
  final _ParamWriter _scratch = _ParamWriter();

  /// The time of the current batch or tick, on the clock of the waker.
  int now = 0;

  // ---- pools ----

  /// The pool of another isolate asks the keeper at its first request.
  _Pool find(int handle) => _pools[handle] ??= _Pool(handle);

  int open(PoolSettings settings) {
    String key = settings.key;
    _Pool? pool = _byKey[key];
    if (pool == null) {
      pool = _Pool(newId())..use(settings, _Ssl.of(settings));
      link.start();
      _byKey[key] = _pools[pool.handle] = pool;
      link.asked[pool.handle] = pool;
    }
    link.post(Say.open, <Object>[pool.handle, key]);
    pool.users++;
    return pool.handle;
  }

  void close(int handle, _Pool pool) {
    if (pool.closed) return;
    if (pool.users > 0 && handle == pool.handle && --pool.users == 0) {
      // the next open with these settings is another pool, or gets this one
      // with a new handle when other isolates have it
      _pools.remove(handle);
      _byKey.remove(pool.settings!.key);
    }
    pool.leave(handle);
  }

  /// The keeper knows [pool] by the number [id] now.
  void known(int handle, _Pool pool, int id, int schema) {
    _Pool? old = link.pools[id];
    if (old == null) {
      pool
        ..id = id
        ..schema = Pointer<Int64>.fromAddress(schema);
      link.pools[id] = old = pool;
    } else if (!identical(old, pool)) {
      pool.merge(old);
      if (identical(_pools[handle], pool)) _pools[handle] = old;
      String key = old.settings!.key;
      if (identical(_byKey[key], pool)) {
        _byKey[key] = old;
        old.handle = handle;
      }
    }
    old.settle();
  }

  /// [pool] is closed for all isolates.
  void drop(_Pool pool, [Object? why]) {
    _pools.removeWhere((int _, _Pool other) => identical(other, pool));
    _byKey.removeWhere((String _, _Pool other) => identical(other, pool));
    pool.shut(why);
  }

  /// the pools that ask for slots at the end of this batch
  final List<_Pool> _asking = <_Pool>[];

  /// What [pool] wants of the keeper can be another thing now.
  void ask(_Pool pool) {
    if (pool.queue.isEmpty && pool.asked == 0) return;
    if (pool.asking || pool.id == 0) return;
    pool.asking = true;
    _asking.add(pool);
    _flushLater();
  }

  /// Puts [request] in the queue of [pool]. False: it is refused.
  bool _wait(_Pool pool, _Request request) {
    if (pool.id == 0 && !link.asked.containsKey(pool.handle)) {
      try {
        link.join(pool);
      } on Object catch (e) {
        request.refuse(e);
        return false;
      }
    }
    pool.queue.add(request);
    ask(pool);
    return true;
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
      if (conn == null) return _elsewhere(pool, request, values, transaction);
    } else if (pool.closed) {
      return request.refuse(pool.refusal);
    } else if (pool.queue.isEmpty) {
      conn = pool.pick(request is _Solo);
    }
    if (conn != null && !conn.holds && request is! _Solo) {
      conn.write(request, values);
    } else {
      _encode(request, values);
      if (conn != null) {
        conn.add(request);
      } else if (!_wait(pool, request)) {
        return;
      }
    }
    _count(request, conn?.pool ?? pool);
  }

  /// The app can change its values while the request waits.
  void _encode(_Request request, List<Object?> values) {
    _scratch._reset();
    _scratch._tail(values, request.binary);
    request.tail = _scratch._out.sublist(0, _scratch._len);
  }

  void begin(_Pool pool, _Request request) {
    if (pool.closed) return request.refuse(pool.refusal);
    _Conn? conn = pool.queue.isEmpty ? pool.pick(true) : null;
    if (conn == null) {
      if (!_wait(pool, request)) return;
    } else {
      start(conn, request);
      conn.add(request);
    }
    _count(request, pool);
  }

  /// [conn] is for the transaction of [begin] now.
  void start(_Conn conn, _Request begin) {
    int id = newId();
    begin.tx = conn.tx = id;
    _txs[id] = conn;
  }

  /// Ends a transaction of this isolate or of another one. [pool]: of the call.
  void finish(_Pool pool, _Request request, int transaction) {
    if (_txs.containsKey(transaction)) return end(request, transaction);
    _elsewhere(pool, request, const <Object?>[], transaction);
  }

  void end(_Request request, int transaction) {
    _Conn conn = _txs[transaction]!;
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

  static PgException closedTx() => PgException('the transaction is closed');

  /// This isolate has no [transaction]: maybe another one has it.
  void _elsewhere(
    _Pool pool,
    _Request request,
    List<Object?> values,
    int transaction,
  ) {
    if (transaction == 0) {
      return request.refuse(PgException('no transaction to end'));
    }
    if (owns(transaction)) return request.refuse(closedTx());
    if (request is _Solo) {
      return request.refuse(
        PgException(
          'a stream or a query with a cancel token works only in the isolate '
          'that started the transaction',
        ),
      );
    }
    if (request.kind == _Request.isQuery) _encode(request, values);
    try {
      peers.send(request, transaction, pool);
    } on Object catch (e) {
      return request.refuse(e);
    }
    _count(request, pool);
  }

  // ---- send ----

  /// the connections with bytes to send
  final List<_Conn> _dirty = <_Conn>[];
  bool _flushQueued = false;

  /// Sends the buffer of [conn] at the end of this tick, or in a microtask.
  void touch(_Conn conn) {
    if (conn.dirty) return;
    conn.dirty = true;
    _dirty.add(conn);
    _flushLater();
  }

  void _flushLater() {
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
    for (_Pool pool in _asking) {
      pool
        ..asking = false
        ..askNow();
    }
    _asking.clear();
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
      ...link.pools.values,
      ...link.asked.values,
      // a closed pool finishes its requests
      for (_Conn conn in conns.values) conn.pool,
    };
    int next = peers.expire(now);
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
        if (pool.queue.isEmpty) pool.settle();
      }
      if (pool.tight) pool.release();
    }
    if (next != _never) dueAt(next);
  }
}
