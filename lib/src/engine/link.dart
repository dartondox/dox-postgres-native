part of '../pool.dart';

/// The way from this isolate to the keeper of the process and back. See
/// [Keeper] for what it does, and [Say] for the messages.
final class _Link {
  _Link(this._engine);

  final _Engine _engine;

  /// Does not keep the isolate alive: a request that waits does.
  late final RawReceivePort _port = RawReceivePort(_onMessage, 'dox_postgres')
    ..keepIsolateAlive = false;

  /// names this isolate at the keeper
  late final int _id = _port.sendPort.nativePort;

  /// the native port of the keeper, 0 before [start]
  int _keeper = 0;

  /// null before the answer of the keeper
  SendPort? _to;

  /// the keeper refused this isolate
  Object? _failure;

  /// how many messages it sent
  int sent = 0;

  /// the pools that wait for their first answer, by handle
  final Map<int, _Pool> asked = <int, _Pool>{};

  /// the pools by the number that the keeper gave them
  final Map<int, _Pool> pools = <int, _Pool>{};

  /// the connections by their slot
  final Map<int, _Conn> _slots = <int, _Conn>{};

  SendPort get port => _port.sendPort;

  /// Finds the keeper. Throws when that is not possible.
  void start() {
    Object? failure = _failure;
    if (failure != null) throw failure;
    if (_keeper != 0) return;
    // Windows: before the first use of a socket of another isolate
    c.startup();
    _keeper = KeeperPort.find(_driver);
    post(Say.hello, <Object>[_engine.tag, _port.sendPort]);
  }

  /// A message that can not wait for the answer of the keeper to the first
  /// one. It comes in the same order as those of [send].
  void post(int kind, List<Object> rest) {
    start();
    sent++;
    KeeperPort.post(_keeper, <Object>[kind, _id, ...rest]);
  }

  void send(int kind, List<Object> rest) {
    sent++;
    _to!.send(<Object>[kind, _id, ...rest]);
  }

  /// Asks for the settings of the pool of another isolate.
  void join(_Pool pool) {
    post(Say.join, <Object>[pool.handle]);
    asked[pool.handle] = pool;
  }

  /// [conn] is gone, see [_Conn._leaveSocket]. [stale]: the host can have
  /// another address. [young]: it was never ready. [running]: a request has no
  /// answer.
  void lost(
    _Conn conn, {
    required bool stale,
    required bool young,
    required bool running,
  }) {
    _slots.remove(conn.slot);
    // the keeper does the same, see [Say.full]
    if (young) conn.pool.full = false;
    send(Say.lost, <Object>[conn.slot, stale, young, running]);
  }

  /// The connection of [slot] is for others now. See [_Conn.give].
  void give(
    int slot,
    int last,
    bool secure,
    List<Object?> state,
    Uint8List fresh,
  ) {
    _slots.remove(slot);
    send(Say.give, <Object>[slot, last, secure, state, fresh]);
  }

  // ---- from the keeper ----

  void _onMessage(Object? message) {
    _engine.now = Timeline.now;
    switch (message) {
      case [Say.welcome, SendPort keeper]:
        _welcome(keeper);
      case [Say.refused]:
        _refused();
      case [Say.pool, int handle, int id, String key, int schema]
          when schema != 0:
        _Pool? pool = asked.remove(handle);
        if (pool != null) _answer(handle, pool, id, key, schema);
      case [Say.gone, int handle]:
        _Pool? pool = asked.remove(handle);
        if (pool != null) _engine.drop(pool);
      case [
        Say.grant,
        int id,
        int slot,
        int fd,
        String address,
        int ticket,
        int more,
      ]:
        _Conn? conn = _granted(pools[id], slot);
        conn?.dial(fd, address, ticket, more);
        _use(conn);
      case [
        Say.take,
        int id,
        int slot,
        int fd,
        String address,
        int ticket,
        Uint8List? cancelKey,
        int born,
        int last,
        List<Object?> state,
        int log,
        int length,
      ]:
        _Conn? conn = _granted(pools[id], slot, born, last);
        try {
          conn?.take(fd, address, ticket, cancelKey, state, log, length);
        } on Object {
          // never from this package, and then a new one is better
          conn?.close();
          conn?.pool.settle();
          return;
        }
        _use(conn);
      case [Say.dial, int slot, int fd, String address, int ticket, int more]:
        // null: it is lost already, and the keeper gets that message next
        _slots[slot]?.dial(fd, address, ticket, more);
      case [Say.failed, int id, int slot, String why]:
        _failed(pools[id], _slots.remove(slot), why);
      case [Say.full, int id]:
        pools[id]?.filled();
      case [Say.share, int id, int keep, bool spare] when keep >= 0:
        pools[id]?.limit(keep, spare);
      case [Say.found, int tag, SendPort port]:
        _engine.peers.found(tag, port);
      case [Say.left, int tag]:
        _engine.peers.left(tag);
      case [
            Say.run,
            SendPort from,
            int key,
            int transaction,
            int kind,
            Uint8List sql,
            Uint8List? binary,
            Uint8List? tail,
          ]
          when kind == _Request.isQuery && tail != null ||
              kind == _Request.isCommit ||
              kind == _Request.isRollback:
        _Relay relay = _Relay(from, key, kind, ParsedSql.bytes(sql))
          ..binary = binary
          ..tail = tail;
        _engine.peers.run(relay, transaction);
      case [
        Say.done,
        int key,
        Uint8List? head,
        Uint8List rows,
        Uint8List? failure,
        String? error,
      ]:
        _engine.peers.done(key, head, rows, failure, error);
      case [Say.shut, int id]:
        _Pool? pool = pools.remove(id);
        if (pool != null) _engine.drop(pool);
    }
  }

  void _welcome(SendPort keeper) {
    _to = keeper;
    Isolate.current.addOnExitListener(
      keeper,
      response: <Object>[Say.exit, _id],
    );
    // The VM handles both in this order. A direct message could come from an
    // isolate that is killed before its listener is there: then nobody would
    // take its sockets back.
    sent++;
    Isolate.current.ping(keeper, response: <Object>[Say.ready, _id]);
  }

  void _refused() {
    Object failure = _failure = StateError(
      'dox_postgres_native: two isolates have the same id, start this one again',
    );
    List<_Pool> all = <_Pool>[...asked.values, ...pools.values];
    asked.clear();
    pools.clear();
    for (_Pool pool in all) {
      _engine.drop(pool, failure);
    }
  }

  void _answer(int handle, _Pool pool, int id, String key, int schema) {
    // the pool of another isolate, with no settings yet
    if (pool.settings == null && !pools.containsKey(id)) {
      pool.use(PgSettings.parse(key));
      for (_Request request in pool.queue) {
        _engine.dueAt(request.at + pool.timeout);
      }
    }
    _engine.known(handle, pool, id, schema);
  }

  /// The connection for a slot of the keeper. A taken one has [born].
  _Conn? _granted(_Pool? pool, int slot, [int? born, int last = 0]) {
    if (pool == null) {
      // not after a [Say.shut], but a socket must never be lost
      send(Say.lost, <Object>[slot, false, false, false]);
      return null;
    }
    pool.got(works: true);
    _Conn conn = _slots[slot] = born == null
        ? _Conn(pool, slot)
        : _Conn.taken(pool, slot, born, last);
    pool.conns.add(conn);
    return conn;
  }

  /// At most this many requests share one turn on a connection, see [_use].
  static const int _turn = 16;

  void _use(_Conn? conn) {
    if (conn == null) return;
    _Pool pool = conn.pool;
    if (pool.isCalm) pool.calm();
    // Also over the limits: the slot is for this request.
    if (pool.queue.isNotEmpty) pool.give(conn);
    if (pool.keep == 0) {
      // More isolates than connections: it must give this one back soon. Each
      // turn costs messages, so some plain queries go together.
      for (int i = 1; i < _turn && pool.queue.isNotEmpty; i++) {
        _Request next = pool.queue.first;
        if (conn.tx != 0 || conn.alone) break;
        if (next.kind == _Request.isBegin || next is _Solo) break;
        pool.give(conn);
      }
    }
    pool.settle();
    if (pool.tight) pool.release();
  }

  /// No address of the host works. [conn]: null when it had none.
  void _failed(_Pool? pool, _Conn? conn, String why) {
    if (conn != null) {
      // the keeper took its slot
      conn.slot = 0;
      conn.pool.full = false;
      return conn.lost(PgException(why));
    }
    if (pool == null) return;
    pool.got(works: false);
    if (pool.queue.isNotEmpty) {
      pool.queue.removeFirst().fail(PgException(why));
    }
    pool.settle();
  }
}
