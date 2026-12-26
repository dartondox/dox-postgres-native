/// The keeper: one isolate of the process that has the ledger of all pools.
///
/// It gives the slots (the right to have one connection), looks up the hosts,
/// and makes and closes each socket. The engine of an isolate (a link) only
/// borrows a socket, so an isolate that is killed leaks none and closes none
/// two times. Queries never go through the keeper.
///
/// All messages are lists of ints, bools, strings, `Uint8List` and `SendPort`:
/// only these can go between isolate groups.
library;

import 'dart:async';
import 'dart:collection';
import 'dart:convert';
import 'dart:ffi';
import 'dart:io' show InternetAddress, InternetAddressType, pid, sleep;
import 'dart:isolate';
import 'dart:math';
import 'dart:typed_data';

import 'package:dox_io/libc.dart' as c;
import 'package:dox_postgres_native/src/engine/login.dart';
import 'package:ffi/ffi.dart';

/// The first item of each message. A change here needs a new number in
/// [KeeperPort.variable]: two versions of the package can be in one process.
abstract final class Say {
  // ---- from a link. The second item is always its id. ----

  /// tag, port of the link
  static const int hello = 1;

  /// The exit listener of the link is in place.
  static const int ready = 2;

  /// from the VM: the isolate ended
  static const int exit = 3;

  /// handle, settings
  static const int open = 4;

  /// handle: gives back one [open] of it
  static const int close = 5;

  /// handle: wants to use the pool of another isolate
  static const int join = 6;

  /// pool, how many slots more
  static const int want = 7;

  /// slot, why: the connect failed. true: the same address again.
  static const int redial = 8;

  /// slot: the connection ended. true: look up the host again.
  static const int lost = 9;

  // ---- to a link ----

  /// port of the keeper
  static const int welcome = 20;

  /// another link has its tag
  static const int refused = 21;

  /// handle, pool, settings: the answer to [open] and [join]
  static const int pool = 22;

  /// handle: the answer to [join] for a pool that is closed
  static const int gone = 23;

  /// pool, slot, socket, address: a new connection
  static const int grant = 24;

  /// slot, socket, address: the answer to [redial]
  static const int dial = 25;

  /// pool, slot, why: no address of the host works. The slot is gone.
  static const int failed = 26;

  /// pool: no slot is free for the rest of a [want], which stays
  static const int full = 27;

  /// pool: closed for all
  static const int shut = 28;
}

/// All that makes a pool. The same settings share one pool.
final class PoolSettings {
  PoolSettings(
    this.config, {
    required this.max,
    required this.timeout,
    required this.maxAge,
    required this.idle,
    required this.sslMode,
    required this.rootCert,
  });

  final LoginConfig config;

  /// the most connections, at least 1
  final int max;

  /// In microseconds, see `PgNativePool.open`. 0 for [maxAge] and [idle]: no
  /// limit.
  final int timeout;
  final int maxAge;
  final int idle;
  final String sslMode;
  final String rootCert;

  /// All of it as JSON, so it is also the form that goes to other isolates. It
  /// has no zero byte, which would end a string of [KeeperPort.post].
  late final String key = jsonEncode(<Object?>[
    config.host,
    config.port,
    config.user,
    config.password,
    config.database,
    config.options,
    config.applicationName,
    max,
    timeout,
    maxAge,
    idle,
    sslMode,
    rootCert,
  ]);

  static PoolSettings parse(String key) => switch (jsonDecode(key)) {
    [
      String host,
      int port,
      String user,
      String password,
      String database,
      String options,
      String? applicationName,
      int max,
      int timeout,
      int maxAge,
      int idle,
      String sslMode,
      String rootCert,
    ]
        when max > 0 && timeout > 0 && maxAge >= 0 && idle >= 0 =>
      PoolSettings(
        LoginConfig(
          host: host,
          port: port,
          user: user,
          password: password,
          database: database,
          options: options,
          applicationName: applicationName,
        ),
        max: max,
        timeout: timeout,
        maxAge: maxAge,
        idle: idle,
        sslMode: sslMode,
        rootCert: rootCert,
      ),
    _ => throw const FormatException('bad settings of a pool'),
  };
}

/// Finds the keeper of the process, with no wait for the event loop:
/// `PgNativePool.open` is synchronous.
///
/// The native port of the keeper is in an environment variable (Windows: in
/// shared memory), as isolate groups share no Dart memory.
abstract final class KeeperPort {
  /// The number is the version of the messages.
  static const String variable = 'DOX_PG1_KEEPER';

  static const Duration _startTime = Duration(seconds: 10);

  /// The native port of the keeper. Starts one when there is none. [name]:
  /// another one only in tests.
  static int find([String name = variable]) {
    for (int n = 0; ; n++) {
      int port = _read(name, n);
      if (port == 0) return _start(name);
      if (post(port, 0)) return port;
      // that keeper is dead: the next one has the next number
    }
  }

  static int _start(String name) {
    // Not freed when this isolate dies in here: the keeper writes to it later.
    Pointer<Int64> word = calloc<Int64>();
    Isolate.spawn(
      Keeper._run,
      (word.address, name),
      errorsAreFatal: false,
      debugName: 'dox_postgres pool',
    ).ignore();
    Stopwatch time = Stopwatch()..start();
    while (word.value == 0) {
      if (time.elapsed > _startTime) {
        throw StateError('dox_postgres_native: the pool isolate did not start');
      }
      sleep(const Duration(microseconds: 100));
    }
    int port = word.value;
    calloc.free(word);
    return port;
  }

  // the pid: a child process gets a copy of the environment
  static String _nameOf(String name, int n) =>
      c.isWindows ? 'Local\\${name}_${pid}_$n' : '${name}_${pid}_$n';

  /// 0: there is none. -1: not a port.
  static int _read(String name, int n) {
    String key = _nameOf(name, n);
    if (c.isWindows) {
      Pointer<IntPtr> word = c.sharedWord(key);
      return word == nullptr ? 0 : word.value;
    }
    return using((Arena arena) {
      Pointer<Uint8> value = c.getenv(
        key.toNativeUtf8(allocator: arena).cast(),
      );
      if (value == nullptr) return 0;
      return int.tryParse(value.cast<Utf8>().toDartString()) ?? -1;
    });
  }

  /// Makes [port] number [n] when there is none. Gives the one that is there.
  static int publish(String name, int n, int port) {
    String key = _nameOf(name, n);
    if (c.isWindows) {
      // The keeper does this, which nobody kills: a killed isolate could leave
      // the mutex to the next one on its thread.
      int mutex = c.lock('Local\\${name}_${pid}_lock');
      try {
        Pointer<IntPtr> word = c.sharedWord(key);
        if (word == nullptr) throw StateError('dox_postgres_native: no memory');
        if (word.value == 0) word.value = port;
        return word.value;
      } finally {
        c.unlock(mutex);
      }
    }
    using((Arena arena) {
      // no overwrite: the first one wins
      c.setenv(
        key.toNativeUtf8(allocator: arena).cast(),
        '$port'.toNativeUtf8(allocator: arena).cast(),
        0,
      );
    });
    return _read(name, n);
  }

  static final int Function(int, Pointer<Void>) _post = NativeApi.postCObject
      .cast<NativeFunction<Int8 Function(Int64, Pointer<Void>)>>()
      .asFunction();

  /// Sends [message] (an int, a string, a [SendPort], or a list of them) to a
  /// native port. False: the port is closed.
  static bool post(int port, Object message) => using((Arena arena) {
    Pointer<_CObject> object = arena<_CObject>();
    _fill(object, message, arena);
    return _post(port, object.cast()) != 0;
  });

  static void _fill(Pointer<_CObject> to, Object? value, Arena arena) {
    _CObject object = to.ref;
    switch (value) {
      case int():
        object
          ..type = 3
          ..a = value;
      case String():
        object
          ..type = 5
          ..a = value.toNativeUtf8(allocator: arena).address;
      case List<Object?>():
        Pointer<Pointer<_CObject>> items = arena<Pointer<_CObject>>(
          value.length,
        );
        for (int i = 0; i < value.length; i++) {
          items[i] = arena<_CObject>();
          _fill(items[i], value[i], arena);
        }
        object
          ..type = 6
          ..a = value.length
          ..b = items.address;
      case SendPort():
        object
          ..type = 9
          ..a = value.nativePort
          ..b = 0;
      default:
        throw ArgumentError.value(value);
    }
  }
}

/// `Dart_CObject` of a 64-bit system: a type, and a union of up to 40 bytes.
final class _CObject extends Struct {
  @Int32()
  external int type;
  @Int64()
  external int a;
  @Int64()
  external int b;
  @Array(3)
  external Array<Int64> rest;
}

/// An isolate that uses pools.
final class _Link {
  _Link(this.id, this.tag, this.port);

  /// the native port of [port]
  final int id;

  /// the high bits of its handles
  final int tag;
  final SendPort port;

  /// The VM will say when it ends. It gets no socket before that.
  // ponytail: one that dies before stays in the ledger, with no socket. That
  // is the time of one message after its first open.
  bool ready = false;

  final Map<int, _Slot> slots = <int, _Slot>{};
}

/// The right to have one connection, and its socket.
final class _Slot {
  _Slot(this.id, this.pool, this.link);

  /// Never used again, unlike the number of a socket.
  final int id;
  final _Pool pool;
  final _Link link;
  List<InternetAddress> addresses = const <InternetAddress>[];

  /// the next address
  int at = 0;
  int fd = -1;
  bool gone = false;
}

/// A link at a pool.
final class _Seat {
  _Seat(this.link);

  final _Link link;

  /// the slots that it still waits for
  int wanted = 0;

  /// It got a [Say.full] for them.
  bool told = false;
}

final class _Pool {
  _Pool(this.id, this.settings);

  final int id;
  final PoolSettings settings;

  /// the opens with no close
  int refs = 0;

  /// how many slots are given
  int open = 0;
  bool closed = false;

  /// by the id of the link
  final Map<int, _Seat> seats = <int, _Seat>{};

  /// the seats that want a slot, the next one first
  final Queue<_Seat> waiting = Queue<_Seat>();

  /// The lookup of the host. Null before the first one, and after a connect
  /// that failed: the address can be another one now.
  Future<List<InternetAddress>>? addresses;
}

/// What one isolate opened under one handle.
final class _Handle {
  _Handle(this.pool, this.owner);

  final _Pool pool;

  /// the id of its link
  final int owner;
  int refs = 0;
}

/// See the top of this file. No app code has a reference to its isolate, so
/// nobody kills it, and it does not keep the process alive.
final class Keeper {
  Keeper._();

  /// The longest wait for a lookup.
  static const Duration _lookupTime = Duration(seconds: 15);

  final RawReceivePort _port = RawReceivePort();
  final Map<int, _Link> _links = <int, _Link>{};

  /// the open pools
  final Map<int, _Pool> _pools = <int, _Pool>{};
  final Map<String, _Pool> _byKey = <String, _Pool>{};
  final Map<int, _Handle> _handles = <int, _Handle>{};
  int _lastPool = 0;
  int _lastSlot = 0;

  static void _run((int, String) start) {
    Keeper keeper = Keeper._();
    int port = keeper._port.sendPort.nativePort;
    int found = 0;
    for (int n = 0; found == 0; n++) {
      int first = KeeperPort.publish(start.$2, n, port);
      if (first == port || KeeperPort.post(first, 0)) found = first;
    }
    keeper._port.handler = keeper._onMessage;
    // another one was faster
    if (found != port) keeper._port.close();
    Pointer<Int64>.fromAddress(start.$1).value = found;
  }

  /// A message of another form does nothing.
  void _onMessage(Object? message) {
    switch (message) {
      case [Say.hello, int id, int tag, SendPort port]:
        _hello(_Link(id, tag, port));
      case [Say.open, int id, int handle, String key]:
        _Link? link = _links[id];
        if (link != null) _open(link, handle, key);
      case [Say.close, int id, int handle]:
        if (_links.containsKey(id)) _close(handle);
      case [Say.ready, int id]:
        _Link? link = _links[id];
        if (link != null) _ready(link);
      case [Say.exit, int id]:
        _Link? link = _links[id];
        if (link != null) _end(link);
      case [Say.join, int id, int handle]:
        _Link? link = _links[id];
        if (link != null) _join(link, handle);
      case [Say.want, int id, int pool, int count] when count > 0:
        _Pool? wanted = _pools[pool];
        _Seat? seat = wanted?.seats[id];
        if (seat != null) _want(wanted!, seat, count);
      case [Say.redial, int id, int slot, String why, bool same]:
        _Slot? known = _links[id]?.slots[slot];
        if (known != null) _redial(known, why, same);
      case [Say.lost, int id, int slot, bool stale]:
        _Slot? known = _links[id]?.slots[slot];
        if (known == null) return;
        if (stale) known.pool.addresses = null;
        _free(known);
    }
  }

  // ---- links ----

  void _hello(_Link link) {
    // Two links with one tag would make the same handles.
    for (_Link other in _links.values) {
      if (other.tag == link.tag) return link.port.send(_refused);
    }
    _links[link.id] = link;
    link.port.send(<Object>[Say.welcome, _port.sendPort]);
  }

  static const List<Object> _refused = <Object>[Say.refused];

  void _ready(_Link link) {
    link.ready = true;
    for (_Pool pool in _pools.values.toList()) {
      _Seat? seat = pool.seats[link.id];
      if (seat != null && seat.wanted > 0) {
        pool.waiting.add(seat);
        _serve(pool);
      }
    }
  }

  /// The isolate of [link] ended: nobody uses its sockets any more.
  void _end(_Link link) {
    _links.remove(link.id);
    for (_Pool pool in _pools.values) {
      _Seat? seat = pool.seats.remove(link.id);
      if (seat != null) pool.waiting.remove(seat);
    }
    for (_Slot slot in link.slots.values.toList()) {
      _free(slot);
    }
  }

  // ---- pools ----

  void _open(_Link link, int handle, String key) {
    _Handle? known = _handles[handle];
    if (known != null && known.owner != link.id) {
      // A dead isolate had the same tag, and its pool is still open. The link
      // gives its sockets back itself.
      return link.port.send(_refused);
    }
    if (known == null) {
      _Pool? pool = _byKey[key];
      if (pool == null) {
        pool = _byKey[key] = _Pool(++_lastPool, PoolSettings.parse(key));
        _pools[pool.id] = pool;
      }
      known = _handles[handle] = _Handle(pool, link.id);
      _sit(link, handle, pool);
    }
    known.refs++;
    known.pool.refs++;
  }

  void _join(_Link link, int handle) {
    _Pool? pool = _handles[handle]?.pool;
    if (pool == null) return link.port.send(<Object>[Say.gone, handle]);
    _sit(link, handle, pool);
  }

  void _sit(_Link link, int handle, _Pool pool) {
    pool.seats[link.id] ??= _Seat(link);
    link.port.send(<Object>[Say.pool, handle, pool.id, pool.settings.key]);
  }

  void _close(int handle) {
    _Handle? known = _handles[handle];
    if (known == null) return;
    if (--known.refs == 0) _handles.remove(handle);
    _Pool pool = known.pool;
    if (--pool.refs > 0) return;
    pool.closed = true;
    _pools.remove(pool.id);
    _byKey.remove(pool.settings.key);
    pool.waiting.clear();
    for (_Seat seat in pool.seats.values) {
      seat.link.port.send(<Object>[Say.shut, pool.id]);
    }
    pool.seats.clear();
  }

  // ---- slots ----

  void _want(_Pool pool, _Seat seat, int count) {
    bool waits = seat.wanted > 0;
    seat.wanted = min(seat.wanted + count, pool.settings.max);
    if (!seat.link.ready) return;
    if (!waits) pool.waiting.add(seat);
    _serve(pool);
  }

  /// Gives the free slots, one at a time to each link that waits.
  void _serve(_Pool pool) {
    Queue<_Seat> waiting = pool.waiting;
    while (waiting.isNotEmpty && pool.open < pool.settings.max) {
      _Seat seat = waiting.removeFirst();
      if (--seat.wanted > 0) {
        waiting.add(seat);
      } else {
        seat.told = false;
      }
      _Link link = seat.link;
      _Slot slot = _Slot(++_lastSlot, pool, link);
      pool.open++;
      link.slots[slot.id] = slot;
      _start(slot);
    }
    for (_Seat seat in waiting) {
      if (seat.told) continue;
      seat.told = true;
      seat.link.port.send(<Object>[Say.full, pool.id]);
    }
  }

  /// The end of a slot. The socket closes before another link gets the slot.
  void _free(_Slot slot) {
    if (slot.gone) return;
    slot.gone = true;
    _closeSocket(slot);
    slot.link.slots.remove(slot.id);
    slot.pool.open--;
    _serve(slot.pool);
  }

  void _closeSocket(_Slot slot) {
    if (slot.fd < 0) return;
    c.closeSocket(slot.fd);
    slot.fd = -1;
  }

  // ---- sockets ----

  Future<void> _start(_Slot slot) async {
    _Pool pool = slot.pool;
    String why = 'no address';
    try {
      slot.addresses = await (pool.addresses ??= _lookup(pool.settings.config));
    } on TimeoutException {
      why = 'connection timed out';
    } on Object catch (e) {
      why = '$e';
    }
    if (slot.gone) return;
    // The pool closed during the lookup: its requests failed.
    if (pool.closed) return _free(slot);
    _dial(slot, why, true);
  }

  static Future<List<InternetAddress>> _lookup(LoginConfig config) async {
    String host = config.host;
    if (host.startsWith('/')) {
      if (c.isWindows) {
        throw UnsupportedError('Unix sockets do not work on this platform');
      }
      return <InternetAddress>[
        InternetAddress(
          '$host/.s.PGSQL.${config.port}',
          type: InternetAddressType.unix,
        ),
      ];
    }
    InternetAddress? address = InternetAddress.tryParse(host);
    return address != null
        ? <InternetAddress>[address]
        : await InternetAddress.lookup(host).timeout(_lookupTime);
  }

  void _redial(_Slot slot, String why, bool same) {
    _closeSocket(slot);
    if (same && slot.at > 0) slot.at--;
    _dial(slot, why, false);
  }

  /// Starts a connect to the next address, and lends the socket to the link,
  /// which waits for the end of the connect. [why]: what the last one said.
  void _dial(_Slot slot, String why, bool first) {
    _Pool pool = slot.pool;
    int port = pool.settings.config.port;
    while (slot.at < slot.addresses.length) {
      InternetAddress address = slot.addresses[slot.at++];
      bool unix = address.type == InternetAddressType.unix;
      int fd = unix
          ? c.streamSocket(c.afUnix)
          : c.dialSocket(address.rawAddress);
      if (fd < 0) {
        why = c.errorText(c.callError());
        continue;
      }
      slot.fd = fd;
      if (unix) {
        int error = c.connectTo(fd, _unixName(address.address));
        if (error != 0) {
          why = c.errorText(error);
          _closeSocket(slot);
          continue;
        }
      } else if (!c.connect(fd, address.rawAddress, port)) {
        why = 'can not connect to ${address.address}';
        _closeSocket(slot);
        continue;
      }
      Object to = unix ? address.address : address.rawAddress;
      return slot.link.port.send(
        first
            ? <Object>[Say.grant, pool.id, slot.id, fd, to]
            : <Object>[Say.dial, slot.id, fd, to],
      );
    }
    // the name can have another address by now
    pool.addresses = null;
    slot.link.port.send(<Object>[Say.failed, pool.id, slot.id, why]);
    _free(slot);
  }

  /// The `struct sockaddr_un` of [path]. The OS says when it is too long.
  static Uint8List _unixName(String path) {
    Uint8List bytes = utf8.encode(path);
    Uint8List out = Uint8List(bytes.length + 3)..setAll(2, bytes);
    c.setFamily(ByteData.sublistView(out), c.afUnix, min(out.length, 255));
    return out;
  }
}
