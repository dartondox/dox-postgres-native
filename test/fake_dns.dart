// Run by keeper_test in a process of its own: the keeper runs in this isolate,
// so the test can say the addresses of the host. Prints `ok`.
import 'dart:async';
import 'dart:ffi';
import 'dart:io';
import 'dart:typed_data';

import 'package:dox_io/pool.dart';
import 'package:dox_postgres_native/dox_postgres_native.dart';
import 'package:dox_postgres_native/src/pool.dart' show PgDriver;
import 'package:ffi/ffi.dart';

import 'fake_server.dart';

final InternetAddress one = InternetAddress('127.0.0.1');

/// a second address of this computer
final InternetAddress two = InternetAddress(
  Platform.isLinux ? '127.0.0.2' : '::1',
);

Future<void> main(List<String> args) async {
  const PgDriver driver = PgDriver();
  Keeper.run((calloc<Int64>().address, KeeperPort.variableOf(driver), driver));
  try {
    await (args.single == 'hole' ? hole() : failover()).timeout(
      const Duration(seconds: 30),
    );
  } on Object catch (e, stack) {
    stderr.writeln('$e\n$stack');
    exit(1);
  }
  print('ok');
  exit(0);
}

void check(bool good, String what) {
  if (!good) throw StateError(what);
}

void answer(Socket client, int number, int step, Uint8List b) =>
    client.add(step == 0 ? FakeServer.login : FakeServer.done);

PgNativePool open(int port, {Duration? age, required Duration timeout}) =>
    PgNativePool.open(
      host: 'db.test',
      port: port,
      user: 'u',
      database: 'd',
      maxConnections: 1,
      maxConnectionAge: age,
      requestTimeout: timeout,
    );

/// The first address drops all packets.
Future<void> hole() async {
  InternetAddress bad = one;
  int port = 0;
  if (Platform.isLinux) {
    // the queue of its connects is full
    port = (await RawServerSocket.bind(one, 0, backlog: 1)).port;
    while (!await _isDropped(one, port)) {}
  } else {
    // An address for examples, nobody has it. The other systems refuse a
    // connect to a full queue.
    bad = InternetAddress('192.0.2.1');
    if (!await _isDropped(bad, 5432)) return print('no such address here');
  }
  FakeServer good = await FakeServer.start(answer, host: two, port: port);
  Hosts.resolve = (_) async => <InternetAddress>[bad, two];
  PgNativePool pool = open(good.port, timeout: const Duration(seconds: 3));
  Stopwatch time = Stopwatch()..start();
  await pool.query('SELECT 1');
  int ms = time.elapsedMilliseconds;
  check(ms > 1200 && ms < 2500, 'half of the time, not $ms ms');
  check(good.connections == 1, 'the second address');
}

/// A connect to it gets no answer at all.
Future<bool> _isDropped(InternetAddress to, int port) async {
  Stopwatch time = Stopwatch()..start();
  try {
    await Socket.connect(to, port, timeout: const Duration(seconds: 1));
  } on SocketException {
    return time.elapsedMilliseconds > 900;
  }
  return false;
}

/// The name goes to another server, and the old one still works.
Future<void> failover() async {
  FakeServer old = await FakeServer.start(answer, host: one);
  FakeServer next = await FakeServer.start(answer, host: two, port: old.port);
  InternetAddress? now = one;
  int lookups = 0;
  Hosts.resolve = (_) async {
    lookups++;
    return <InternetAddress>[now ?? (throw const SocketException('no DNS'))];
  };
  PgNativePool pool = open(
    old.port,
    age: const Duration(milliseconds: 300),
    timeout: const Duration(seconds: 5),
  );
  // [idle]: the connection is free at the end of its time
  Future<void> run({required bool idle}) async {
    Stopwatch time = Stopwatch()..start();
    while (time.elapsedMilliseconds < 700) {
      await pool.query('SELECT 1');
      await Future<void>.delayed(Duration(milliseconds: idle ? 350 : 5));
    }
  }

  // The first query also starts the pool and compiles its code. That can take
  // longer than the age, so it is not in the time of the run.
  await pool.query('SELECT 1');
  await run(idle: false);
  check(old.connections >= 2 && next.connections == 0, 'the old server');
  now = two;
  await run(idle: false);
  int before = old.connections;
  int had = next.connections;
  check(next.connections >= 1, 'the new server');
  // with no DNS it stays there
  now = null;
  await run(idle: true);
  check(old.connections == before, 'not back to the old server');
  check(next.connections > had, 'new connections with no DNS');
  int all = old.connections + next.connections;
  check(lookups <= all, '$lookups lookups for $all connections');
}
