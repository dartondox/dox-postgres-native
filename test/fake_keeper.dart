// Run by keeper_test in a process of its own, as a process has one keeper. The
// first connection that this keeper lends does not work. Prints `ok` when the
// request then asks for another one.
import 'dart:ffi';
import 'dart:io';
import 'dart:isolate';
import 'dart:typed_data';

import 'package:dox_io/pool.dart';
import 'package:dox_postgres_native/dox_postgres_native.dart';
import 'package:dox_postgres_native/src/pool.dart' show PgDriver;
import 'package:ffi/ffi.dart';

Future<void> main() async {
  ReceivePort port = ReceivePort();
  String name = KeeperPort.variableOf(const PgDriver());
  KeeperPort.publish(name, 0, port.sendPort.nativePort);
  PgNativePool pool = PgNativePool.open(
    host: '127.0.0.1',
    port: 1,
    user: 'u',
    database: 'd',
    sslMode: 'require',
  );
  pool.query('SELECT 1').ignore();
  SendPort? link;
  bool lost = false;
  await for (Object? message in port.timeout(
    const Duration(seconds: 5),
    onTimeout: (_) => exit(1),
  )) {
    switch (message) {
      case [Say.hello, int _, int _, SendPort to]:
        link = to..send(<Object>[Say.welcome, port.sendPort]);
      case [Say.open, int _, int handle, String key]:
        link!.send(<Object>[Say.pool, handle, 1, key, calloc<Int64>().address]);
      case [Say.want, ...] when lost:
        print('ok');
        exit(0);
      case [Say.want, ...]:
        // no TLS object has this ticket
        link!.send(<Object?>[
          ...<Object?>[Say.take, 1, 7, 1 << 20, '127.0.0.1', 12345, null],
          ...takeState,
        ]);
      case [Say.lost, int _, 7, ...]:
        lost = true;
    }
  }
}

final List<Object?> takeState = <Object?>[
  0,
  0,
  <Object?>[0, 0, 0, Uint8List(0)],
  0,
  0,
];
