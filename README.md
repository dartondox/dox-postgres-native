# dox_postgres_native

Postgres client in pure Dart, on the sockets of `dox_io`. It is the default Postgres driver of the Dox ORM.

[![pub package](https://img.shields.io/pub/v/dox_postgres_native.svg)](https://pub.dev/packages/dox_postgres_native)
[![license: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/dartondox/dox-postgres-native/blob/main/LICENSE)

Part of [Dox](https://dartondox.dev), a web backend framework for Dart.
Source code: [github.com/dartondox/dox-postgres-native](https://github.com/dartondox/dox-postgres-native).

## Install

You usually do not add this package. `dox_orm` depends on it and uses it by default.
Add it only to use the pool without the ORM:

```bash
dart pub add dox_postgres_native
```

To see what is ready and what may still change, read [Status and roadmap](https://dartondox.dev/latest/concepts/status-and-roadmap/).

## How it works

- All the code of the driver is Dart. The sockets are those of the `dox_io` package, which calls the operating system through `dart:ffi`.
- The driver has no native library of its own, and no build hook. You do not need Rust or a C compiler.
- The Postgres work of each isolate runs on the thread of that isolate. There is no extra runtime thread, and no thread hop per query.
- Queries are pipelined: many queries go out on one connection without waiting for each answer.
- Isolates that open the same settings share one pool. `maxConnections` is the limit for the whole process. An idle connection moves to an isolate that waits for one.
- One isolate of the process, the keeper, opens and closes the sockets. Thus an isolate that stops leaves no open socket.
- Your models and queries stay in Dart. You do not change any config.
- It does not use the Dart `postgres` package. It has its own `@name` parser and value encoder.
- Server errors are `PgServerException`, other errors are `PgException`.

## Use it

```dart
import 'package:dox_postgres_native/dox_postgres_native.dart';

void main() async {
  PgNativePool pool = PgNativePool.open(
    host: 'localhost',
    user: 'postgres',
    password: 'postgres',
    database: 'postgres',
  );
  PgNativeResult result = await pool.query(
    'SELECT id, name FROM users WHERE id = @id',
    parameters: <String, dynamic>{'id': 1},
  );
  print(result.rows); // [{id: 1, name: Ada}]
}
```

Or from a url:

```dart
PgNativePool pool = PgNativePool.fromUrl(
  'postgres://user:password@db.example.com:5432/app?sslmode=verify-full',
);
```

## Pool settings

All are optional. The defaults keep connections open and wait up to 300 s.

```dart
PgNativePool pool = PgNativePool.open(
  host: 'localhost',
  user: 'postgres',
  password: 'postgres',
  database: 'postgres',
  requestTimeout: const Duration(seconds: 30),
  maxConnectionAge: const Duration(minutes: 30),
  idleTimeout: const Duration(minutes: 5),
);
```

- `requestTimeout` (default 300 s): the longest wait for one request (a free connection, the start of a connection and the query). Over it, the request fails with a `PgException` that says `timeout`. A CancelRequest stops the query on the server, and its connection is closed. A transaction with no request for this long is rolled back.
- `maxConnectionAge` (default: no limit): a connection older than this is closed when it is next free. It is never closed while a query or a transaction uses it. Once it is too old it takes no new query, so it is free soon also under steady load. A new one opens when it is needed. Useful behind a load balancer, or to follow a DNS change after a failover: the driver looks up the host name again for the new connection.
- `idleTimeout` (default: kept): a free connection that is not used for this long is closed. A new one opens when it is needed.

TCP keepalive is on for each connection, with no setting. After 60 s with no data, the operating system sends a probe each 10 s. After 6 probes with no answer, the connection ends. Thus the driver finds a server that stopped without a message, also when no request waits. Unix sockets have no keepalive.

`fromUrl` takes the same three. Isolates share one pool only when all settings are the same.

## Cancel a query

```dart
PgCancelToken token = PgCancelToken();
Future<PgNativeResult> slow = pool.query('SELECT pg_sleep(60)', cancelToken: token);
token.cancel();
try {
  await slow;
} on PgQueryCancelledException {
  print('stopped');
}
```

- Cancel before the query starts: it does not run.
- Cancel while it runs: the driver sends a Postgres CancelRequest for it, and the future fails with `PgQueryCancelledException`.
- Cancel after it ended: nothing happens. You keep the result.
- A query with a token gets a connection for itself, so the cancel can not stop another query. In a transaction, it is not pipelined: it waits for the queries before it, and the ones after it wait for it.
- In a transaction, a cancelled query is an error, so Postgres aborts the transaction. Roll it back.
- One token can stop many queries. Use it in the isolate that made it.
- A token also works in a transaction that another isolate started.
- The CancelRequest goes in plain text on a new connection, like libpq before Postgres 17.

## Faster rows

`queryRows` and `streamRows` are `query` and `stream` with faster rows. Use them when your code reads each row one time, for example to make an object from it. The Dox ORM makes its models with them. They are extension methods, and they do not call `query` or `stream`.

```dart
PgNativeRows result = await pool.queryRows('SELECT id, name FROM users');
for (PgNativeRow row in result.rows) {
  print(row['name']);
}
```

- A `PgNativeRow` is a `Map<String, dynamic>`. All rows of a query share one column index, so a row is faster to make and smaller than a plain map.
- It acts like a normal map. You can change it, and the other rows do not change.
- It is not a `LinkedHashMap`, so Dart cannot send it to an isolate of another isolate group (`Isolate.spawnUri`). `Map.of(row)` gives a plain map. The rows of `query` and `stream` are plain maps.

## Stream rows

For a big result, `stream` gives the rows in chunks. Each chunk is a `PgNativeResult` with up to `chunkSize` rows (default 1000).

```dart
await for (PgNativeResult chunk in pool.stream(
  'SELECT * FROM events WHERE day = @day',
  parameters: <String, dynamic>{'day': '2026-01-01'},
  chunkSize: 500,
)) {
  for (Map<String, dynamic> row in chunk.rows) {
    // ...
  }
}
```

- The query runs on a server-side portal. The driver asks the server for the next chunk only when your listener is ready for it. So only about two chunks are in memory, also for millions of rows.
- The query starts when you listen. Stop listening (eg. `break` in `await for`, or `.first`) to stop it. Its connection is free again. In a transaction, the stream then ends after the chunk that runs now, with no CancelRequest, so the next query of the transaction is safe.
- `cancelToken` stops it too. Then the stream fails with `PgQueryCancelledException`.
- An error (eg. a `PgServerException`) comes as a stream error, then the stream ends. A plan that is out of date after an `ALTER TABLE` is prepared again and sent once more, like `query`, when no chunk came yet.
- It holds one connection until it ends. A paused listener that waits longer than `requestTimeout` fails the stream with a timeout.
- It works in a transaction (`transaction: tx`). Other queries of that transaction wait until the stream ends. The transaction can be of another isolate. Then each chunk goes through that isolate.

## Parameter values

`null`, `bool`, `int`, `double`, `String`, `DateTime`, `Duration` (an interval), `Uint8List` (bytea), `Map` (json) and `List` (an array, eg. for `int4[]`).
Another type throws `ArgumentError`. So does a map that misses an `@name` of the SQL, or has a name the SQL does not use.

All values but `Uint8List` go as text without a type, so the server picks the type.
Add a cast when it can not, eg. `@id::int8` or `@id:int8`.
For a json column, a `List` is an array, not json: send `jsonEncode(list)`.

## Errors

```dart
try {
  await pool.query('INSERT INTO users (email) VALUES (@e)', parameters: {'e': e});
} on PgServerException catch (error) {
  if (error.code == '23505') print('taken: ${error.constraint}');
}
```

- `PgServerException`: the server said no. It has `code` (SQLSTATE), `severity`, `message`, and `detail`, `hint`, `schema`, `table`, `column`, `constraint` when the server sends them.
- `PgException`: everything else, eg. no connection, a TLS error, a timeout.
- `PgQueryCancelledException` (a `PgException`): the query was stopped with a `PgCancelToken`.

## TLS

`sslMode` of `PgNativePool.open` (or `sslmode` in the url):

- `disable` (the default): no TLS.
- `prefer`: TLS when the server has it, no certificate check.
- `require`: TLS, no certificate check.
- `verify-ca`: TLS, and the certificate chain is checked. With `sslRootCert`, the host name is not checked. Without `sslRootCert`, the host name is checked too, as for `verify-full`.
- `verify-full`: TLS, and the certificate and the host name are checked.

`verify-ca` and `verify-full` use the Mozilla roots and the roots of the system.
If the environment variable `SSL_CERT_FILE` or `SSL_CERT_DIR` is set, the driver uses the certificates of that file and of the files in those folders in the place of the roots of the system.
Your database may use a private CA, eg. AWS RDS, Google Cloud SQL, Azure, or a self-signed dev setup.
Then give the CA file with `sslRootCert` (or `sslrootcert` in the url):

```dart
PgNativePool pool = PgNativePool.open(
  host: 'mydb.abc123.eu-west-1.rds.amazonaws.com',
  user: 'app',
  password: 'secret',
  database: 'app',
  sslMode: 'verify-full',
  sslRootCert: '/etc/ssl/rds-global-bundle.pem',
);
```

- It is the path of a PEM file with one or more CA certificates.
- With it, only the certificates in that file are trusted, like libpq.
- A file that is missing, or has no valid certificate, throws a `PgException` that names the file.
- `prefer` and `require` do not use it.

TLS uses the TLS library of `dox_io` (`libdox_tls`). The build hook of `dox_io` gets that library, with no step from you. Read the [dox_io README](https://pub.dev/packages/dox_io) for the sources that the hook uses.
Connections without TLS do not use the library.

## Build your program

- `dart run` and `dart test` operate as usual.
- For a release, use `dart build cli`. It writes the program into `build/cli/<system>/bundle/bin/` and the native libraries (TLS, text and JSON) into `build/cli/<system>/bundle/lib/`. Keep the `bin` folder and the `lib` folder together.
- `dart compile exe` and `dart compile aot-snapshot` do not build a program that uses this package. `dox_io` and `dox_convert` have a build hook, and Dart stops with this message: `'dart compile' does not support build hooks, use 'dart build' instead.`

## Features

- Many queries go to the server in one write. The driver reads many results in one read.
- Each connection keeps its prepared statements.
- Transactions: `pool.begin()`, `pool.commit(tx)`, `pool.rollback(tx)`.
- Row streaming in chunks, with backpressure: `pool.stream(sql)`.
- Query cancel: `PgCancelToken`.
- Pool settings: `requestTimeout`, `maxConnectionAge`, `idleTimeout`.
- Parameters as a map for `@name`, or a list for `$1, $2`.
- TLS, with a check of the certificate and of the host name.

## Fuzzing

The code that reads bytes from the server has fuzz targets in `fuzz/`. One file is one target. CI runs each target for a pull request that changes `lib/` or `fuzz/`.

- `replies`: a server on a loopback port sends changed bytes as the answers to the queries of a connection. The input has some requests (queries, queries with fast rows, streams). Each request must end with rows or with a `PgException`. No other error is permitted. The bytes all at once and the bytes in small pieces must give the same result. The values of the rows go through the length checks and the decoders.
- `login`: the same server sends changed bytes from the first message of a connection: clear text, MD5 and SCRAM requests, the key data and errors. The checks are those of `replies`.
- `values`: the decoders of the result values, one value at a time, with the [covfuzz](https://pub.dev/packages/covfuzz) package. `json` and `jsonb` values must be the same as from the Dart JSON decoder. Text values must be the same as from the Dart UTF-8 decoder.

To run one target locally:

```sh
dart run fuzz/replies.dart
dart run fuzz/login.dart
dart run --enable-vm-service=0 --no-pause-isolates-on-exit fuzz/values.dart
```

- The first argument is the random seed. The default is the time. The second argument is the run time in seconds. The default is 60.
- The seeds are the files in `fuzz/corpus/replies/` and `fuzz/corpus/login/`. Each target runs its seeds first. Commit a new seed there only when it is useful.
- The `replies` input is: one byte for the piece size, one byte for the request count, one byte per request, then the server bytes. The `login` input is: one byte for the piece size, one byte for the count of queries, then the server bytes.
- A failure stops the run. The log shows the input, a smaller input and the random seed. The inputs are in `fuzz/artifacts/<target>/`.
- To log each new type of failure and then continue, set `FUZZ_KEEP_GOING=1`.
- When a target fails, add its input to the unit tests with the fix (`test/bad_server_test.dart`).

## Documentation

- [Postgres driver](https://dartondox.dev/latest/database/postgres-native/)
- [API reference](https://pub.dev/documentation/dox_postgres_native/latest/)

## License

MIT. See [LICENSE](https://github.com/dartondox/dox-postgres-native/blob/main/LICENSE).
