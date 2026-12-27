## Unreleased

- Faster: a text of 64 bytes or more, and JSON that is not simple, use the code of `dox_convert`. This applies to results and to parameters. Shorter text uses the same code as before. ASCII text in a result uses `dox_convert` from 512 bytes, because the code of the driver is faster below that size.
- This package now depends on `dox_convert`.

## 3.3.0-alpha.2

- Fix: the driver reads the environment variables `SSL_CERT_FILE` and `SSL_CERT_DIR` again, as the versions before 3.3 did. Without `sslRootCert`, the driver trusts the Mozilla roots and the certificates of that file and of the files in those folders. They are in the place of the roots of the system. 3.3.0-alpha.1 did not read these variables.

## 3.3.0-alpha.1

- The engine is now Dart. Before, it was a Rust library. The sockets are those of the `dox_io` package. The API does not change.
- This package has no native library and no build hook. There is no download, and you do not need Rust. The user defines `lib_path` and `skip` of `dox_postgres_native` have no effect now. TLS uses the library of `dox_io`, which the build hook of `dox_io` gets.
- As before, build a program with `dart build cli`. `dart compile exe` does not build it, because `dox_io` has a build hook.
- Faster. In our database benchmark (Linux, 256 HTTP connections), the Dart engine gives more requests per second than the Rust engine. The server memory is lower in all three tests.
  - 1 isolate, 10 database connections: approximately 10% more.
  - 2 isolates, 10 database connections: approximately 5% more.
  - 2 isolates, 256 database connections: approximately 19% more.
- New: streams and cancel tokens work in a transaction that another isolate started. Before, they threw a `PgException`.
- Changed: `sslMode: verify-ca` without `sslRootCert` now also checks the host name, as `verify-full` does. With the public certificate authorities, a check without the name is not safe. With `sslRootCert`, `verify-ca` checks only the chain, as before.
- Changed: when an isolate is killed, the driver cancels its query on the server after 100 ms at most. Before, the query ran to its end. Thus a long write of a killed isolate is rolled back.
- Changed: an isolate that runs long synchronous code keeps its idle connections until it returns to its event loop.
- Changed: `requestTimeout` now also includes the time that a connection uses to start (the connect, TLS and the login). Before, a request could wait up to 15 s for a host that does not answer.
- Changed: the driver looks up a host name again after a connection ends because of `maxConnectionAge`, and after a connect that failed. Thus it follows a DNS change after a failover. If the lookup fails, the driver uses the last good addresses.
- Changed: if a host has more than one address, each address gets a part of the connect time.
- New: TCP keepalive is on for the connections. The first probe goes after 60 s with no data, then one probe each 10 s. After 6 probes with no answer, the connection ends. Unix sockets have no keepalive.
- Changed: the driver does not read the environment variable `SSL_CERT_FILE`. Use `sslRootCert`.
- Changed: a SCRAM login with more than 1,000,000 rounds is refused. The rounds come from the server, and they block the isolate.
- Changed: a value with a wrong length for its type fails its query with a `PgException` (`can not read the result`). The connection and the other queries continue.
- Changed: while the isolate that opened a pool lives, a `close` in another isolate does not close the shared pool. Before, it gave back the open of the first isolate. After the first isolate ended, a `close` in another isolate closes the pool.
- New dependencies: `dox_io`, `saslprep` and `ffi`. `code_assets` and `hooks` are not dependencies now.
- New: fuzz targets in Dart for the code that reads bytes from the server (`fuzz/`). They replace the `cargo fuzz` targets. CI runs them when `lib/` or `fuzz/` changes.
- A release has no libraries in the GitHub release now. CI runs the tests on Linux, macOS and Windows.

## 3.2.5

- Faster: the driver reads a text value 8 bytes at a time when it looks for bytes that are not ASCII. On the rows of the HttpArena fortunes test (201 rows), this check goes from 32.6 µs to 20.5 µs. The values that a query gives do not change.

## 3.2.4

- Security: `ctutils` 0.4.4 (was 0.4.3, RUSTSEC-2026-0385). The old version did not compare in constant time. The driver uses it only through the SCRAM login (`hmac`, `sha2`). The risk was low.

## 3.2.3

- Faster query results. The changes are below. No released method changes, and the class `PgNativePool` has no new member. `queryRows()` and `streamRows()` are new, in an extension.
- New: `queryRows()` and `streamRows()` on a `PgNativePool`. They are `query()` and `stream()` with faster rows. They give a `PgNativeRows` result, and each row is a `PgNativeRow`. The next dox_orm release makes its models from these rows.
  - They are in the extension `PgNativePoolRows`, so a class that implements `PgNativePool` needs no new member. They do not call `query()` or `stream()`. Thus they do not see an override of these methods in a subclass of the pool.
  - A `PgNativeRow` is a `Map<String, dynamic>`, but all rows of a query share one column index. A row keeps only a list of its values.
  - A `PgNativeRow` acts like a normal map. A new value for a column changes only that row. When you add or remove a key, the row first makes its own map. Thus the other rows do not change.
  - A `PgNativeRow` is not a `LinkedHashMap`, so Dart cannot send it to an isolate of another isolate group (`Isolate.spawnUri`). `Map.of(row)` gives a plain map.
  - Two columns with the same name give the same row as a plain map. The key has the place of the first column and the value of the last column.
  - If the key object is the same as in the last lookup, the driver finds the column without a hash or a text compare. An example is a constant key in generated code.
- `query()` and `stream()` give the same rows as before. Each row is a plain map (a `LinkedHashMap`), so Dart can send it to an isolate of another isolate group. As before, a row with a `DateTime` or a `Duration` cannot go to another group.
- Faster `json` and `jsonb` values. A small parser reads simple JSON of 4 KB or less: ASCII text with no escapes, integers, lists, maps, `true`, `false` and `null`. The Dart decoder reads other JSON, as before. The values are the same as before.
- Faster `text`, `varchar`, `char(n)` and `name` values. ASCII text does not go through the UTF-8 decoder.
- A `Map` parameter now goes to UTF-8 JSON in one step, with no `String` between.

## 3.2.2

- The ready-built Linux libraries do not need `libgcc_s.so.1`. They need only glibc 2.34 or newer, as before. A `FROM scratch` Docker image with the Dart `/runtime/` files does not need a copy of `libgcc_s.so.1` for this package. The release build now links the Linux libraries with `cargo zigbuild`, and CI does a check of each library.

## 3.2.1

- Fix: prepared statements were left on the server after a failed query. When a new query failed after its Parse (eg. a unique violation, a bad value, a statement timeout), the driver forgot its statement but never closed it. Each time this happened, the server kept one more statement until the connection closed (never, by default), so the Postgres backend grew. Now a statement whose Parse worked stays in the cache and is used again. A statement that the driver drops (its Parse failed, or "cached plan must not change result type") gets a Close, sent before the next query on that connection. This works in a failed transaction too.
- Fix: each cached statement kept the whole request batch from Dart in memory, not only its SQL. Now it keeps its own copy of the SQL.
- Fix: SQL longer than 4096 characters is no longer kept in the parsed SQL cache. Big generated SQL (eg. an insert of many rows, with another row count each time) could fill it with hundreds of MB. Such SQL is now parsed each time. Normal SQL is cached as before.
- Fix: slow requests when several isolates share a full pool. When one isolate waited for a connection, every other isolate stopped using its idle connections and sent all new queries down one connection. Under steady load all isolates did this at the same time, and connections moved back and forth between them. So some requests waited behind many others (p99 went from about 28 ms with 1 isolate to 34-60 ms with 2). Now each isolate has a fair share of the pool: `maxConnections` / isolates that use it, at least 1. An isolate at or under its share works as normal: it uses its idle connections and spreads queries on the least busy one. Only an isolate over its share gives connections back, when another isolate needs them. The share only limits what an isolate takes from busy isolates: a connection that another isolate did not use for 50 ms goes to any isolate that needs more, also over its share, and it goes back when the first isolate gets busy again. An isolate with no connection, or with all its connections in transactions, still always gets one. The limit for the whole process does not change.

## 3.2.0

- New: fuzz tests (`cargo fuzz`) for the code that reads bytes from the Postgres server. CI runs them for 60 seconds when `native/` changes. The shipped library only changes in the fix below.
- Fix: a DataRow with another count of values than the columns of its query is now refused (the connection closes, the query fails). Before, the result record had a wrong shape, and Dart read its rows wrong. A real server never sends this. Rows that come before their columns are refused too.
- Fix: the text of a server error is now decoded with `allowMalformed`. Before, a byte that is not UTF-8 (eg. a message in another encoding) threw a `FormatException` that hid the real error.
- Fix: a RowDescription with a column name over 65535 bytes is now refused. Before, the length in the result record was cut. A real server never sends this (a name has 63 bytes at most).
- New: pool settings in `PgNativePool.open` and `fromUrl`. All are optional, and the defaults keep today's behavior.
  - `requestTimeout` (default 300 s): the longest wait for one request. Before, it was fixed at 300 s. The timeout message now says the real value, eg. `timeout, no answer in 30 s`.
  - Fix: a query that times out now also gets a CancelRequest. Before, the connection closed but the query ran on the server until it ended.
  - `maxConnectionAge` (default: no limit): a connection older than this is closed when it is next free, never while it is in use.
  - `idleTimeout` (default: kept): a free connection that is not used for this long is closed.
- New: `PgCancelToken` and `cancelToken:` for `query` and `stream`. A cancel sends a real Postgres CancelRequest for the running query, and the future fails with the new `PgQueryCancelledException`. A query that has not started yet does not run. A cancel after the query ended does nothing. A query with a token gets a connection for itself, so the cancel can not stop another query. In a transaction, Postgres aborts the transaction.
- New: `pool.stream(sql, chunkSize: 1000)` gives the rows in chunks, as a `Stream<PgNativeResult>`. It runs on a server-side portal, and reads the next chunk only when the listener is ready, so memory stays small for huge results. Cancel the subscription to stop the query and free the connection. It works in a transaction too.
- Native ABI 7. `dpg_connect` takes the three times, and the request records have new kinds (stream, cancel, next chunk) and flags.
- Fix: in a transaction opened by hand with `query('BEGIN')`, a query that got "cached plan must not change result type" was sent again. The second try could only fail with "current transaction is aborted" (25P02), so you did not see the real error. Now the retry looks at the transaction status the server sends after each query, and runs only when no transaction is open.
- A failed connect now says the host and port, eg. `error connecting to server at "db.local", port 5432: Connection refused`. Before, it said only `Connection refused (os error 61)`, so a wrong host or port was hard to see. The password is never in the message.
- Login and TLS errors from the driver now also say the host and port, eg. `error performing TLS handshake with server at "db.local", port 5432: server does not support TLS`. Before, they did not say which server. Errors that the server itself sends (eg. a wrong password) do not change.
- When the native library is missing, the error now says to look in the app's root `pubspec.yaml` for `skip: true`. Before, it said only `pubspec.yaml`, which could mean the pubspec of a package.
- Fix: each download try of the native library now has one time limit of 60 s, from connect to the last byte. Before, there was no limit while waiting for the answer, and the 60 s limit for the body only counted the gap between two chunks. So a slow server could hang the build for a long time. Now 3 tries take about 3 minutes at most.

## 3.0.4

- New: the user define `skip: true` turns off the build hook. The library is not downloaded or built. Use it in an app that does not use this database. Without it, nothing changes. If the library is missing, the error now says so, and tells you to remove `skip`.
- Fix: the build hook now tries the download of the native library up to 3 times (waits 1 s, then 3 s). Before, one bad answer from GitHub (eg. 503 or 504) meant no native library, and the app stopped at start. It tries again on a 5xx or 429 status, a connection error or timeout, and a wrong sha256. A 404 is not tried again. If all 3 tries fail, nothing changes: the hook falls back to cargo or adds no library.

## 3.0.3

- Fix: a short or broken server message, or a negative length from Dart, no longer aborts the Dart process. Before, a Rust panic killed the whole process. Now you get an error.
- Fix: an unknown `verify` value in `dpg_connect` now means the full check (`verify-full`). Before, any value other than 1 or 2 turned the certificate check off. Dart only sends 0, 1 or 2, so apps see no change.
- Fix: a text param could be stored with the wrong type after a table was changed. Example: a column was `int`, the table was dropped and made again with a `text` column, then `'007'` was inserted with the same SQL. It was stored as `'7'`, and `WHERE v = '007'` failed with "operator does not exist". The cause: a param without a type gets its type when the statement is prepared, and Postgres keeps that type when it plans the statement again. Now a `CREATE`, `ALTER` or `DROP` on any connection of the pool makes every connection prepare its statements again. Normal queries do no extra work. A `DO` block counts as a schema change too. A schema change from another process, or inside a function, is not seen for the param types. A changed result type is still caught there: Postgres says "cached plan must not change result type", and the query is prepared again and sent once more.
- A query in a transaction is no longer sent again after "cached plan must not change result type" (or "prepared statement does not exist"). The error already ended the transaction, so the second try could only fail with "current transaction is aborted". Now you get the real error.

## 3.0.2

- Fix: when the server ended a connection, its last error and the close could come in one read. The driver then missed the close, and the query on it waited for the 300 s timeout. It now reads on to the end when the server closes.
- CI: the tests also run on a release tag. A red test stops the release.

## 3.0.1

- Faster. All Postgres work now runs on the thread of the Dart isolate, with mio, like `dox_http_native`. There is no tokio thread any more, so no thread hop per query. Queries are written to the socket when Dart sends them, and read when Dart asks for the results. `GET /db` on 2 cores went from 149k to 261k requests per second (Bun: 193k).
- No more tokio, tokio-postgres, deadpool-postgres, tokio-postgres-rustls and futures-util. The driver speaks the Postgres protocol itself, with `postgres-protocol` for the messages and the login (trust, cleartext, md5, SCRAM-SHA-256). Connect and login do not block the isolate. TLS is still rustls, with the same `sslMode` and `sslRootCert` rules.
- `maxConnections` is still the limit for the whole process. When one isolate waits for a connection, the other isolates give their idle ones to the pool. No isolate waits forever while another keeps connections it does not use.
- A dead isolate (eg. killed, or an uncaught error) now closes its connections within about 100 ms. An open transaction of it is rolled back by the server.
- The `threads` option of `PgNativePool.open` and `fromUrl` does nothing now. It stays so code that sets it still works.
- A transaction id still works in any isolate. Its requests go to the isolate that started it, and the answers come back.
- Less memory. A connection reads a chunk, then its messages, then the next chunk, so its read buffer stays small (64 KiB) also when many answers come at once. Read and write buffers that grew over 256 KiB are freed once empty. Row buffers are reused.
- The host name is looked up when the pool opens, and again on a background thread after a connect fails (eg. after a database failover moves the name to another IP). The isolate never waits for DNS.
- The native ABI version is now 6 (`dpg_connect` has no `threads`; `dpg_open`, `dpg_submit` and `dpg_run` work on the link of one isolate; the leaf calls never call the Dart API).

## 3.0.0

- The first stable release.

## 3.0.0-alpha.8

- New `sslRootCert` option of `PgNativePool.open`: the path of a PEM file with the CA certificates to trust, like libpq `sslrootcert`. Use it for a private CA, eg. AWS RDS, Google Cloud SQL, Azure, or a self-signed dev setup. With it, only the certificates in that file are trusted. `fromUrl` reads `sslrootcert=` from the url.
- New `sslMode` `verify-ca`: the certificate chain is checked, the host name is not. `verify-full` checks both. `prefer` and `require` still check nothing.
- A missing, unreadable or empty `sslRootCert` file, or one with no valid certificate, throws a `PgException` at `open` that names the file.
- The root cert path is part of the pool sharing key.
- The native ABI version is now 4 (`dpg_connect` takes the check mode, the root cert path and an error buffer).

## 3.0.0-alpha.7

- The package moved to its own repository: https://github.com/dartondox/dox-postgres-native. The ready-built libraries are on its releases (tag `v<version>`).

- Breaking: isolates that open the same settings (and the same `maxConnections`) now share one pool in Rust, like `dox_mysql_native`. So `maxConnections` is for the whole process, not per isolate. Before, 8 isolates with the default of 10 could open 80 connections. Each `open` counts, and only the last `close()` closes the pool. The native ABI version is now 2.
- The prepared statement cache of a connection drops the statement used longest ago when it is full (LRU, 512 statements). Before, it dropped all statements at once.
- Fewer copies of the result bytes. Rust writes each result straight into the buffer of the next post. A batch of 64 KiB or more goes to Dart without a copy (external typed data).
- Faster decode of `uuid`, `numeric`, `date`, `json` and `jsonb`, without the type registry of the `postgres` package. A negative `numeric` below 1 now has its leading zero: `-0.5`, not `-.5` like the `postgres` package.
- An `int` parameter is written as text straight into the request buffer, without a `String`. It still goes without a type, so the server picks it.
- The column names are kept per SQL text, not only for the last result. Queries that take turns no longer decode their column names again.
- Breaking: no more `postgres` package. This package now has its own `@name` parser, value encoder and errors. Dox has no Dart driver to fall back to.
- Breaking: errors are `PgException` (with `message`) and `PgServerException` (with `code`, `severity`, `detail`, `hint`, `schema`, `table`, `column`, `constraint`). The `ServerException` classes of the `postgres` package are gone.
- Breaking: parameter values are `null`, `bool`, `int`, `double`, `String`, `DateTime`, `Duration`, `Uint8List` (bytea), `Map` (json) and `List` (array). Another type throws `ArgumentError`. `TypedValue` is gone: use a cast in the SQL (`@id::int8` or `@id:int8`).
- Breaking: some result types changed. `interval` is a `Duration` (a month is 30 days), `time` is a `String` like `13:45:01.5`, an infinite date or timestamp is `'infinity'` or `'-infinity'`, and a type it does not know is its binary bytes (`Uint8List`).
- TLS with rustls. New `sslMode` option: `disable` (default), `prefer`, `require` or `verify-full`. `verify-full` checks the certificate and host name with the Mozilla roots and the roots of the system. The TLS settings are part of the pool sharing key.
- New `PgNativePool.fromUrl('postgres://user:pass@host:5432/db?sslmode=require')`.
- An error without a server code now tells its cause, eg. `error performing TLS handshake: invalid peer certificate: UnknownIssuer`.
- The native ABI version is now 3 (`dpg_connect` takes the certificate check flag).

## 3.0.0-alpha.6

- Version bump only, to match the other packages.

## 3.0.0-alpha.5

- The hook comment says how to fill the sha256 list from a release: `dart run bin/native_hashes.dart <tag>`. The list stays empty until the first release.
- A `host` that starts with `/` is a Unix socket folder (eg. Cloud SQL `/cloudsql/project:region:instance`). A test checks it.

## 3.0.0-alpha.4

- Less work per request. Rust copies a batch of requests once and keeps slices of it, instead of one copy of the SQL and of each parameter. A batch of plain queries uses one timeout timer, not one per query. Dart keeps waiting requests in a list, not a map.

## 3.0.0-alpha.3

- Column names and types are decoded once per result shape. The next result with the same columns reuses them.
- Breaking: this package no longer depends on `dox_orm`. `PostgresNativeDriver` moved into `dox_orm`, which now uses it as its default Postgres driver. This package keeps `PgNativePool`.
- Fix: a request never got an answer in two cases. A value that Dart can
  not decode (eg. a timestamp out of the `DateTime` range) lost every other
  result of the same batch. A request sent to a transaction after its end
  (eg. a second rollback) was dropped. Both now fail with a clear error.
- A request that gets no answer in 5 minutes fails with a timeout error
  (like `queryTimeout` of the `postgres` package). Connect timeout is 15 s.
  A transaction that Dart does not end in 5 minutes is rolled back, so its
  connection goes back to the pool.
- `tool/stress.dart`: a stress test that finds requests that never finish.
- Faster queries. Plain queries now share connections: tokio-postgres
  sends the queries of one connection together (pipelining). One tokio task
  runs each batch from Dart, not one task per query. The SQL bytes are
  cached, and binding named parameters builds no extra `Set`.

## 3.0.0-alpha.2

- First release.
- Native Postgres driver: Rust (tokio-postgres, deadpool-postgres) owns the
  connections. Your code stays in Dart.
- `PostgresNativeDriver` for the Dox ORM. Same types and exceptions as the
  `postgres` package.
- `PgNativePool`: queries, transactions, one pool for many isolates.
