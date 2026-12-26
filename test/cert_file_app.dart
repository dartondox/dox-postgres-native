import 'dart:io';

import 'package:dox_postgres_native/dox_postgres_native.dart';

// An app for tls_test.dart: one query with verify-full and no sslRootCert. In
// its own process, because SSL_CERT_FILE is of the environment.
Future<void> main(List<String> args) async {
  PgNativePool pool = PgNativePool.open(
    port: int.parse(args[0]),
    user: 'postgres',
    password: 'postgres',
    database: 'postgres',
    sslMode: 'verify-full',
  );
  try {
    PgNativeResult r = await pool.query(
      'SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()',
    );
    stdout.writeln(r.rows.first['ssl']);
  } on PgException catch (e) {
    stdout.writeln(e.message);
  } finally {
    pool.close();
  }
  exit(0);
}
