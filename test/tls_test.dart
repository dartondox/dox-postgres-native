import 'dart:io';
import 'dart:typed_data';

import 'package:dox_postgres_native/dox_postgres_native.dart';
import 'package:test/test.dart';

import 'tls_server.dart';

PgNativePool openTls(String host, int port, String mode, String? rootCert) =>
    PgNativePool.open(
      host: host,
      port: port,
      user: 'postgres',
      password: 'postgres',
      database: 'postgres',
      sslMode: mode,
      sslRootCert: rootCert,
    );

void main() {
  test('a bad sslRootCert fails at open and names the file', () {
    String missing = '${Directory.systemTemp.path}/dpg_no_such_ca.pem';
    expect(
      () => openTls('127.0.0.1', 1, 'verify-full', missing),
      throwsA(
        isA<PgException>().having(
          (PgException e) => e.message,
          'message',
          startsWith('can not read sslRootCert $missing: '),
        ),
      ),
    );
    // require does not check, so it does not read the file
    openTls('127.0.0.1', 1, 'require', missing).close();
  });

  test('fromUrl reads sslrootcert', () {
    expect(
      () => PgNativePool.fromUrl(
        'postgres://u@127.0.0.1:1/d?sslmode=verify-ca&sslrootcert=/no/ca.pem',
      ),
      throwsA(isA<PgException>()),
    );
  });

  group('postgres with TLS', () {
    TlsServer? server;
    String ca = '';

    setUpAll(() async {
      server = await TlsServer.start();
      ca = server?.file('ca.crt') ?? '';
    });
    tearDownAll(() => server?.stop());

    Future<Object?> ssl(String host, String mode, String? rootCert) async {
      PgNativePool pool = openTls(host, server!.port, mode, rootCert);
      try {
        PgNativeResult r = await pool.query(
          'SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()',
        );
        return r.rows.first['ssl'];
      } finally {
        pool.close();
      }
    }

    test('verify-full trusts the CA file', () async {
      if (server == null) return markTestSkipped('needs openssl and docker');
      expect(await ssl('localhost', 'verify-full', ca), true);
    });

    test('verify-full without the CA file fails', () async {
      if (server == null) return markTestSkipped('needs openssl and docker');
      await expectLater(
        ssl('localhost', 'verify-full', null),
        throwsA(
          isA<PgException>().having(
            (PgException e) => e.message,
            'message',
            contains('UnknownIssuer'),
          ),
        ),
      );
    });

    test('SSL_CERT_FILE gives the CA when there is no sslRootCert', () async {
      if (server == null) return markTestSkipped('needs openssl and docker');
      // the environment is of the process, so the query runs in another one
      Future<String> run(Map<String, String> environment) async {
        ProcessResult r = await Process.run(
          Platform.resolvedExecutable,
          <String>['run', 'test/cert_file_app.dart', '${server!.port}'],
          environment: environment,
        );
        return '${r.stdout}${r.stderr}'.trim();
      }

      expect(await run(<String, String>{'SSL_CERT_FILE': ca}), 'true');
      expect(
        await run(<String, String>{'SSL_CERT_FILE': ''}),
        contains('UnknownIssuer'),
      );
      // a file that is not there: the other certificates stay
      expect(
        await run(<String, String>{'SSL_CERT_FILE': '/no/such/file.pem'}),
        contains('UnknownIssuer'),
      );
      // a bad certificate in the file does not drop the good one
      Directory folder = Directory.systemTemp.createTempSync('dox_pg_roots');
      addTearDown(() => folder.deleteSync(recursive: true));
      String begin = '-----BEGIN CERTIFICATE-----';
      String end = '-----END CERTIFICATE-----';
      File both = File('${folder.path}/both.pem')
        ..writeAsStringSync(
          '$begin\nAAAA\n$end\n${File(ca).readAsStringSync()}',
        );
      expect(await run(<String, String>{'SSL_CERT_FILE': both.path}), 'true');
      // the files of the folders of SSL_CERT_DIR
      String separator = Platform.isWindows ? ';' : ':';
      expect(
        await run(<String, String>{
          'SSL_CERT_FILE': '',
          'SSL_CERT_DIR': '/no/such/folder$separator${folder.path}',
        }),
        'true',
      );
    }, timeout: const Timeout(Duration(minutes: 3)));

    test('verify-ca checks the chain, not the host name', () async {
      if (server == null) return markTestSkipped('needs openssl and docker');
      // the cert is for localhost, not 127.0.0.1
      expect(await ssl('127.0.0.1', 'verify-ca', ca), true);
      await expectLater(
        ssl('127.0.0.1', 'verify-full', ca),
        throwsA(isA<PgException>()),
      );
      await expectLater(
        ssl('127.0.0.1', 'verify-ca', null),
        throwsA(isA<PgException>()),
      );
    });

    test('verify-ca refuses a false certificate with another name', () async {
      if (server == null) return markTestSkipped('needs openssl and docker');
      // Signed by another key, but with the name of the CA. The name of the
      // host is wrong too: that must not hide the false signature.
      Object? e;
      try {
        await ssl('127.0.0.1', 'verify-ca', server!.file('false.crt'));
      } on Object catch (error) {
        e = error;
      }
      expect(e, isA<PgException>());
      expect('$e', contains('TLS handshake'));
    });

    test('require and prefer take any certificate', () async {
      if (server == null) return markTestSkipped('needs openssl and docker');
      expect(await ssl('127.0.0.1', 'require', null), true);
      expect(await ssl('localhost', 'prefer', null), true);
      expect(await ssl('localhost', 'disable', null), false);
    });

    test('big values, many queries, a stream and a cancel', () async {
      if (server == null) return markTestSkipped('needs openssl and docker');
      PgNativePool pool = openTls('localhost', server!.port, 'verify-full', ca);
      Uint8List bytes = Uint8List(5000000)..fillRange(0, 5000000, 7);
      PgNativeResult sent = await pool.query(
        r"SELECT $1::bytea AS b, repeat('x', 3000000) AS t",
        parameters: <Object?>[bytes],
      );
      expect(sent.rows.single['b'], bytes);
      expect(sent.rows.single['t'], hasLength(3000000));
      List<PgNativeResult> all = await Future.wait(<Future<PgNativeResult>>[
        for (int i = 0; i < 500; i++)
          pool.query(
            r"SELECT $1::int AS n, repeat('y', $1::int * 50) AS t",
            parameters: <int>[i],
          ),
      ]).timeout(const Duration(seconds: 20));
      for (int i = 0; i < 500; i++) {
        expect(all[i].rows.single['n'], i);
        expect(all[i].rows.single['t'], hasLength(i * 50));
      }
      int seen = 0;
      await for (PgNativeResult r in pool.stream(
        "SELECT repeat('z', 100) AS t FROM generate_series(1, 20000)",
      )) {
        seen += r.rows.length;
      }
      expect(seen, 20000);
      PgCancelToken token = PgCancelToken();
      Future<PgNativeResult> slow = pool.query(
        'SELECT pg_sleep(20)',
        cancelToken: token,
      );
      await Future<void>.delayed(const Duration(milliseconds: 100));
      token.cancel();
      await expectLater(slow, throwsA(isA<PgQueryCancelledException>()));
      pool.close();
    });
  });
}
