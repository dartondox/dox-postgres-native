import 'dart:io';

/// Runs a command, throws when it fails.
Future<String> run(String cmd, List<String> args, {String? dir}) async {
  ProcessResult r = await Process.run(cmd, args, workingDirectory: dir);
  if (r.exitCode != 0) {
    throw StateError('$cmd ${args.join(' ')}: ${r.stderr}');
  }
  return '${r.stdout}';
}

/// true when [cmd] runs
Future<bool> has(String cmd, List<String> args) async {
  try {
    return (await Process.run(cmd, args)).exitCode == 0;
  } on ProcessException {
    return false;
  }
}

/// Postgres 16 with TLS in docker, on a free port: a CA (`ca.crt`), a
/// certificate of it for `localhost`, and another CA with the same name
/// (`false.crt`).
final class TlsServer {
  TlsServer._(this._dir, this.port, this._name);

  final Directory _dir;
  final int port;

  /// of its container. Null: it is not of this test.
  final String? _name;

  String file(String name) => '${_dir.path}/$name';

  /// Null when there is no openssl or docker. With DB_TLS_DIR and DB_TLS_PORT
  /// it takes the server on that port of localhost, with the files of that
  /// folder: for a run in a container.
  static Future<TlsServer?> start() async {
    String? given = Platform.environment['DB_TLS_DIR'];
    if (given != null) {
      int port = int.parse(Platform.environment['DB_TLS_PORT'] ?? '5432');
      return TlsServer._(Directory(given), port, null);
    }
    if (!await has('openssl', <String>['version']) ||
        !await has('docker', <String>['info'])) {
      return null;
    }
    String name = 'dpg_tls_test_$pid';
    Directory dir = await Directory.systemTemp.createTemp('dpg_tls');
    String d = dir.path;
    await run('openssl', <String>[
      'req', '-x509', '-newkey', 'rsa:2048', '-nodes', //
      '-keyout', 'ca.key', '-out', 'ca.crt', '-days', '2',
      '-subj', '/CN=dpg test CA',
      '-addext', 'basicConstraints=critical,CA:TRUE',
      '-addext', 'keyUsage=critical,keyCertSign,cRLSign',
    ], dir: d);
    await run('openssl', <String>[
      'req', '-newkey', 'rsa:2048', '-nodes', //
      '-keyout', 'server.key', '-out', 'server.csr', '-subj', '/CN=localhost',
    ], dir: d);
    File('$d/ext.cnf').writeAsStringSync(
      'subjectAltName=DNS:localhost\nextendedKeyUsage=serverAuth\n',
    );
    await run('openssl', <String>[
      'x509', '-req', '-in', 'server.csr', '-CA', 'ca.crt', //
      '-CAkey', 'ca.key', '-CAcreateserial', '-out', 'server.crt',
      '-days', '2', '-extfile', 'ext.cnf',
    ], dir: d);
    // another key for the same name of the CA: its certificates are false
    await run('openssl', <String>[
      'req', '-x509', '-newkey', 'rsa:2048', '-nodes', //
      '-keyout', 'false.key', '-out', 'false.crt', '-days', '2',
      '-subj', '/CN=dpg test CA',
      '-addext', 'basicConstraints=critical,CA:TRUE',
      '-addext', 'keyUsage=critical,keyCertSign,cRLSign',
      '-addext', 'subjectKeyIdentifier=none',
      '-addext', 'authorityKeyIdentifier=none',
    ], dir: d);
    // a free port: bind to 0, read it, let it go
    ServerSocket free = await ServerSocket.bind('127.0.0.1', 0);
    int port = free.port;
    await free.close();
    // the key must belong to the postgres user, with mode 600
    await run('docker', <String>[
      'run', '-d', '--rm', '--name', name, //
      '-p', '127.0.0.1:$port:5432', '-v', '$d:/in:ro',
      '-e', 'POSTGRES_PASSWORD=postgres',
      '--entrypoint', 'bash', 'postgres:16', '-c',
      'mkdir -p /certs && cp /in/server.crt /in/server.key /certs && '
          'chown postgres /certs/* && chmod 600 /certs/server.key && '
          // it ends by itself when nobody stops it, eg. a killed test
          'exec timeout -s INT 1200 docker-entrypoint.sh postgres -c ssl=on '
          '-c ssl_cert_file=/certs/server.crt '
          '-c ssl_key_file=/certs/server.key',
    ]);
    // init starts a server without TCP first, so this waits for the real one
    for (int i = 0; i < 120; i++) {
      if (await has('docker', <String>[
        'exec', name, 'pg_isready', '-h', '127.0.0.1', '-U', 'postgres', //
      ])) {
        return TlsServer._(dir, port, name);
      }
      await Future<void>.delayed(const Duration(milliseconds: 500));
    }
    throw StateError('postgres with TLS did not start');
  }

  Future<void> stop() async {
    String? name = _name;
    if (name == null) return;
    // -v: its data goes too, or each run leaves a volume
    await Process.run('docker', <String>['rm', '-f', '-v', name]);
    await _dir.delete(recursive: true);
  }
}
