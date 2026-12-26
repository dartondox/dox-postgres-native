part of '../pool.dart';

/// What the pools of dox_io must know of Postgres.
final class PgDriver extends PoolDriver {
  const PgDriver();

  @override
  String get name => 'dox_postgres_native';

  @override
  String get variable => 'DOX_PG2_KEEPER';

  @override
  PoolSettings parse(String key) => PgSettings.parse(key);

  /// Throws [PgException] when [settings] can not work: there is no TLS
  /// library, or `rootCert` is a bad file.
  @override
  void check(PoolSettings settings) {
    settings as PgSettings;
    if (settings.sslMode == 'disable') return;
    try {
      Tls.ensureLibrary();
      if (!settings.checksTls || settings.rootCert.isEmpty) return;
      TlsContext context = TlsContext();
      try {
        Ssl.trustFile(context, settings.rootCert, _rootCert);
      } finally {
        context.close();
      }
    } on TlsException catch (e) {
      throw PgException(Ssl.textOf(e));
    }
  }

  static const String _rootCert = 'sslRootCert';

  @override
  void trust(TlsContext context, PoolSettings settings) {
    String rootCert = (settings as PgSettings).rootCert;
    if (rootCert.isNotEmpty) {
      return Ssl.trustFile(context, rootCert, _rootCert);
    }
    context.trustBundled();
    if (_EnvRoots(Platform.environment).trust(context)) return;
    try {
      context.trustSystem();
    } on TlsException {
      // the bundled ones are there
    }
  }

  @override
  Future<Stopped> stop(StopJob job) async {
    // its error is a [Stopped.unknown]
    await CancelRequest.send(job.address, job.settings.port, job.key);
    return Stopped.maybe;
  }

  @override
  PoolConnection connection(Pool pool, int slot, int? born, int last) =>
      _Conn(pool, slot, born, last);

  @override
  PoolRequest relay(
    Asker asker,
    int kind,
    Uint8List statement,
    Uint8List? binary,
    Uint8List? tail,
    List<Object?> extra,
  ) {
    // see [_Solo.extra]
    int? chunk = extra.isEmpty ? null : extra[0]! as int;
    return _Relay(asker, kind, ParsedSql.bytes(statement), chunk)
      ..binary = binary
      ..tail = tail;
  }

  @override
  PoolRequest rollback() =>
      _Request(PoolRequest.isRollback, null, ParsedSql.none, false);

  @override
  PgException error(String text) => PgException(text);

  @override
  PgException cancelled() => PgQueryCancelledException();
}

const PgDriver _driver = PgDriver();

/// all Postgres work of this isolate
final Engine _engine = Engine(_driver);

/// The certificates that the environment gives, as OpenSSL reads them: the file
/// of `SSL_CERT_FILE` and the files in the folders of `SSL_CERT_DIR`. They are
/// in the place of the certificates of the system.
final class _EnvRoots {
  _EnvRoots(Map<String, String> environment)
    : _file = environment['SSL_CERT_FILE'] ?? '',
      _folders = environment['SSL_CERT_DIR'] ?? '';

  final String _file;
  final String _folders;

  static final RegExp _block = RegExp(
    '-----BEGIN CERTIFICATE-----.*?-----END CERTIFICATE-----',
    dotAll: true,
  );

  /// False when the environment names no file and no folder. A file that can
  /// not be read and a certificate that is bad are left out, the others count.
  bool trust(TlsContext context) {
    if (_file.isEmpty && _folders.isEmpty) return false;
    if (_file.isNotEmpty) _trustFile(context, File(_file));
    for (String folder in _folders.split(Platform.isWindows ? ';' : ':')) {
      if (folder.isEmpty) continue;
      try {
        for (FileSystemEntity entry in Directory(folder).listSync()) {
          if (entry is File) _trustFile(context, entry);
        }
      } on FileSystemException {
        // no such folder
      }
    }
    return true;
  }

  void _trustFile(TlsContext context, File file) {
    String text;
    try {
      text = latin1.decode(file.readAsBytesSync());
    } on FileSystemException {
      return;
    }
    for (RegExpMatch block in _block.allMatches(text)) {
      try {
        context.trust(latin1.encode(block[0]!));
      } on TlsException {
        // only this certificate
      }
    }
  }
}
