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
    // As OpenSSL does: the file of SSL_CERT_FILE is in the place of the
    // certificates of the system.
    String file = Platform.environment['SSL_CERT_FILE'] ?? '';
    try {
      if (file.isNotEmpty) {
        Ssl.trustFile(context, file, 'SSL_CERT_FILE');
      } else {
        context.trustSystem();
      }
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
