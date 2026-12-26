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
  static void check(PgSettings settings) {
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
    try {
      context.trustSystem();
    } on TlsException {
      // the bundled ones are there
    }
  }

  @override
  Future<void> stop(StopJob job) =>
      CancelRequest.send(job.address, job.settings.port, job.key);

  @override
  PgException error(String text) => PgException(text);
}

const PgDriver _driver = PgDriver();
