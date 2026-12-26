/// All that makes a Postgres pool.
library;

import 'dart:convert';

import 'package:dox_io/pool.dart';
import 'package:dox_postgres_native/src/engine/login.dart';

final class PgSettings extends PoolSettings {
  PgSettings(
    this.config, {
    required super.max,
    required super.timeout,
    required super.maxAge,
    required super.idle,
    required this.sslMode,
    required this.rootCert,
  }) : super(host: config.host, port: config.port);

  final LoginConfig config;
  final String sslMode;
  final String rootCert;

  @override
  String? get unixPath => host.startsWith('/') ? '$host/.s.PGSQL.$port' : null;

  /// no TLS on a Unix socket
  @override
  bool get usesTls => sslMode != 'disable' && !host.startsWith('/');

  @override
  bool get checksTls => sslMode == 'verify-ca' || sslMode == 'verify-full';

  /// `verify-ca` with the own CA file: the certificate can have any name. With
  /// the public authorities it must be the name of the host, as for
  /// `verify-full`: anyone can get a certificate of them, for another name.
  @override
  bool get anyName => sslMode == 'verify-ca' && rootCert.isNotEmpty;

  @override
  String connectError(Object why) => config.error(why).message;

  @override
  String tlsError(Object why) => config.tlsError(why).message;

  /// JSON has no zero byte.
  @override
  late final String key = jsonEncode(<Object?>[
    config.host,
    config.port,
    config.user,
    config.password,
    config.database,
    config.options,
    config.applicationName,
    max,
    timeout,
    maxAge,
    idle,
    sslMode,
    rootCert,
  ]);

  static PgSettings parse(String key) => switch (jsonDecode(key)) {
    [
      String host,
      int port,
      String user,
      String password,
      String database,
      String options,
      String? applicationName,
      int max,
      int timeout,
      int maxAge,
      int idle,
      String sslMode,
      String rootCert,
    ]
        when max > 0 && timeout > 0 && maxAge >= 0 && idle >= 0 =>
      PgSettings(
        LoginConfig(
          host: host,
          port: port,
          user: user,
          password: password,
          database: database,
          options: options,
          applicationName: applicationName,
        ),
        max: max,
        timeout: timeout,
        maxAge: maxAge,
        idle: idle,
        sslMode: sslMode,
        rootCert: rootCert,
      ),
    _ => throw const FormatException('bad settings of a pool'),
  };
}
