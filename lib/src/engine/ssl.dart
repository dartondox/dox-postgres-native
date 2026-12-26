/// The TLS connections of one pool.
library;

import 'dart:convert';
import 'dart:io' show File, FileSystemException, InternetAddress, TlsException;
import 'dart:typed_data';

import 'package:dox_io/tls.dart';
import 'package:dox_postgres_native/src/exceptions.dart';

/// Makes the [Tls] objects of a pool. Only the keeper has one: it owns the
/// objects, as the sockets, and lends them to the links.
final class Ssl {
  /// Throws [PgException] when it can not use the file [rootCert].
  Ssl(String host, this._mode, String rootCert)
    : _address = InternetAddress.tryParse(host)?.rawAddress,
      _host = utf8.encode(host),
      _anyName = _mode == 'verify-ca' && rootCert.isNotEmpty {
    try {
      // All of it before the first connection: the context never changes while
      // a link does a handshake.
      _context.strict();
      if (!checks(_mode)) return;
      if (rootCert.isNotEmpty) {
        _trustFile(_context, rootCert);
        return;
      }
      _context.trustBundled();
      try {
        _context.trustSystem();
      } on TlsException {
        // the bundled ones are there
      }
    } on TlsException catch (e) {
      throw PgException(textOf(e));
    }
  }

  final TlsContext _context = TlsContext();
  final String _mode;
  final Uint8List _host;

  /// The host is an IP address: its bytes.
  final Uint8List? _address;

  /// `verify-ca` with the own CA file: the certificate can have any name. With
  /// the public authorities it must be the name of the host, as for
  /// `verify-full`: anyone can get a certificate of them, for another name.
  final bool _anyName;

  /// A new connection. Throws [TlsException], eg. for a host that can be in no
  /// certificate.
  Tls connect() => Tls.client(
    _context,
    _address ?? _host,
    ip: _address != null,
    asks: true,
    anyName: _anyName,
  );

  /// The connections go on.
  void close() => _context.close();

  /// [mode] checks the certificate.
  static bool checks(String mode) =>
      mode == 'verify-ca' || mode == 'verify-full';

  /// Throws [PgException] when the settings can not work: there is no TLS
  /// library, or [rootCert] is a bad file.
  static void check(String mode, String rootCert) {
    if (mode == 'disable') return;
    try {
      Tls.ensureLibrary();
      if (!checks(mode) || rootCert.isEmpty) return;
      TlsContext context = TlsContext();
      try {
        _trustFile(context, rootCert);
      } finally {
        context.close();
      }
    } on TlsException catch (e) {
      throw PgException(textOf(e));
    }
  }

  static String textOf(TlsException e) {
    String? why = e.osError?.message.trim();
    return why == null || why.isEmpty ? e.message : '${e.message}: $why';
  }

  static void _trustFile(TlsContext context, String path) {
    Uint8List bytes;
    try {
      bytes = File(path).readAsBytesSync();
    } on FileSystemException catch (e) {
      throw PgException(
        'can not read sslRootCert $path: ${e.osError?.message ?? e.message}',
      );
    }
    if (!latin1.decode(bytes).contains('-----BEGIN')) {
      throw PgException('sslRootCert $path has no certificate');
    }
    try {
      context.trust(bytes);
    } on TlsException catch (e) {
      throw PgException(
        'sslRootCert $path is not a valid PEM file: ${textOf(e)}',
      );
    }
  }
}
