part of '../pool.dart';

/// The name that a certificate must have: a DNS name, or with [ip] the bytes
/// of an address.
typedef _ServerName = ({Uint8List name, bool ip});

/// How the connections of a pool use TLS.
final class _Ssl {
  /// Null for plain text. Throws [PgException] when it can not use the file of
  /// the certificates.
  static _Ssl? of(PoolSettings settings) => settings.sslMode == 'disable'
      ? null
      : _Ssl(settings.config, settings.sslMode, settings.rootCert);

  /// Throws [PgException] when it can not use the file [rootCert].
  _Ssl(LoginConfig config, this._mode, String rootCert)
    : name = _nameOf(config.host),
      anyName = _mode == 'verify-ca' && rootCert.isNotEmpty {
    try {
      context = TlsContext()..strict();
      if (!checks) return;
      if (rootCert.isNotEmpty) {
        _trustFile(rootCert);
      } else {
        context.trustBundled();
        try {
          context.trustSystem();
        } on TlsException {
          // the bundled ones are there
        }
      }
    } on TlsException catch (e) {
      throw PgException(_text(e));
    }
  }

  final String _mode;
  late final TlsContext context;

  final _ServerName name;

  /// `verify-ca` with the own CA file: the certificate can have any name. With
  /// the public authorities it must be the name of the host, as for
  /// `verify-full`: anyone can get a certificate of them, for another name.
  final bool anyName;

  /// no plain text when the server has no TLS
  bool get required => _mode != 'prefer';

  /// it checks the certificate
  bool get checks => _mode == 'verify-ca' || _mode == 'verify-full';

  static String _text(TlsException e) {
    String? why = e.osError?.message.trim();
    return why == null || why.isEmpty ? e.message : '${e.message}: $why';
  }

  void _trustFile(String path) {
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
        'sslRootCert $path is not a valid PEM file: ${_text(e)}',
      );
    }
  }

  static _ServerName _nameOf(String host) {
    InternetAddress? address = InternetAddress.tryParse(host);
    return address == null
        ? (name: utf8.encode(host), ip: false)
        : (name: address.rawAddress, ip: true);
  }

  // Why a certificate is bad: the numbers of X509_V_ERR in BoringSSL.
  static const Set<int> _unknown = <int>{2, 18, 19, 20, 21, 27};
  static const Set<int> _otherName = <int>{62, 64};

  /// Why a handshake failed. [error]: of the certificate, 0 for none.
  static String why(int error, String text) {
    String? reason = switch (error) {
      9 => 'NotValidYet',
      10 => 'Expired',
      _ when _unknown.contains(error) => 'UnknownIssuer',
      _ when _otherName.contains(error) => 'NotValidForName',
      _ => null,
    };
    return reason == null ? text.trim() : 'invalid peer certificate: $reason';
  }
}

/// TLS on the socket of one connection.
///
/// All connections of the isolate share the output of [Tls], so each method
/// here takes what its call made.
final class _Secure {
  _Secure(this.tls, this._fd);

  final Tls tls;
  final int _fd;

  /// In place of a count: nothing to read now.
  static const int wait = -2;

  static final Uint8List _raw = Uint8List(1 << 16);
  static final Uint8List _none = Uint8List(0);

  /// records that the last call did not use, from [_heldAt]
  Uint8List _held = _none;
  int _heldAt = 0;
  bool _more = false;

  /// records that the socket did not take yet, from [_restAt]
  Uint8List _rest = _none;
  int _restAt = 0;

  /// the next step of the handshake needs nothing of the server
  bool _free = true;

  /// There is more to [recv], and no event of the socket says it.
  bool get pending => _more || _heldAt < _held.length;

  bool get _waits => _restAt < _rest.length;

  /// Goes on with the handshake: 1 when it is done, or a result of [Tls].
  /// [Tls.closed]: also the end of the socket.
  int shake() {
    while (true) {
      Uint8List raw = _held;
      int from = _heldAt;
      int to = raw.length;
      if (from == to && !_free) {
        raw = _raw;
        from = 0;
        to = c.recv(_fd, raw, raw.length);
        if (to == 0) return Tls.closed;
        if (to < 0) {
          int error = c.errno();
          if (c.isWait(error)) return Tls.wait;
          throw _Broken(_Conn._talkError(error));
        }
      }
      _free = false;
      int result = tls.handshake(raw, from, to);
      _keep(raw, from + Tls.used, to);
      _take();
      if (result != Tls.wait) return result;
      // it takes all records before it wants more
      if (pending) _Broken.badMessage();
    }
  }

  /// After [Tls.ask] and [Tls.evaluate] the next [shake] goes on by itself.
  void judged() => _free = true;

  /// Reads into [buf], at most [n] bytes: the count, 0 at the end, -1 for an
  /// error of the socket, or [wait].
  int recv(Uint8List buf, int n) {
    Uint8List raw = _held;
    int from = _heldAt;
    int to = raw.length;
    if (!pending) {
      raw = _raw;
      from = 0;
      to = c.recv(_fd, raw, raw.length);
      if (to <= 0) return to;
    }
    int count = tls.read(raw, from, to, buf, n);
    _more = Tls.more;
    _keep(raw, from + Tls.used, to);
    // eg. the answer to a key update
    _take();
    if (count > 0) return count;
    if (count == Tls.wait) return wait;
    if (count == Tls.closed) return 0;
    throw _Broken(PgException('TLS error: ${tls.failure.message.trim()}'));
  }

  /// Encrypts all of [data] and sends what the socket takes, see [send].
  void write(Uint8List data) {
    if (!tls.write(data)) {
      Tls.outClear();
      throw _Broken(PgException('TLS error: ${tls.failure.message.trim()}'));
    }
    _take();
  }

  /// Sends the records that wait. False: the socket is full.
  bool send() {
    while (_waits) {
      int count = c.sendPartAt(_fd, _rest, _restAt, _rest.length - _restAt);
      if (count < 0) {
        int error = c.errno();
        if (c.isWait(error)) return false;
        throw _Broken(_Conn._talkError(error));
      }
      _restAt += count;
    }
    _rest = _none;
    _restAt = 0;
    return true;
  }

  void _keep(Uint8List raw, int at, int end) {
    if (at == end) {
      _held = _none;
      _heldAt = 0;
    } else if (identical(raw, _held)) {
      _heldAt = at;
    } else {
      _held = raw.sublist(at, end);
      _heldAt = 0;
    }
  }

  /// Takes the output of the last call: to the socket, or behind [_rest]. An
  /// error comes again at the next [send].
  void _take() {
    int size = Tls.outLength;
    if (size == 0) return;
    int sent = _waits ? 0 : max(0, c.sendNative(_fd, Tls.outData, size));
    if (sent < size) {
      int live = _rest.length - _restAt;
      _rest = Uint8List(live + size - sent)
        ..setRange(0, live, _rest, _restAt)
        ..setRange(live, live + size - sent, Tls.outBytes, sent);
      _restAt = 0;
    }
    Tls.outClear();
  }
}

/// Stops the query of a connection: a CancelRequest on a socket of its own, in
/// plain text, which the server takes on any connection.
abstract final class _CancelRequest {
  /// The longest wait for the server.
  static const Duration _wait = Duration(microseconds: _Conn._connectTime);

  /// Done when the server closed the socket: then the query got the cancel.
  /// Also done when it could not be sent. [key]: process id and secret.
  /// [to]: see [_Conn._address].
  static Future<void> send(String to, int port, Uint8List key) {
    InternetAddress address = InternetAddress(
      to,
      type: to.startsWith('/') ? InternetAddressType.unix : null,
    );
    // not in the zone of the app
    return Zone.root.run(() => _send(address, port, key));
  }

  static Future<void> _send(
    InternetAddress address,
    int port,
    Uint8List key,
  ) async {
    Socket? socket;
    try {
      socket = await Socket.connect(address, port, timeout: _wait);
      Uint8List message = Uint8List(8 + key.length)..setAll(8, key);
      ByteData.sublistView(message)
        ..setUint32(0, message.length)
        ..setUint32(4, 80877102);
      socket.add(message);
      await socket.drain<void>().timeout(_wait);
    } on Object {
      // the query goes on to its end, or the next cancel stops it
    } finally {
      socket?.destroy();
    }
  }
}
