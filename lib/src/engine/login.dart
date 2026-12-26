import 'dart:convert';
import 'dart:math';
import 'dart:typed_data';

import 'package:crypto/crypto.dart';
import 'package:dox_postgres_native/src/exceptions.dart';
import 'package:saslprep/saslprep.dart';

/// Where to connect, and as who.
class LoginConfig {
  LoginConfig({
    required this.host,
    required this.port,
    required this.user,
    required this.password,
    required this.database,
    required this.options,
    this.applicationName,
  }) {
    for (String? text in <String?>[
      user,
      password,
      database,
      options,
      applicationName,
    ]) {
      if (text != null && text.contains('\x00')) {
        throw ArgumentError('dox_postgres_native: bad connection config');
      }
    }
    if (port < 0 || port > 0xffff) {
      throw ArgumentError.value(port, 'port', 'Must be 0 to 65535');
    }
  }

  final String host;
  final int port;
  final String user;
  final String password;
  final String database;
  final String options;
  final String? applicationName;

  /// The salted password of the last SCRAM login. All connections of a pool
  /// get the same salt, and to make it takes some milliseconds.
  String _saltedFor = '';
  List<int> _salted = const <int>[];

  /// An error that says the host and port, so a wrong one is easy to see.
  /// Never the password.
  PgException error(Object why) =>
      PgException('error connecting to server at "$host", port $port: $why');

  /// A failed TLS handshake, like [error].
  PgException tlsError(Object why) => PgException(
    'error performing TLS handshake with server at "$host", port $port: $why',
  );

  /// The password for SCRAM: normalized (SASLprep), as the server did it with
  /// the text of CREATE ROLE. One that SASLprep does not allow stays as it is,
  /// also in the server.
  Uint8List _scramPassword() {
    Uint8List raw = utf8.encode(password);
    // ASCII never changes
    if (raw.length == password.length) return raw;
    try {
      String text = Saslprep.saslprep(password);
      return text.isEmpty ? raw : utf8.encode(text);
    } on Object {
      return raw;
    }
  }
}

/// The login of one connection: trust, a clear text password, MD5 or
/// SCRAM-SHA-256.
class Login {
  Login(this._config);

  final LoginConfig _config;

  static final Random _random = Random.secure();
  static const String _method = 'SCRAM-SHA-256';

  /// `n,,`: no channel binding
  static const String _gs2 = 'n,,';

  /// PBKDF2 blocks the isolate, and the server says how many rounds.
  static const int _maxRounds = 1000000;

  // The steps of SCRAM. Each message of the server is for one of them.
  static const int _none = 0;
  static const int _first = 1;
  static const int _last = 2;
  static const int _done = 3;
  int _step = _none;

  /// The server said AuthenticationOk. Only then it can be ready.
  bool get isDone => _isDone;
  bool _isDone = false;

  String _nonce = '';
  List<int> _serverSignature = const <int>[];

  /// The first message.
  Uint8List startup() {
    BytesBuilder out = BytesBuilder();
    // protocol 3.0
    out.add(const <int>[0, 3, 0, 0]);
    Map<String, String> settings = <String, String>{
      'client_encoding': 'UTF8',
      'user': _config.user,
      'database': _config.database,
      'options': _config.options,
      'application_name': ?_config.applicationName,
    };
    for (MapEntry<String, String> e in settings.entries) {
      out
        ..add(utf8.encode(e.key))
        ..addByte(0)
        ..add(utf8.encode(e.value))
        ..addByte(0);
    }
    out.addByte(0);
    return _framed(null, out.takeBytes());
  }

  /// The answer to an Authentication message, or null when it needs none.
  /// [body]: the message after its length.
  Uint8List? answer(Uint8List body) {
    if (body.length < 4) throw _config.error('bad message in the login');
    int code = ByteData.sublistView(body).getUint32(0);
    Uint8List data = Uint8List.sublistView(body, 4);
    switch (code) {
      case 0:
        // a server that skips the end of SCRAM did not prove that it knows
        // the password
        if (_step != _none && _step != _done) throw _outOfOrder();
        _isDone = true;
        return null;
      case 3:
        return _password(utf8.encode(_config.password));
      case 5:
        if (data.length < 4) throw _config.error('bad message in the login');
        return _password(ascii.encode(_md5(Uint8List.sublistView(data, 0, 4))));
      case 10:
        return _scramStart(data);
      case 11:
        return _scramProof(data);
      case 12:
        _scramEnd(data);
        return null;
      default:
        throw _config.error('auth method $code is not supported');
    }
  }

  /// A message that the server can not send at this step.
  PgException _outOfOrder() => _config.error('SASL out of order');

  Uint8List _password(List<int> text) => _framed(0x70, <int>[...text, 0]); // p

  /// `md5` + md5(md5(password + user) + salt)
  String _md5(Uint8List salt) {
    Digest inner = md5.convert(utf8.encode(_config.password + _config.user));
    return 'md5${md5.convert(<int>[...ascii.encode('$inner'), ...salt])}';
  }

  Uint8List _scramStart(Uint8List data) {
    if (_step != _none) throw _outOfOrder();
    List<String> methods = utf8
        .decode(data, allowMalformed: true)
        .split('\x00');
    if (!methods.contains(_method)) {
      throw _config.error(
        'the server wants a SASL method that is not supported',
      );
    }
    _step = _first;
    _nonce = base64.encode(<int>[
      for (int i = 0; i < 18; i++) _random.nextInt(256),
    ]);
    List<int> message = ascii.encode('$_gs2$_firstBare');
    Uint8List length = Uint8List(4);
    ByteData.sublistView(length).setUint32(0, message.length);
    return _framed(0x70, <int>[
      ...ascii.encode(_method),
      0,
      ...length,
      ...message,
    ]);
  }

  /// The server knows the user from the startup message.
  String get _firstBare => 'n=,r=$_nonce';

  Uint8List _scramProof(Uint8List data) {
    if (_step != _first) throw _outOfOrder();
    _step = _last;
    String challenge = utf8.decode(data, allowMalformed: true);
    Map<String, String> fields = _fields(challenge);
    String nonce = fields['r'] ?? '';
    int rounds = int.tryParse(fields['i'] ?? '') ?? 0;
    List<int> salt = _decode(fields['s']);
    if (!nonce.startsWith(_nonce) ||
        nonce.length == _nonce.length ||
        salt.isEmpty ||
        rounds < 1 ||
        rounds > _maxRounds) {
      throw _config.error('bad SCRAM message');
    }
    List<int> salted = _saltedPassword(salt, rounds);
    List<int> clientKey = _hmac(salted, ascii.encode('Client Key'));
    String unproved = 'c=${base64.encode(ascii.encode(_gs2))},r=$nonce';
    List<int> signed = utf8.encode('$_firstBare,$challenge,$unproved');
    List<int> proof = _hmac(sha256.convert(clientKey).bytes, signed);
    for (int i = 0; i < clientKey.length; i++) {
      proof[i] ^= clientKey[i];
    }
    _serverSignature = _hmac(_hmac(salted, ascii.encode('Server Key')), signed);
    return _framed(0x70, utf8.encode('$unproved,p=${base64.encode(proof)}'));
  }

  void _scramEnd(Uint8List data) {
    if (_step != _last) throw _outOfOrder();
    Map<String, String> fields = _fields(
      utf8.decode(data, allowMalformed: true),
    );
    List<int> signature = _decode(fields['v']);
    int different = signature.length ^ _serverSignature.length;
    for (int i = 0; different == 0 && i < signature.length; i++) {
      different |= signature[i] ^ _serverSignature[i];
    }
    if (different != 0) {
      throw _config.error('the server does not know the password (SCRAM)');
    }
    _step = _done;
  }

  /// `a=1,b=2`. A value can have a `=`.
  static Map<String, String> _fields(String message) => <String, String>{
    for (String part in message.split(','))
      if (part.length > 1 && part[1] == '=') part[0]: part.substring(2),
  };

  static List<int> _decode(String? text) {
    try {
      return base64.decode(text ?? '');
    } on FormatException {
      return const <int>[];
    }
  }

  /// A copy, because the bytes of a [Digest] can not change.
  static List<int> _hmac(List<int> key, List<int> data) =>
      Uint8List.fromList(Hmac(sha256, key).convert(data).bytes);

  /// PBKDF2 with one block.
  List<int> _saltedPassword(List<int> salt, int rounds) {
    String key = '$rounds ${base64.encode(salt)}';
    if (_config._saltedFor == key) return _config._salted;
    Hmac hmac = Hmac(sha256, _config._scramPassword());
    List<int> last = hmac.convert(<int>[...salt, 0, 0, 0, 1]).bytes;
    Uint8List out = Uint8List.fromList(last);
    for (int round = 1; round < rounds; round++) {
      last = hmac.convert(last).bytes;
      for (int i = 0; i < out.length; i++) {
        out[i] ^= last[i];
      }
    }
    _config
      .._saltedFor = key
      .._salted = out;
    return out;
  }

  /// A message: its type (the first one has none), its length, [body].
  static Uint8List _framed(int? type, List<int> body) {
    int at = type == null ? 0 : 1;
    Uint8List out = Uint8List(at + 4 + body.length);
    if (type != null) out[0] = type;
    ByteData.sublistView(out).setUint32(at, 4 + body.length);
    out.setAll(at + 4, body);
    return out;
  }
}
