part of '../pool.dart';

/// A buffer that grows, for the messages to the server. It writes the
/// parameters of a query as the server wants them.
class _ParamWriter {
  _ParamWriter([int size = _size]) : _out = Uint8List(size);

  Uint8List _out;
  late ByteData _outData = ByteData.sublistView(_out);
  int _len = 0;

  /// Nobody can change a value of the last [_tail]: no list, map or bytes.
  bool _fixed = true;

  static const int _size = 1 << 14;

  /// An empty buffer that is bigger than this is freed.
  static const int _big = 1 << 18;

  /// The longest part of a message. The length of a message has 31 bits.
  static const int _longest = 0x7fff0000;

  /// Empty again.
  void _reset() {
    _len = 0;
    if (_out.length > _big) {
      _out = Uint8List(_size);
      _outData = ByteData.sublistView(_out);
    }
  }

  /// The end of a Bind message: the formats, the values, and binary for all
  /// columns of the result. [binary]: see [_Request.binary].
  void _tail(List<Object?> values, Uint8List? binary) {
    int start = _len;
    int count = values.length;
    _fixed = binary == null;
    if (count > 0xffff) {
      throw ArgumentError.value(count, 'parameters', 'Must be at most 65535');
    }
    _ensure(4 + (binary == null ? 0 : 2 * count));
    // no formats: all values are text
    _outData.setUint16(_len, binary == null ? 0 : count);
    _len += 2;
    if (binary != null) {
      for (int i = 0; i < count; i++) {
        _outData.setUint16(_len, binary[i]);
        _len += 2;
      }
    }
    _outData.setUint16(_len, count);
    _len += 2;
    for (int i = 0; i < count; i++) {
      Object? v = values[i];
      _ensure(4);
      int at = _len;
      _len += 4;
      if (v == null) {
        _outData.setInt32(at, -1);
        continue;
      }
      if (v is Uint8List) {
        _bytes(v);
      } else {
        _text(v, false);
      }
      if (_len - start > _longest) {
        throw ArgumentError('The parameters are too big for one query');
      }
      _outData.setInt32(at, _len - at - 4);
    }
    _ensure(4);
    _outData.setUint32(_len, 0x00010001);
    _len += 4;
  }

  void _ensure(int extra) {
    int need = _len + extra;
    if (need <= _out.length) return;
    int size = _out.length * 2;
    while (size < need) {
      size *= 2;
    }
    _out = Uint8List(size)..setRange(0, _len, _out);
    _outData = ByteData.sublistView(_out);
  }

  void _bytes(List<int> b) {
    _ensure(b.length);
    _out.setRange(_len, _len + b.length, b);
    _len += b.length;
  }

  /// Writes [v] in the Postgres text format. [inArray]: as an item of an
  /// array literal, so strings get double quotes.
  void _text(Object? v, bool inArray) {
    if (v is String) {
      if (inArray) return _quoted(v);
      _bytes(utf8.encode(v));
    } else if (v is int) {
      _digits(v);
    } else if (v is double) {
      // NaN, Infinity and 1e+21 are all valid float text
      _bytes(v.toString().codeUnits);
    } else if (v is bool) {
      _bytes(v ? _true : _false);
    } else if (v is DateTime) {
      // ponytail: years before 1 AD are not supported
      String text = v.toUtc().toIso8601String();
      _bytes(inArray ? '"$text"'.codeUnits : text.codeUnits);
    } else if (v is Duration) {
      _digits(v.inMicroseconds);
      _bytes(' microseconds'.codeUnits);
    } else if (v is Map) {
      _fixed = false;
      if (inArray) return _quoted(json.encode(v));
      // one pass to UTF-8, with no String between
      _bytes(_jsonOut.convert(v));
    } else if (v is List && v is! Uint8List) {
      _fixed = false;
      _ensure(1);
      _out[_len++] = 0x7b; // {
      for (int i = 0; i < v.length; i++) {
        if (i > 0) _bytes(const <int>[0x2c]); // ,
        Object? item = v[i];
        if (item == null) {
          _bytes(_null);
        } else {
          _text(item, true);
        }
      }
      _bytes(const <int>[0x7d]); // }
    } else {
      throw ArgumentError.value(
        v,
        'parameters',
        'dox_postgres_native can not send a ${v.runtimeType}',
      );
    }
  }

  /// [v] in double quotes, with `\` before `"` and `\`: an array item.
  void _quoted(String v) {
    _bytes(
      utf8.encode('"${v.replaceAll(r'\', r'\\').replaceAll('"', r'\"')}"'),
    );
  }

  static final Uint8List _true = Uint8List.fromList('TRUE'.codeUnits);
  static final Uint8List _false = Uint8List.fromList('FALSE'.codeUnits);
  static final Uint8List _null = Uint8List.fromList('NULL'.codeUnits);
  static final JsonUtf8Encoder _jsonOut = JsonUtf8Encoder();

  /// Writes [v] as decimal text, without a String in between.
  void _digits(int v) {
    // the minus of the smallest int64 can not be flipped
    if (v == -0x8000000000000000) return _bytes('$v'.codeUnits);
    _ensure(20);
    Uint8List o = _out;
    int at = _len;
    if (v < 0) {
      o[at++] = 0x2d; // -
      v = -v;
    }
    int n = 1;
    for (int t = v; t >= 10; t ~/= 10) {
      n++;
    }
    for (int i = at + n - 1; i >= at; i--) {
      o[i] = 0x30 + v % 10;
      v ~/= 10;
    }
    _len = at + n;
  }
}
