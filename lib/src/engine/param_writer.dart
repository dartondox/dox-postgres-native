part of '../pool.dart';

/// Writes the parameters of a query as the server wants them.
base mixin _Params on OutBuffer {
  /// Nobody can change a value of the last [_tail]: no list, map or bytes.
  bool _fixed = true;

  /// The longest part of a message. The length of a message has 31 bits.
  static const int _longest = 0x7fff0000;

  /// The end of a Bind message: the formats, the values, and binary for all
  /// columns of the result. [binary]: see [_Request.binaryOf].
  void _tail(List<Object?> values, Uint8List? binary) {
    int start = len;
    int count = values.length;
    _fixed = binary == null;
    if (count > 0xffff) {
      throw ArgumentError.value(count, 'parameters', 'Must be at most 65535');
    }
    ensure(4 + (binary == null ? 0 : 2 * count));
    // no formats: all values are text
    outData.setUint16(len, binary == null ? 0 : count);
    len += 2;
    if (binary != null) {
      for (int i = 0; i < count; i++) {
        outData.setUint16(len, binary[i]);
        len += 2;
      }
    }
    outData.setUint16(len, count);
    len += 2;
    for (int i = 0; i < count; i++) {
      Object? v = values[i];
      ensure(4);
      int at = len;
      len += 4;
      if (v == null) {
        outData.setInt32(at, -1);
        continue;
      }
      if (v is Uint8List) {
        bytes(v);
      } else {
        _text(v, false);
      }
      if (len - start > _longest) {
        throw ArgumentError('The parameters are too big for one query');
      }
      outData.setInt32(at, len - at - 4);
    }
    ensure(4);
    outData.setUint32(len, 0x00010001);
    len += 4;
  }

  /// Writes [v] in the Postgres text format. [inArray]: as an item of an
  /// array literal, so strings get double quotes.
  void _text(Object? v, bool inArray) {
    if (v is String) {
      if (inArray) return _quoted(v);
      bytes(_utf8(v));
    } else if (v is int) {
      _digits(v);
    } else if (v is double) {
      // NaN, Infinity and 1e+21 are all valid float text
      bytes(v.toString().codeUnits);
    } else if (v is bool) {
      bytes(v ? _true : _false);
    } else if (v is DateTime) {
      // ponytail: years before 1 AD are not supported
      String text = v.toUtc().toIso8601String();
      bytes(inArray ? '"$text"'.codeUnits : text.codeUnits);
    } else if (v is Duration) {
      _digits(v.inMicroseconds);
      bytes(' microseconds'.codeUnits);
    } else if (v is Map) {
      _fixed = false;
      if (inArray) return _quoted(json.encode(v));
      // one pass to UTF-8, with no String between
      bytes(_jsonOut.convert(v));
    } else if (v is List && v is! Uint8List) {
      _fixed = false;
      ensure(1);
      out[len++] = 0x7b; // {
      for (int i = 0; i < v.length; i++) {
        if (i > 0) bytes(const <int>[0x2c]); // ,
        Object? item = v[i];
        if (item == null) {
          bytes(_null);
        } else {
          _text(item, true);
        }
      }
      bytes(const <int>[0x7d]); // }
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
    bytes(_utf8('"${v.replaceAll(r'\', r'\\').replaceAll('"', r'\"')}"'));
  }

  static Uint8List _utf8(String v) =>
      v.length < _longText ? sdk.utf8.encode(v) : utf8.encode(v);

  static final Uint8List _true = Uint8List.fromList('TRUE'.codeUnits);
  static final Uint8List _false = Uint8List.fromList('FALSE'.codeUnits);
  static final Uint8List _null = Uint8List.fromList('NULL'.codeUnits);
  static final JsonUtf8Encoder _jsonOut = JsonUtf8Encoder();

  /// Writes [v] as decimal text, without a String in between.
  void _digits(int v) {
    // the minus of the smallest int64 can not be flipped
    if (v == -0x8000000000000000) return bytes('$v'.codeUnits);
    ensure(20);
    Uint8List o = out;
    int at = len;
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
    len = at + n;
  }
}

/// The parameters of a request that waits.
final class _ParamWriter extends OutBuffer with _Params {}
