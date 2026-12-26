part of '../pool.dart';

/// What moves with a connection to another isolate: the cancel key and the
/// prepared statements, which the server still has. In one block of bytes, that
/// the keeper does not read.
///
/// The numbers have the byte order of the network. A length of -1 is null.
final class _StateReader {
  _StateReader(this._bytes) : _data = ByteData.sublistView(_bytes);

  final Uint8List _bytes;
  final ByteData _data;
  int _at = 0;

  bool get isDone => _at == _bytes.length;

  int number() {
    int value = _data.getInt64(_at);
    _at += 8;
    return value;
  }

  /// A view: the block is not copied again.
  Uint8List? bytes() {
    int length = number();
    if (length < 0) return null;
    int at = _at;
    _at += length;
    return Uint8List.sublistView(_bytes, at, _at);
  }

  Uint8List some() => bytes() ?? (throw const FormatException('no bytes'));
}

/// See [_StateReader].
final class _StateWriter extends _ParamWriter {
  void number(int value) {
    _ensure(8);
    _outData.setInt64(_len, value);
    _len += 8;
  }

  void bytes(Uint8List? value) {
    number(value == null ? -1 : value.length);
    if (value != null) _bytes(value);
  }

  TransferableTypedData take() => TransferableTypedData.fromList(<TypedData>[
    Uint8List.sublistView(_out, 0, _len),
  ]);
}
