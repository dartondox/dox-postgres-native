part of '../pool.dart';

/// A request of another isolate. It keeps the messages of the server.
final class _Relay extends _Request {
  _Relay(this._asker, int kind, ParsedSql sql) : super(kind, null, sql, false);

  final Asker _asker;

  // ponytail: all rows in one block, and a copy on the way. The other isolate
  // makes all rows of a query at once too.
  /// null: no row yet, as for each commit
  OutBuffer? _rows;
  Uint8List? _failure;

  /// The DataRow in `b[at..end]`, with its head.
  void row(Uint8List b, int at, int end) =>
      (_rows ??= OutBuffer(1 << 10)).bytes(Uint8List.sublistView(b, at, end));

  /// The ErrorResponse in `b[at..end]`.
  void refused(Uint8List b, int at, int end) => _failure ??= b.sublist(at, end);

  @override
  void refuse(Object error) => _answer(error);

  @override
  void fail(Object error, [StackTrace? stack]) {
    _answer(error);
    _engine.less();
  }

  @override
  void complete() {
    _answer(null);
    _engine.less();
  }

  void _answer(Object? error) {
    bool works = error == null;
    OutBuffer? rows = _rows;
    _asker.answer(<Object?>[
      works ? (columns ?? stmt?.columns)?.head : null,
      works && rows != null ? rows.out.sublist(0, rows.len) : _none,
      works ? null : _failure,
      works || _failure != null
          ? null
          : (error is PgException ? error.message : '$error'),
    ]);
  }

  static final Uint8List _none = Uint8List(0);
}
