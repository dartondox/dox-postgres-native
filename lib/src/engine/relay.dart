part of '../pool.dart';

/// A request of another isolate. It keeps the messages of the server.
final class _Relay extends _Solo {
  /// [chunk]: null for one that is no [_Solo] there.
  _Relay(this._asker, int kind, ParsedSql sql, int? chunk)
    : alone = chunk != null,
      super._relayed(kind, sql, chunk ?? 0);

  final Asker _asker;

  @override
  final bool alone;

  /// Another one can be on the same connection, and a cancel would stop it.
  @override
  void cancel({bool soft = false}) {
    if (alone) super.cancel(soft: soft);
  }

  /// The other isolate gets the chunk, and says when it wants more.
  @override
  void suspend() {
    _asker.part(<Object?>[given ? null : _head, _takeRows()]);
    given = true;
    phase = _Solo.suspended;
    at = _engine.now;
  }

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

  Uint8List? get _head => (columns ?? stmt?.columns)?.head;

  Uint8List _takeRows() {
    OutBuffer? rows = _rows;
    if (rows == null) return _none;
    _rows = null;
    return rows.out.sublist(0, rows.len);
  }

  void _answer(Object? error) {
    bool works = error == null;
    _asker.answer(<Object?>[
      works && !given ? _head : null,
      works ? _takeRows() : _none,
      works ? null : _failure,
      works || _failure != null
          ? null
          : (error is PgException ? error.message : '$error'),
    ]);
  }

  static final Uint8List _none = Uint8List(0);
}
