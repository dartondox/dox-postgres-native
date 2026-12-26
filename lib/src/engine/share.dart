/// Who gets the connections of one pool.
library;

import 'dart:collection';
import 'dart:math' as math;

/// What one isolate (a link) has of a pool, and wants of it.
class Seat {
  Seat({this.ready = true});

  /// In [keep]: all.
  static const int noLimit = 1 << 30;

  /// The VM will say when the isolate ends. It gets no slot before that.
  bool ready;

  /// its slots, also the ones on the way to it
  int held = 0;

  /// the slots that it still wants for the requests in its queue
  int wanted = 0;

  /// None of the connections that it keeps can take the next request, now or
  /// after its current ones: all are in transactions or used alone.
  bool stuck = false;

  /// The pool was full for it, and it is still busy. It takes any slot that
  /// gets free. The link knows it too, by a `full` message.
  bool greedy = false;

  /// How many connections it uses. It gives the others back when they are free.
  int keep = noLimit;

  /// It gives back each connection that it did not use for some time.
  bool spare = false;

  /// Its requests wait in its queue until it has [have] and [wanted] slots. The
  /// slots on the way to it are not in [have].
  void want(int have, int wanted, {required bool stuck}) {
    this.wanted = math.max(0, wanted - math.max(0, held - have));
    this.stuck = stuck;
  }
}

/// The rules of the fair share. It has no socket and sends no message: the
/// keeper gives the slots that it names, and tells the links what changed.
class Shares {
  Shares(this.max);

  /// the most slots of all links
  final int max;

  /// The one that got a slot last is the last one.
  final Queue<Seat> seats = Queue<Seat>();

  /// The seat for the next free slot, or null.
  Seat? next() {
    for (Seat seat in seats) {
      if (seat.ready && seat.wanted > 0) return seat;
    }
    return null;
  }

  /// [seat] got a slot.
  void gave(Seat seat) {
    seat.held++;
    if (seat.wanted > 0) seat.wanted--;
    seats
      ..remove(seat)
      ..add(seat);
  }

  /// Sets the limits, after all free slots are given: a link that waits now
  /// needs one of another link. Gives the seats whose limits changed.
  List<Seat> limit() {
    int active = 0;
    int waiting = 0;
    for (Seat seat in seats) {
      if (seat.held > 0 || seat.wanted > 0) active++;
      if (seat.ready && seat.wanted > 0) waiting++;
    }
    List<Seat> changed = <Seat>[];
    for (Seat seat in seats) {
      int keep = Seat.noLimit;
      if (waiting > (seat.ready && seat.wanted > 0 ? 1 : 0)) {
        keep = math.max(seat.held - 1, max < active ? 0 : 1);
      }
      if (keep == seat.keep) continue;
      seat.keep = keep;
      changed.add(seat);
    }
    return changed;
  }
}
