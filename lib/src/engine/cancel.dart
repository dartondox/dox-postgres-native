/// Stops a query from outside of its connection.
library;

import 'dart:async';
import 'dart:io';
import 'dart:typed_data';

/// Stops the query of a connection: a CancelRequest on a socket of its own, in
/// plain text, which the server takes on any connection.
abstract final class CancelRequest {
  /// The longest wait for the server. Shorter in the tests.
  static Duration wait = const Duration(seconds: 15);

  /// Done when the server closed the socket: then the query got the cancel.
  /// Also done when it could not be sent. An error after it was sent: it can
  /// still come, at any time, so the connection must not run another query.
  /// [key]: process id and secret.
  /// [to]: an IP address, or the path of a Unix socket.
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
    bool isSent = false;
    try {
      socket = await Socket.connect(address, port, timeout: wait);
      // It ends with the error of the write too, and an error that nobody hears
      // in the root zone ends the process.
      socket.done.ignore();
      Uint8List message = Uint8List(8 + key.length)..setAll(8, key);
      ByteData.sublistView(message)
        ..setUint32(0, message.length)
        ..setUint32(4, 80877102);
      isSent = true;
      socket.add(message);
      await socket.drain<void>().timeout(wait);
    } on Object {
      if (isSent) rethrow;
      // the query goes on to its end, or the next cancel stops it
    } finally {
      socket?.destroy();
    }
  }
}
