import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:async/async.dart';
import 'package:phoenix_socket/phoenix_socket.dart';
import 'package:stream_channel/stream_channel.dart';
import 'package:test/test.dart';
import 'package:web_socket_channel/web_socket_channel.dart';

/// A local server that replies `ok` to every message whose event isn't in
/// [silent], or `error` if it is in [refused], and counts the joins it gets.
class _Server {
  _Server._(this._http) {
    _http.transform(WebSocketTransformer()).listen((client) {
      _client = client;
      client.listen((data) => _onMessage(client, data as String));
    });
  }

  static Future<_Server> start() async =>
      _Server._(await HttpServer.bind(InternetAddress.loopbackIPv4, 0));

  final HttpServer _http;
  final Set<String> silent = {};
  final Set<String> refused = {};
  final List<String> received = [];
  WebSocket? _client;

  int get joins => received.where((event) => event == 'phx_join').length;

  String get url => 'ws://127.0.0.1:${_http.port}/socket/websocket';

  Future<void> dropClient() async => _client?.close();

  Future<void> close() => _http.close(force: true);

  void _onMessage(WebSocket client, String data) {
    final [joinRef, ref, topic, event, _] = jsonDecode(data) as List<dynamic>;
    received.add(event as String);
    if (silent.contains(event)) return;
    client.add(jsonEncode([
      joinRef,
      ref,
      topic,
      'phx_reply',
      {
        'status': refused.contains(event) ? 'error' : 'ok',
        'response': <String, dynamic>{},
      },
    ]));
  }
}

/// A transport driven by the test, to end a connection with an error.
class _Transport extends StreamChannelMixin<dynamic>
    implements WebSocketChannel {
  _Transport(this._channel);

  final StreamChannel<dynamic> _channel;

  @override
  Stream<dynamic> get stream => _channel.stream;

  @override
  late final WebSocketSink sink = _TransportSink(_channel.sink);

  @override
  Future<void> get ready async {}

  @override
  int? get closeCode => null;

  @override
  String? get closeReason => null;

  @override
  String? get protocol => null;
}

class _TransportSink extends DelegatingStreamSink<dynamic>
    implements WebSocketSink {
  _TransportSink(super.sink);

  @override
  Future<dynamic> close([int? closeCode, String? closeReason]) => super.close();
}

Future<void> _until(bool Function() condition) async {
  final deadline = DateTime.now().add(const Duration(seconds: 5));
  while (!condition() && DateTime.now().isBefore(deadline)) {
    await Future<void>.delayed(const Duration(milliseconds: 10));
  }
  expect(condition(), isTrue);
}

/// Runs [body] and returns the errors nobody handled, up to a moment after it.
Future<List<Object>> _uncaughtIn(Future<void> Function() body) async {
  final errors = <Object>[];
  final done = Completer<void>();
  runZonedGuarded(() async {
    try {
      await body();
      await Future<void>.delayed(const Duration(milliseconds: 100));
      done.complete();
    } catch (error, stackTrace) {
      done.completeError(error, stackTrace);
    }
  }, (error, _) => errors.add(error));
  await done.future;
  return errors;
}

void main() {
  const timeout = Duration(milliseconds: 200);

  Future<(_Server, PhoenixSocket)> connect({
    Set<String> silent = const {},
  }) async {
    final server = await _Server.start();
    server.silent.addAll(silent);
    addTearDown(server.close);
    final socket = PhoenixSocket(
      server.url,
      socketOptions: PhoenixSocketOptions(
        // Long enough that no test sees a reconnect.
        reconnectDelays: const [Duration(minutes: 1)],
      ),
    );
    addTearDown(socket.dispose);
    await socket.connect();
    return (server, socket);
  }

  Future<void> drop(_Server server, PhoenixSocket socket) async {
    await server.dropClient();
    await _until(() => !socket.isConnected);
  }

  group('a closed channel waiting to rejoin', () {
    Future<(_Server, PhoenixSocket, PhoenixChannel)> closed() async {
      final (server, socket) = await connect(silent: {'phx_join'});
      final channel = socket.addChannel(topic: 'room:1');
      await expectLater(
        channel.join(timeout).future,
        throwsA(isA<ChannelTimeoutException>()),
      );
      expect(channel.state, PhoenixChannelState.errored);
      channel.close();
      return (server, socket, channel);
    }

    test('does not join again', () async {
      final (server, _, channel) = await closed();

      await Future<void>.delayed(timeout * 3);

      expect(server.joins, 1);
      expect(channel.state, PhoenixChannelState.closed);
    });

    test('leaves its topic to the channel that replaced it', () async {
      final (server, socket, _) = await closed();
      server.silent.clear();
      final replacement = socket.addChannel(topic: 'room:1');
      await replacement.join(timeout).future;

      await Future<void>.delayed(timeout * 3);

      expect(server.joins, 2);
      expect(socket.channels['room:1'], same(replacement));
      expect(replacement.state, PhoenixChannelState.joined);
    });
  });

  test('a channel closed while its join is refused does not join again',
      () async {
    final (server, socket) = await connect();
    server.refused.add('phx_join');
    final channel = socket.addChannel(topic: 'room:1');
    channel.messages.listen((_) => channel.close());

    final reply = await channel.join(timeout).future;
    expect(reply.isError, isTrue);
    await Future<void>.delayed(timeout * 3);

    expect(server.joins, 1);
    expect(channel.state, PhoenixChannelState.closed);
  });

  group('when the connection drops before the reply', () {
    test('the leave after a timed-out join raises no uncaught error', () async {
      final (server, socket) = await connect(silent: {'phx_join', 'phx_leave'});

      final uncaught = await _uncaughtIn(() async {
        final channel = socket.addChannel(topic: 'room:1');
        await expectLater(
          channel.join(timeout).future,
          throwsA(isA<ChannelTimeoutException>()),
        );
        await _until(() => server.received.contains('phx_leave'));
        await drop(server, socket);
      });

      expect(uncaught, isEmpty);
    });

    for (final closes in [false, true]) {
      test(
          'a leave nobody waits for raises no uncaught error'
          '${closes ? ', with the channel closed at once' : ''}', () async {
        final (server, socket) = await connect(silent: {'phx_leave'});

        final uncaught = await _uncaughtIn(() async {
          final channel = socket.addChannel(topic: 'room:1');
          await channel.join().future;
          channel.leave();
          if (closes) channel.close();
          await _until(() => server.received.contains('phx_leave'));
          await drop(server, socket);
        });

        expect(uncaught, isEmpty);
      });
    }

    test('a leave cut off by a socket error raises no uncaught error',
        () async {
      final transport = StreamChannelController<dynamic>();
      final received = <String>[];
      transport.foreign.stream.listen((data) {
        final [joinRef, ref, topic, event, _] = jsonDecode(data as String);
        received.add(event as String);
        if (event == 'phx_leave') return;
        transport.foreign.sink.add(jsonEncode([
          joinRef,
          ref,
          topic,
          'phx_reply',
          {'status': 'ok', 'response': <String, dynamic>{}},
        ]));
      });
      final socket = PhoenixSocket(
        'ws://localhost/socket',
        webSocketChannelFactory: (_) => _Transport(transport.local),
        socketOptions: PhoenixSocketOptions(
          reconnectDelays: const [Duration(minutes: 1)],
        ),
      );
      addTearDown(socket.dispose);
      await socket.connect();

      final uncaught = await _uncaughtIn(() async {
        final channel = socket.addChannel(topic: 'room:1');
        await channel.join().future;
        channel.leave();
        await _until(() => received.contains('phx_leave'));
        transport.foreign.sink.addError(WebSocketChannelException('reset'));
        await _until(() => !socket.isConnected);
      });

      expect(uncaught, isEmpty);
    });

    test('a caller waiting for a leave still gets the error', () async {
      final (server, socket) = await connect(silent: {'phx_leave'});
      final channel = socket.addChannel(topic: 'room:1');
      await channel.join().future;

      final left = expectLater(
        channel.leave().future,
        throwsA(isA<PhoenixException>()),
      );
      await _until(() => server.received.contains('phx_leave'));
      await drop(server, socket);

      await left;
    });

    test('an ordinary push nobody waits for still raises its error', () async {
      final (server, socket) = await connect(silent: {'ping'});

      final uncaught = await _uncaughtIn(() async {
        final channel = socket.addChannel(topic: 'room:1');
        await channel.join().future;
        channel.push('ping', {});
        await _until(() => server.received.contains('ping'));
        await drop(server, socket);
      });

      expect(uncaught, [isA<PhoenixException>()]);
    });
  });

  test('a leave that fails on a live connection still raises its error',
      () async {
    final (_, socket) = await connect();

    final uncaught = await _uncaughtIn(() async {
      final channel = socket.addChannel(topic: 'room:1');
      await channel.join().future;
      await Push(
        channel,
        event: PhoenixChannelEvent.leave,
        payload: () => throw StateError('not a lost connection'),
        timeout: timeout,
      ).send();
    });

    expect(uncaught, [isA<StateError>()]);
  });
}
