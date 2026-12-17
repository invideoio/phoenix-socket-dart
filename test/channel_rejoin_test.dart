import 'dart:convert';
import 'dart:io';

import 'package:phoenix_socket/phoenix_socket.dart';
import 'package:test/test.dart';

/// A local server that replies `ok` to everything except the joins whose
/// number, counting from 1, is in [silentJoins].
class _Server {
  _Server._(this._http, this._silentJoins) {
    _http.transform(WebSocketTransformer()).listen((client) {
      _client = client;
      client.listen((data) => _onMessage(client, data as String));
    });
  }

  static Future<_Server> start({required Set<int> silentJoins}) async =>
      _Server._(
        await HttpServer.bind(InternetAddress.loopbackIPv4, 0),
        silentJoins,
      );

  final HttpServer _http;
  final Set<int> _silentJoins;
  WebSocket? _client;
  int joins = 0;

  String get url => 'ws://127.0.0.1:${_http.port}/socket/websocket';

  Future<void> dropClient() async => _client?.close();

  Future<void> close() => _http.close(force: true);

  void _onMessage(WebSocket client, String data) {
    final [joinRef, ref, topic, event, _] = jsonDecode(data) as List<dynamic>;
    if (event == 'phx_join' && _silentJoins.contains(++joins)) return;
    client.add(jsonEncode([
      joinRef,
      ref,
      topic,
      'phx_reply',
      {'status': 'ok', 'response': <String, dynamic>{}},
    ]));
  }
}

Future<void> _until(bool Function() condition) async {
  final deadline = DateTime.now().add(const Duration(seconds: 5));
  while (!condition() && DateTime.now().isBefore(deadline)) {
    await Future<void>.delayed(const Duration(milliseconds: 20));
  }
}

void main() {
  const joinTimeout = Duration(milliseconds: 100);

  Future<(_Server, PhoenixChannel)> connect(Set<int> silentJoins) async {
    final server = await _Server.start(silentJoins: silentJoins);
    addTearDown(server.close);
    final socket = PhoenixSocket(
      server.url,
      socketOptions: PhoenixSocketOptions(
        reconnectDelays: const [Duration(milliseconds: 20)],
      ),
    );
    addTearDown(socket.dispose);
    await socket.connect();
    return (server, socket.addChannel(topic: 'room:1'));
  }

  Future<void> expectJoinedAndUsable(PhoenixChannel channel) async {
    await _until(() => channel.state == PhoenixChannelState.joined);
    expect(channel.state, PhoenixChannelState.joined);
    final reply =
        await channel.push('ping', {}, const Duration(seconds: 5)).future;
    expect(reply.isOk, isTrue);
  }

  for (final silentJoins in [
    {1},
    {1, 2},
  ]) {
    test('a channel joins after ${silentJoins.length} join(s) timed out',
        () async {
      final (_, channel) = await connect(silentJoins);

      await expectLater(
        channel.join(joinTimeout).future,
        throwsA(isA<ChannelTimeoutException>()),
      );

      await expectJoinedAndUsable(channel);
    });
  }

  test('a joined channel rejoins when the rejoin after a drop times out',
      () async {
    final (server, channel) = await connect({2});
    await channel.join(joinTimeout).future;

    await server.dropClient();
    await _until(() => server.joins >= 3);

    expect(server.joins, greaterThanOrEqualTo(3));
    await expectJoinedAndUsable(channel);
  });
}
