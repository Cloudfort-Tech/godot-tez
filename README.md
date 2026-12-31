# Tez SDK for Godot (Summer engine)

Realtime multiplayer client for [Tez](https://tez.cloudfort.ir), written in
pure GDScript — no native plugins, no FFI, works in desktop, mobile and web
exports. This is the Godot member of the Tez SDK family (Unity, .NET, Unreal,
JS/TS, PHP), speaking the identical wire protocol as the Rust engine.

> The Summer engine is Godot-compatible, so the same addon works in both.

## Install

Copy `addons/tez/` into your project and enable it in
**Project → Project Settings → Plugins** (registers `TezClient` and
`TezChannels` as node types). Or just drop the scripts anywhere — every
class is a plain `class_name` script.

## Quick start

```gdscript
var client := TezClient.new()
add_child(client)

client.host = "your-tez-server:9000"      # raw UDP (desktop/mobile)
# client.host = "wss://tez.cloudfort.ir/tez"  # WS tunnel (web, UDP-hostile nets)
client.token = "tez-godot-client"       # or 48-byte v1 / opaque v2 bytes
client.room = "my-room"                 # auto-join after handshake
client.connected.connect(func(peer_id, tick_rate): print("welcome ", peer_id))
client.join_succeeded.connect(func(room, name): client.send_data(1, {"hi": 1}))
client.player_joined.connect(func(peer): add_player(peer))
client.snapshot_received.connect(func(tick, deltas): interpolate(deltas))
client.start()
```

Movement, per frame:

```gdscript
client.send_input(velocity_2d, facing_radians)   # unreliable, engine-timed
```

Room traffic, reliable and sender-excluded:

```gdscript
client.send_action(kind, target_peer)
client.send_chat("hello")
client.send_data(kind, any_json_value)     # native Custom message
client.send_binary_data(kind, bytes)       # chunk beyond ~1176 B yourself
```

Smooth rendering without touching snapshots — the built-in world mirror
interpolates (2D and 3D) and the predictor hides your own latency:

```gdscript
var view := client.world.ensure(peer)
var pose: Dictionary = view.sample_interpolated(client.network_time() - 0.1, 0.2)
# pose = { pos: Vector2, facing: float }   # or sample_interpolated_3d(...)
client.predictor.integrate(my_vel, delta)
client.predictor.reconcile(view.position, view.facing, delta)
```

## Feature parity

| Capability | Status |
| --- | --- |
| Binary wire protocol v2 (magic `0x07E2`) — byte-identical to Rust/Unity/JS | ✅ `tez_wire.gd` |
| Hello/Welcome handshake with retries + timeout | ✅ `tez_client.gd` |
| JoinRoom retries, leave, auto-rejoin on reconnect/redirect | ✅ |
| Unreliable input, 3D delta snapshots (pos/vel/facing/pos3d/vel3d/quat/scale) | ✅ |
| Reliable action/chat/Custom with ack-windowed retransmission | ✅ |
| Cumulative AckTracker (stops the engine's 200 ms retransmit loop) | ✅ `tez_ack.gd` |
| Ping/Pong RTT measurement | ✅ |
| `RoomRedirect` following (WS repoint control frame / UDP rebind) with loop cap | ✅ |
| Reconnect with exponential backoff + full re-handshake | ✅ |
| Raw UDP transport (`PacketPeerUDP`) | ✅ `tez_transport_udp.gd` |
| WebSocket bridge tunnel (`ws://`/`wss://`, binary frame = one datagram) | ✅ `tez_transport_ws.gd` |
| World mirror + interpolation buffers (2D/3D) | ✅ `tez_world.gd` |
| Local player prediction | ✅ `tez_predictor.gd` |
| Legacy chat-envelope data channel (JSON + base64) | ✅ `tez_data.gd` |
| Pusher-compatible Channels: public/private/presence, auth grants, heartbeat, gap-detected reconnect | ✅ `tez_channels.gd` |
| HMAC-SHA256 v1 token minting/verification (dev/LAN) | ✅ `tez_token.gd` |
| Per-app v2 tokens | pass opaque `token_bytes` from your backend |
| Stats (`packets_in/out`, `bytes_in/out`, errors) | ✅ |

## Which transport?

| Export target | Transport | Endpoint |
| --- | --- | --- |
| Desktop / mobile | `udp` | `your-tez-server:9000` (raw UDP, not behind a CDN) |
| Web (browser) | `ws` | `wss://tez.cloudfort.ir/tez` or your own bridge |
| UDP-hostile networks | `ws` | same bridge URL |

`protocol = "auto"` picks `ws` when `host` is a `ws://`/`wss://` URL.
Bridges follow the shared contract: one binary WebSocket frame = exactly one
raw Tez datagram; text frames are the JSON control channel
(`{"type":"tez:repoint","addr":"host:port"}` makes the bridge re-bind its UDP
leg, so cluster redirects work from a browser too).

## Channels (lobby-side pub/sub)

`TezChannels` is the second, independent layer — a Pusher-compatible WebSocket
on `/v1/channels/ws?key=<api_key>`. It is **downlink-only**: publish from your
server with `POST /v1/channels/events` (HMAC). Use it for lobbies, matchmaking
and game-agnostic fan-out; use `TezClient` for the realtime room itself.

```gdscript
var ch := TezChannels.new()
ch.url = "https://tez.cloudfort.ir"
ch.api_key = "<public app key>"
ch.auth_url = "https://your.game/api/broadcasting/auth"  # server-signed grants
add_child(ch)
ch.connect_now()
ch.subscribe("lobby-updates")
ch.event_received.connect(func(channel, event, data, id): ...)
```

Presence channels need `user_id`/`user_info` in your auth endpoint's grant
response; see the header notes in `tez_channels.gd` for the exact contract.

## Auth

With an `--auth-key` engine, the Hello token must be a 48-byte v1 HMAC token
(`nonce u64 | expiry u64 | HMAC-SHA256`) or a per-app v2 token:

```gdscript
client.token_bytes = TezToken.mint(SERVER_SHARED_KEY, 3600)   # dev only!
```

Never ship signing keys in shipped builds — mint tokens in your login service
and hand the bytes to the client; `token_bytes` accepts any opaque bytes
(v2 included).

## Limits you must design around

- One datagram per send, never fragmented: **payload ≤ ~1176 bytes**
  (`TezClient.MAX_CUSTOM_BYTES`). Chunk large snapshots yourself.
- Channel event frames cap around **65 KB** server-side.
- The engine evicts peers silent for 10 s; the client pings every 2 s.
- Room names: `[A-Za-z0-9_-]{1,32}` recommended.

## Examples & tests

- `examples/tez_demo.tscn` — connect, join, WASD movement, interpolated peer
  rendering, chat/action/data on key presses.
- Offline conformance tests (wire vectors, RFC 4231 HMAC, ack windows,
  address parsing):

  ```sh
  godot --headless --script tests/test_sdk.gd
  ```

  Expect `passed N, failed 0`.

## Layout

```
addons/tez/
  tez_client.gd      session state machine, signals, redirect/reconnect
  tez_wire.gd        binary protocol codec (byte-exact vs Rust)
  tez_ack.gd         cumulative ack tracker
  tez_world.gd       world mirror + interpolation buffers
  tez_predictor.gd   local-player prediction
  tez_data.gd        legacy chat envelopes
  tez_token.gd       HMAC v1 token mint/verify
  tez_transport.gd       transport interface
  tez_transport_udp.gd   raw UDP
  tez_transport_ws.gd    bridge tunnel
  tez_channels.gd    Pusher-compatible channels layer
examples/ …          playable demo
tests/test_sdk.gd    offline conformance suite
```

## License

MIT, see [LICENSE](LICENSE).
