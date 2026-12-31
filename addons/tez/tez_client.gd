class_name TezClient
extends Node

## TezClient — realtime client for the Tez UDP engine, speaking the same wire
## protocol as the Rust server, the Unity/.NET/Unreal SDKs and the JS SDK
## (port of `src/client.ts`). Game-agnostic: the authoritative state model is
## planar pos/vel/facing plus optional 3D fields, and the typed Custom channel
## carries any payload (board moves, VR transforms, service signals...).
##
## Session behaviour (parity with the JS SDK, which mirrors driver.rs):
##   • Hello is retried every hello_retry_ms until Welcome or
##     handshake_timeout_ms.
##   • Reliable server packets are acked immediately (cumulative bitmask),
##     stopping the engine's 200 ms retransmission loop.
##   • Reliable client sends are retransmitted until the engine's Ack covers
##     them (max_retransmits attempts, retransmit_interval_ms cadence).
##   • Pings every ping_interval_ms; the engine evicts peers silent for 10 s.
##   • JoinRoom retries on timeout (the engine only rejects full rooms).
##   • RoomRedirect is followed transparently: the transport rebinds to the
##     new node, the handshake restarts, the remembered room is re-joined.
##     Loops are cut off after max_redirects hops.
##   • Server silence / transport loss → reconnect with exponential backoff
##     (reconnect_max attempts, reconnect_delay_ms base) and a full
##     re-handshake + auto re-join; exhaustion emits
##     disconnected(RECONNECT_FAILED).
##
## Two carriers, chosen by `protocol`:
##   "udp" — raw datagrams to host:port (desktop/mobile exports; not web).
##   "ws"  — the same binary frames tunneled through a TezBridge WebSocket
##           (wss://host/tez), which works everywhere including web exports
##           and survives UDP-hostile networks. "auto" picks ws when `host`
##           is a ws:// or wss:// URL, otherwise udp.
##
## Godot idiom over the JS design: promises become signals —
## start()/join_room() resolve through `connected`/`disconnected` and
## `join_succeeded`/`join_failed`. Drive the client by keeping it in the
## scene tree (it polls in _process).

# ── states (ordering is significant, mirrors TezClientState) ───────────────
enum State { IDLE, CONNECTING, CONNECTED, JOINED_ROOM, REDIRECTING, RECONNECTING, DISCONNECTED }

enum DisconnectReason {
	REQUESTED,
	HANDSHAKE_TIMEOUT,
	SERVER_SILENCE,
	TRANSPORT_ERROR,
	RECONNECT_FAILED,
	REDIRECT_LOOP,
	REDIRECT_UNSUPPORTED,
}

const LEAVE_VOLUNTARY := TezWire.LEAVE_VOLUNTARY
const LEAVE_TIMEOUT := TezWire.LEAVE_TIMEOUT

## Engine caps one Custom payload around MAX_PACKET minus headers; larger
## game-state blobs must be chunked by the game (or routed through
## TezChannels' server-side publish, which has its own ~65 KB frame cap).
const MAX_CUSTOM_BYTES := TezWire.MAX_PACKET - 24

# ── configuration ──────────────────────────────────────────────────────────
## Engine address: "host:port" for UDP, or "ws://"/"wss://host[:port][/path]"
## for the bridge tunnel (scheme alone also selects protocol "auto").
@export var host := "127.0.0.1:9000"
## "auto" | "udp" | "ws"
@export_enum("auto", "udp", "ws") var protocol := "auto"
## Bridge URL override used when protocol resolves to "ws".
## Default: ws://<host>:<port>/tez.
@export var bridge_url := ""
## Handshake token text (dev/open servers accept any bytes). With an auth key
## configured, mint a v1 token via TezToken or — for per-app v2 — fetch the
## opaque bytes from your backend and set token_bytes instead.
@export var token := "tez-godot-client"
@export var token_bytes: PackedByteArray = PackedByteArray()
## Room joined automatically after every successful handshake.
@export var room := ""
@export var handshake_timeout_ms := 10000.0
@export var hello_retry_ms := 500.0
@export var ping_interval_ms := 2000.0
@export var server_silence_timeout_ms := 8000.0
@export var join_timeout_ms := 5000.0
@export var join_attempts := 3
@export var retransmit_interval_ms := 200.0
@export var max_retransmits := 8
@export var max_redirects := 4
## Reconnect attempts per loss episode; 0 disables reconnect.
@export var reconnect_max := 3
## Base exponential backoff: attempt N waits base * 2^(N-1) ms.
@export var reconnect_delay_ms := 500.0
## Connect as soon as the node enters the tree.
@export var auto_start := false
@export var debug_log := false

## Optional factory `func(target: Dictionary) -> TezTransport`. Used for
## redirect hops and reconnects; exotic setups can map an addr to a
## per-node bridge URL. Leave unset for the built-in udp/ws transports.
## (Not @export: Godot's inspector cannot serialize a Callable.)
var create_transport := Callable()

# ── session state ──────────────────────────────────────────────────────────
## Snapshot mirror of the room's players + interpolation buffers.
var world := TezWorldMirror.new()
## Optional local-player movement predictor.
var predictor := TezPredictor.new()

var transport: TezTransport = null
var client_state := State.IDLE
var peer_id := 0
var tick_rate := 0
var room_id := 0
var room_name := ""
var rtt_ms := 0.0

# Stats.
var packets_in := 0
var packets_out := 0
var bytes_in := 0
var bytes_out := 0
var decode_errors := 0
var send_errors := 0

# ── signals ────────────────────────────────────────────────────────────────
signal connected(peer_id: int, tick_rate: int)
signal join_succeeded(room: int, player_name: String)
signal join_failed(player_name: String)
signal left_room(room: int, player_name: String)
signal disconnected(reason: DisconnectReason, detail: String)
signal redirected(addr: String)
signal reconnecting(attempt: int)
signal player_joined(peer: int)
signal player_left(peer: int, reason: int)
signal player_action(peer: int, kind: int, target: int)
signal player_chat(peer: int, text: String)
## JSON payload received over the Custom channel (or a legacy envelope).
signal data_received(peer: int, kind: int, payload: Variant)
## Non-JSON binary payload (Custom channel / legacy envelope bytes).
signal binary_data_received(peer: int, kind: int, data: PackedByteArray)
## Raw Custom event (kind + bytes) before JSON interpretation.
signal custom_event(peer: int, room: int, kind: int, data: PackedByteArray)
signal snapshot_received(tick: int, deltas: Array)
signal pong(rtt: float)
## Bridge control-channel text frame (lobby glue; empty for UDP).
signal control_message(text: String)
signal client_error(message: String)

# ── internals ──────────────────────────────────────────────────────────────
var _running := false
var _t0 := 0.0
var _tick_acc := 0.0
var _connect_started_at := 0.0
var _hello_sent_at := -1.0
var _join_sent_at := -1.0
var _last_server_packet_at := 0.0
var _last_ping_sent_at := -1.0
var _last_ping_token := 0
var _join_attempt_count := 0
var _reliable_seq := 0
var _pending_reliable := {}
var _ack_tracker := TezAckTracker.new()
var _pending_room_name := ""
var _joined := false
var _redirect_hops := 0
var _redirect_started_at := -1.0
var _reconnect_attempt := 0
var _reconnect_due_at := -1.0
## Round trip estimate (s) that paces retransmissions on slow links.
var _resend_rtt := 0.0
var _first_hello_at := -1.0
var _current_target := {}
var _rebinding := false
var _rebind_token := 0
var _await_open := -1
var _last_transport_state := TezTransport.State.CLOSED


func _ready() -> void:
	set_process(true)


func _exit_tree() -> void:
	# Leaving the tree kills the loop; close cleanly so the engine frees the
	# peer promptly instead of waiting out its silence eviction.
	if _running:
		disconnect_now("node removed from tree")


# ── public surface ─────────────────────────────────────────────────────────
## Open the transport and start the handshake. Progress arrives through the
## `connected` / `disconnected` signals. Returns false when the call itself
## was rejected (bad address, already running).
func start() -> bool:
	if client_state != State.IDLE and client_state != State.DISCONNECTED:
		push_warning("TezClient.start() called while already %s" % State.keys()[client_state])
		return false
	var target := _resolve_target()
	if target.is_empty():
		_fail_internal(DisconnectReason.TRANSPORT_ERROR, "cannot parse host '%s'" % host)
		return false
	_current_target = target
	_running = true
	client_state = State.CONNECTING
	_t0 = _now()
	# Timers count seconds since _t0.
	_connect_started_at = 0.0
	_last_server_packet_at = 0.0
	_hello_sent_at = -1.0
	_reliable_seq = 0
	_reset_session()
	_redirect_hops = 0
	_reconnect_attempt = 0
	_reconnect_due_at = -1.0
	_rebinding = false
	_pending_room_name = room
	if not _attach_transport(_make_transport(target)):
		return false
	return true


## Join (or create) a room by name; resolves via join_succeeded/join_failed.
func join_room(name: String) -> bool:
	if not _online():
		push_warning("TezClient.join_room() before start() completed")
		return false
	_pending_room_name = name
	_join_attempt_count = 0
	_send_join()
	return true


func leave_room() -> void:
	if not _online() or room_id == 0:
		return
	_send_raw({"type": "leaveRoom"}, _next_reliable_seq())
	var old_room := room_id
	var old_name := room_name
	room_id = 0
	room_name = ""
	_joined = false
	_pending_room_name = ""
	_join_sent_at = -1.0
	world.clear()
	client_state = State.CONNECTED
	left_room.emit(old_room, old_name)


## Unreliable movement sample: desired velocity (units/s) + facing (radians).
## Send at a fixed cadence; the engine queues inputs to its tick boundary.
func send_input(vel: Vector2, facing: float) -> void:
	if not _online():
		return
	_send_raw({"type": "input", "vel": vel, "facing": facing}, 0)


## Reliable gameplay action (fire, cast, interact...). Relayed to the room
## except the sender.
func send_action(kind: int, target: int) -> void:
	if client_state != State.JOINED_ROOM:
		return
	_send_raw({"type": "action", "actionKind": kind, "target": target}, _next_reliable_seq())


## Reliable chat. The relay excludes the sender — echo locally if you need it.
func send_chat(text: String) -> void:
	if client_state != State.JOINED_ROOM:
		return
	if text != "" and text[0] == char(0):
		return  # NUL prefix is reserved for data envelopes
	_send_raw({"type": "chat", "text": text}, _next_reliable_seq())


## Reliable structured payload (any JSON-serializable value) over the native
## Custom message. Chunk anything beyond MAX_CUSTOM_BYTES yourself.
func send_data(kind: int, payload: Variant) -> void:
	if client_state != State.JOINED_ROOM:
		return
	var bytes := JSON.stringify(payload).to_utf8_buffer()
	if bytes.size() > MAX_CUSTOM_BYTES:
		client_error.emit("send_data payload %d bytes exceeds %d; chunk it" % [bytes.size(), MAX_CUSTOM_BYTES])
		return
	_send_raw({"type": "custom", "customKind": kind, "data": bytes}, _next_reliable_seq())


## Reliable binary payload over the native Custom message.
func send_binary_data(kind: int, bytes: PackedByteArray) -> void:
	if client_state != State.JOINED_ROOM:
		return
	if bytes.size() > MAX_CUSTOM_BYTES:
		client_error.emit("send_binary_data payload %d bytes exceeds %d; chunk it" % [bytes.size(), MAX_CUSTOM_BYTES])
		return
	_send_raw({"type": "custom", "customKind": kind, "data": bytes}, _next_reliable_seq())


## Bridge control-channel text frame (WS tunnel only).
func send_control(text: String) -> void:
	if transport != null:
		transport.send_control(text)


func disconnect_now(detail := "requested") -> void:
	if not _running and client_state == State.DISCONNECTED:
		return
	_running = false
	_close_transport()
	if client_state != State.DISCONNECTED:
		client_state = State.DISCONNECTED
		world.clear()
		disconnected.emit(DisconnectReason.REQUESTED, detail)
	_log("disconnected (%s)" % detail)


## Monotonic seconds since the handshake began — the timeline snapshots use.
func network_time() -> float:
	return _now() - _t0


# ── loop ───────────────────────────────────────────────────────────────────
func _process(delta: float) -> void:
	if transport == null:
		return
	transport.poll()
	# Drain everything the socket delivered this frame before deciding.
	var datagrams: Array = transport.inbox
	transport.inbox = []
	for raw in datagrams:
		_on_datagram(raw)
	var controls: Array = transport.control_inbox
	transport.control_inbox = []
	for text in controls:
		_on_control(text)
	if transport.state == TezTransport.State.OPEN and _await_open == _rebind_token and _await_open >= 0:
		_finish_rebind()
	elif transport.state == TezTransport.State.CLOSED and _await_open == _rebind_token and _await_open >= 0:
		_await_open = -1
		_rebind_failed(transport.last_error)
	if _running and transport.state != _last_transport_state \
			and _last_transport_state != TezTransport.State.CLOSED \
			and transport.state == TezTransport.State.CLOSED:
		# Covers a failed WS dial (CONNECTING→CLOSED) as well as socket loss
		# (OPEN→CLOSED). _on_transport_close ignores states the rebind/reconnect
		# paths own.
		_on_transport_close(transport.last_error)
	_last_transport_state = transport.state
	_tick_acc += delta * 1000.0
	while _tick_acc >= 50.0:
		_tick_acc -= 50.0
		if _running:
			_run_timers()


# ── receive path ───────────────────────────────────────────────────────────
func _on_datagram(raw: PackedByteArray) -> void:
	if not _running:
		return
	packets_in += 1
	bytes_in += raw.size()
	var res := TezWire.decode(raw)
	if not bool(res["ok"]):
		decode_errors += 1
		return
	var now := _now() - _t0
	_last_server_packet_at = now
	var seq := int(res["seq"])
	var msg: Dictionary = res["msg"]
	if String(msg.get("type", "")) == "welcome" \
			and not (_online() and int(msg["peerId"]) == peer_id):
		# A new session starts its reliable sequence space over.
		_ack_tracker.reset()
	if seq != 0:
		var fresh := _ack_tracker.observe(seq)
		var ack: Dictionary = _ack_tracker.ack(seq)
		if not ack.is_empty():
			_send_raw({"type": "ack", "seq": ack["seq"], "bitmask": ack["bitmask"]}, 0)
		if not fresh:
			return  # retransmission of a message that was already delivered
	match String(msg.get("type", "")):
		"welcome":
			_handle_welcome(int(msg["peerId"]), int(msg["tickRate"]), now)
		"roomJoined":
			_handle_room_joined(int(msg["room"]))
		"stateDelta":
			var snap: Dictionary = msg["snapshot"]
			world.apply_snapshot(int(snap["tick"]), snap["deltas"], now)
			var self_view: TezWorldMirror.TezPlayerView = world.get_view(peer_id)
			if self_view != null and self_view.has_full_snapshot:
				predictor.reconcile(self_view.position, self_view.facing, 0.0)
			snapshot_received.emit(int(snap["tick"]), snap["deltas"])
		"event":
			_handle_event(msg["event"])
		"pong":
			rtt_ms = maxf(0.0, float(Time.get_ticks_usec() - int(msg["token"])) / 1000.0)
			_resend_rtt = maxf(rtt_ms / 1000.0, _resend_rtt * 0.7)
			pong.emit(rtt_ms)
		"ack":
			# The engine covered some of our reliable sends — clear them.
			for pseq in _pending_reliable.keys():
				if TezWire.is_acked(int(msg["seq"]), int(msg["bitmask"]), int(pseq)):
					_pending_reliable.erase(pseq)
		"roomRedirect":
			_handle_redirect(String(msg["addr"]))
		_:
			pass  # Hello/JoinRoom/etc. are client→server only.


func _handle_welcome(new_peer: int, rate: int, now: float) -> void:
	if _online():
		if new_peer != peer_id:
			_adopt_session(new_peer, rate)
		return  # otherwise an echo of a repeated Hello
	if client_state != State.CONNECTING:
		return
	if _first_hello_at >= 0.0:
		_resend_rtt = clampf(now - _first_hello_at, 0.0, 1.0)
		_first_hello_at = -1.0
	peer_id = new_peer
	tick_rate = rate
	_last_server_packet_at = now
	client_state = State.CONNECTED
	_reconnect_attempt = 0
	_rebind_token += 1
	_rebinding = false
	_await_open = -1
	# Fresh Welcome = fresh reliable sequence space (driver.rs). The ack
	# tracker was already reset in _on_datagram, before it saw this Welcome.
	_pending_reliable.clear()
	_reliable_seq = 0
	_log("connected as peer %d (tick rate %d/s)" % [peer_id, tick_rate])
	connected.emit(peer_id, tick_rate)
	# want_room parity: the remembered room survives redirects/reconnects.
	_send_wanted_join()


## Every Hello can create a peer on the engine, so a slow link may answer the
## retries with a second peer id. The engine addresses the newest one.
func _adopt_session(new_peer: int, rate: int) -> void:
	_log("session moved from peer %d to %d" % [peer_id, new_peer])
	peer_id = new_peer
	tick_rate = rate
	room_id = 0
	room_name = ""
	_joined = false
	world.clear()
	client_state = State.CONNECTED
	connected.emit(peer_id, tick_rate)
	_send_wanted_join()


## Join the remembered room unless a `connected` handler already asked for one.
func _send_wanted_join() -> void:
	if _online() and _pending_room_name != "" and _join_sent_at < 0.0:
		_send_join()


func _handle_room_joined(new_room: int) -> void:
	if _join_sent_at < 0.0 and new_room == room_id:
		return  # answer to a repeated JoinRoom; the room is already live
	var name := _pending_room_name if _pending_room_name != "" else room_name
	room_id = new_room
	room_name = name
	_joined = true
	_join_sent_at = -1.0
	_join_attempt_count = 0
	# A confirmed join ends the redirect/reconnect episode.
	_redirect_hops = 0
	_reconnect_attempt = 0
	world.clear()
	client_state = State.JOINED_ROOM
	_log("joined room '%s' (id %d)" % [name, new_room])
	join_succeeded.emit(new_room, name)


func _handle_event(ev: Dictionary) -> void:
	match String(ev.get("kind", "")):
		"joined":
			world.ensure(int(ev["peer"]))
			player_joined.emit(int(ev["peer"]))
		"left":
			world.remove(int(ev["peer"]))
			player_left.emit(int(ev["peer"]), int(ev.get("reason", LEAVE_VOLUNTARY)))
		"action":
			player_action.emit(int(ev["peer"]), int(ev["actionKind"]), int(ev["target"]))
		"chat":
			# Legacy path: structured envelopes embedded in chat text.
			var env := TezData.try_decode_envelope(String(ev["text"]))
			if env.is_empty():
				player_chat.emit(int(ev["peer"]), String(ev["text"]))
			elif env.has("bytes"):
				binary_data_received.emit(int(ev["peer"]), int(env["kind"]), env["bytes"])
			else:
				data_received.emit(int(ev["peer"]), int(env["kind"]), env.get("payload"))
		"custom":
			var peer := int(ev["peer"])
			var kind := int(ev["customKind"])
			var data: PackedByteArray = ev["data"]
			custom_event.emit(peer, int(ev.get("room", 0)), kind, data)
			var text := data.get_string_from_utf8()
			var parsed: Variant = JSON.parse_string(text)
			if parsed == null and text != "null":
				binary_data_received.emit(peer, kind, data)
			else:
				data_received.emit(peer, kind, parsed)


# ── timers ─────────────────────────────────────────────────────────────────
func _run_timers() -> void:
	var now := _now() - _t0
	match client_state:
		State.CONNECTING:
			if not transport.is_open():
				return  # WS dial in flight; UDP is open on attach
			if _hello_sent_at < 0.0 or now - _hello_sent_at >= hello_retry_ms / 1000.0:
				if now - _connect_started_at > handshake_timeout_ms / 1000.0:
					var failure := "no Welcome within %ds" % int(handshake_timeout_ms / 1000.0)
					if _reconnect_attempt > 0:
						_retry_reconnect(failure)
					else:
						_fail_internal(DisconnectReason.HANDSHAKE_TIMEOUT, failure)
					return
				_send_hello()
			return
		State.REDIRECTING:
			if now - _redirect_started_at > handshake_timeout_ms / 1000.0:
				_fail_internal(DisconnectReason.REDIRECT_UNSUPPORTED,
					"transport rebind to redirect target did not complete")
			return
		State.RECONNECTING:
			if _reconnect_due_at >= 0.0 and now >= _reconnect_due_at:
				_reconnect_due_at = -1.0
				_attempt_reconnect()
			return
	if not _online():
		return
	if now - _last_server_packet_at > server_silence_timeout_ms / 1000.0:
		if reconnect_max > 0 and _reconnect_attempt < reconnect_max:
			_log("server silent for %ds — reconnecting" % int(server_silence_timeout_ms / 1000.0))
			_start_reconnect()
		else:
			_fail_internal(DisconnectReason.SERVER_SILENCE,
				"no packets for %ds" % int(server_silence_timeout_ms / 1000.0))
		return
	if now - _last_ping_sent_at >= ping_interval_ms / 1000.0:
		_send_ping()
	# Join watchdog: the engine answers JoinRoom with RoomJoined and
	# silently rejects full rooms.
	if _pending_room_name != "" and _join_sent_at >= 0.0 \
			and now - _join_sent_at >= join_timeout_ms / 1000.0:
		_join_attempt_count += 1
		if _join_attempt_count >= join_attempts:
			var name := _pending_room_name
			# A failed switch leaves us in the room we were in.
			_pending_room_name = room_name
			_join_sent_at = -1.0
			join_failed.emit(name)
		else:
			_send_join()
	# Reliable retransmission until the engine's Ack covers the message.
	if _pending_reliable.size() > 0:
		# An ack needs a full round trip: resending sooner only adds load.
		var resend_after := maxf(retransmit_interval_ms / 1000.0, 2.0 * _resend_rtt)
		for pseq in _pending_reliable.keys():
			var p: Dictionary = _pending_reliable[pseq]
			if now - float(p["sent_at"]) < resend_after:
				continue
			if int(p["retries"]) >= max_retransmits:
				_pending_reliable.erase(pseq)
				send_errors += 1
				continue
			p["retries"] = int(p["retries"]) + 1
			p["sent_at"] = now
			_transmit(p["data"])


# ── redirect / reconnect machinery ─────────────────────────────────────────
func _handle_redirect(addr: String) -> void:
	_redirect_hops += 1
	if _redirect_hops > max_redirects:
		_fail_internal(DisconnectReason.REDIRECT_LOOP,
			"exceeded %d redirect hops" % max_redirects)
		return
	_log("room redirect -> %s (hop %d)" % [addr, _redirect_hops])
	client_state = State.REDIRECTING
	_redirect_started_at = _now() - _t0
	redirected.emit(addr)
	var target := parse_tez_addr(addr)
	if target.is_empty():
		_fail_internal(DisconnectReason.REDIRECT_UNSUPPORTED,
			"cannot parse redirect addr '%s'" % addr)
		return
	_current_target = target
	# Mechanisms, in order of preference (client.ts rebindTransport):
	if create_transport.is_valid():
		_begin_rebind_with_new_transport(target)
	elif transport.supports_repoint:
		# WS tunnel: ask the bridge to re-point its UDP leg. Frames are
		# ordered per connection, so the Hello sent right after lands
		# behind the repoint control frame. The WS leg stays open.
		transport.send_control(JSON.stringify({"type": "tez:repoint", "addr": addr}))
		_start_handshake_after_rebind()
	elif transport.reopen(String(target.get("host", "")), int(target.get("port", 0))) == OK:
		_start_handshake_after_rebind()
	else:
		_fail_internal(DisconnectReason.REDIRECT_UNSUPPORTED,
			"transport cannot rebind to '%s'" % addr)


func _start_reconnect() -> void:
	_reset_session()
	client_state = State.RECONNECTING
	_reconnect_attempt = 0
	_rebind_token += 1
	_rebinding = true  # mute the close callback of the socket we drop
	_await_open = -1
	_close_transport()
	_rebinding = false
	_schedule_reconnect_attempt()


func _schedule_reconnect_attempt() -> void:
	_reconnect_attempt += 1
	var base_ms := maxf(0.0, reconnect_delay_ms)
	var delay_ms := base_ms * pow(2.0, float(_reconnect_attempt - 1))
	_reconnect_due_at = (_now() - _t0) + delay_ms / 1000.0
	_log("reconnect attempt %d in %dms" % [_reconnect_attempt, int(delay_ms)])
	reconnecting.emit(_reconnect_attempt)


func _attempt_reconnect() -> void:
	if not _running or client_state != State.RECONNECTING:
		return
	if create_transport.is_valid() and not _current_target.is_empty():
		_begin_rebind_with_new_transport(_current_target)
		return
	_rebind_token += 1
	_rebinding = true
	_close_transport()
	if transport is TezUdpTransport and not _current_target.is_empty():
		transport.reopen(String(_current_target["host"]), int(_current_target["port"]))
	else:
		transport.open()
	_rebinding = false
	if transport.state == TezTransport.State.OPEN:
		_start_handshake_after_rebind()
	elif transport.state == TezTransport.State.CLOSED:
		_rebind_failed(transport.last_error)
	else:
		_await_open = _rebind_token  # CONNECTING: wait for the socket in _process


func _begin_rebind_with_new_transport(target: Dictionary) -> void:
	_rebind_token += 1
	var token := _rebind_token
	_rebinding = true
	var next: TezTransport = create_transport.call(target)
	if next == null:
		_fail_internal(DisconnectReason.REDIRECT_UNSUPPORTED, "create_transport returned nothing")
		return
	var prev := transport
	transport = next
	_close_transport_obj(prev)
	if token != _rebind_token:
		return
	if transport.state == TezTransport.State.CLOSED:
		transport.open()  # factories return a fresh transport, as in start()
	if transport.state == TezTransport.State.OPEN:
		_start_handshake_after_rebind()
	elif transport.state == TezTransport.State.CONNECTING:
		_await_open = token
	else:
		_rebind_failed(transport.last_error)


func _rebind_failed(failure: String) -> void:
	_rebinding = false
	if client_state == State.REDIRECTING:
		_fail_internal(DisconnectReason.REDIRECT_UNSUPPORTED,
			"transport rebind failed: %s" % failure)
		return
	_retry_reconnect(failure)


## One reconnect attempt failed: schedule the next, or give up when the
## budget of `reconnect_max` attempts is spent.
func _retry_reconnect(failure: String) -> void:
	if _reconnect_attempt >= reconnect_max:
		_fail_internal(DisconnectReason.RECONNECT_FAILED,
			"reconnect failed after %d attempts: %s" % [_reconnect_attempt, failure])
	else:
		client_state = State.RECONNECTING
		_rebind_token += 1
		_await_open = -1
		_rebinding = true
		_close_transport()
		_rebinding = false
		_schedule_reconnect_attempt()


func _finish_rebind() -> void:
	_await_open = -1
	_rebinding = false
	_start_handshake_after_rebind()


## driver.rs transport_ready: reset the session, keep the remembered room,
## and restart Hello → Welcome → auto-JoinRoom against the live transport.
func _start_handshake_after_rebind() -> void:
	_reset_session()
	_rebinding = false
	_await_open = -1
	client_state = State.CONNECTING
	_connect_started_at = _now() - _t0
	_last_server_packet_at = _connect_started_at
	_hello_sent_at = -1.0  # the CONNECTING timer sends it immediately
	if transport.is_open():
		_send_hello()


func _on_transport_close(err: String) -> void:
	if not _running or _rebinding:
		return
	if client_state == State.REDIRECTING or client_state == State.RECONNECTING:
		return  # those paths own the transport lifecycle now
	if client_state == State.CONNECTING and _reconnect_attempt > 0:
		_retry_reconnect(err if err != "" else "transport closed")
		return
	if _online() and reconnect_max > 0 and _reconnect_attempt < reconnect_max:
		_log("transport closed (%s) — reconnecting" % err)
		_start_reconnect()
	else:
		_fail_internal(DisconnectReason.TRANSPORT_ERROR, err if err != "" else "transport closed")


## Clear per-session state. Kept across redirects/reconnects: the wanted room.
func _reset_session() -> void:
	peer_id = 0
	tick_rate = 0
	_ack_tracker.reset()
	_pending_reliable.clear()
	world.clear()
	room_id = 0
	room_name = ""
	_joined = false
	_join_sent_at = -1.0
	_join_attempt_count = 0
	_last_ping_sent_at = -1.0
	_first_hello_at = -1.0


## True while a session is live. The enum also has states after JOINED_ROOM.
func _online() -> bool:
	return client_state == State.CONNECTED or client_state == State.JOINED_ROOM


func _fail_internal(reason: DisconnectReason, detail: String) -> void:
	_running = false
	_close_transport()
	if client_state != State.DISCONNECTED:
		client_state = State.DISCONNECTED
		world.clear()
		disconnected.emit(reason, detail)
	_log("disconnected (%s): %s" % [DisconnectReason.keys()[reason], detail])


# ── send helpers ───────────────────────────────────────────────────────────
func _send_hello() -> void:
	var tok := token_bytes if token_bytes.size() > 0 else token.to_utf8_buffer()
	_send_raw({"type": "hello", "token": tok}, 0)
	_hello_sent_at = _now() - _t0
	if _first_hello_at < 0.0:
		_first_hello_at = _hello_sent_at


func _send_ping() -> void:
	_last_ping_token = Time.get_ticks_usec()
	_send_raw({"type": "ping", "token": _last_ping_token}, 0)
	_last_ping_sent_at = _now() - _t0


func _send_join() -> void:
	if _pending_room_name == "":
		return
	_send_raw({"type": "joinRoom", "name": _pending_room_name}, _next_reliable_seq())
	_join_sent_at = _now() - _t0


func _next_reliable_seq() -> int:
	_reliable_seq = (_reliable_seq + 1) & 0xFFFFFFFF
	if _reliable_seq == 0:
		_reliable_seq = 1  # 0 is reserved for unreliable
	return _reliable_seq


## Encode a protocol message and queue it; seq != 0 enters the reliable
## retransmission table until the engine acks it.
func _send_raw(msg: Dictionary, seq: int) -> void:
	var data := TezWire.encode(msg, seq)
	if data.is_empty():
		client_error.emit("encode failed for '%s'" % String(msg.get("type", "?")))
		return
	if seq != 0:
		var room_request := String(msg["type"]) in ["joinRoom", "leaveRoom"]
		if room_request:
			# Only the latest room request counts. A late resend of an older
			# one would move the player back.
			for pseq in _pending_reliable.keys():
				if bool(_pending_reliable[pseq]["room_request"]):
					_pending_reliable.erase(pseq)
		_pending_reliable[seq] = {"data": data, "sent_at": _now() - _t0, "retries": 0,
			"room_request": room_request}
	_transmit(data)


func _transmit(bytes: PackedByteArray) -> void:
	var err := transport.send(bytes)
	if err != OK:
		send_errors += 1
		return
	packets_out += 1
	bytes_out += bytes.size()


func _on_control(text: String) -> void:
	# The bridge repoint reply arrives here; the handshake restart does not
	# wait for it (frames are ordered per connection). Surface everything to
	# the app for lobby-glue control traffic.
	var parsed: Variant = JSON.parse_string(text)
	if parsed is Dictionary and String((parsed as Dictionary).get("type", "")) == "tez:repoint":
		if not bool((parsed as Dictionary).get("ok", true)):
			_log("bridge repoint failed: %s" % str((parsed as Dictionary).get("error", "")))
		return
	control_message.emit(text)


# ── transport construction / address parsing ───────────────────────────────
func _resolve_target() -> Dictionary:
	var t := parse_tez_addr(host)
	if t.is_empty():
		return t
	if protocol == "udp" and String(t.get("scheme", "udp")) != "udp":
		_log("host '%s' needs a ws:// carrier but protocol is 'udp'" % host)
		return {}
	if protocol == "ws" and String(t.get("scheme", "udp")) == "udp":
		# Tunnel to the same host:port through the bridge.
		var url := bridge_url
		if url == "":
			url = "ws://%s:%d/tez" % [t["host"], t["port"]]
		t["scheme"] = "ws"
		t["url"] = url
	return t


func _make_transport(target: Dictionary) -> TezTransport:
	if create_transport.is_valid():
		return create_transport.call(target)
	if String(target.get("scheme", "udp")) == "ws":
		return TezWsTransport.new(_ws_url(target))
	return TezUdpTransport.new(String(target["host"]), int(target["port"]))


func _ws_url(target: Dictionary) -> String:
	if bridge_url != "":
		return bridge_url
	if String(target.get("url", "")) != "":
		return String(target["url"])
	return "ws://%s:%d/tez" % [target["host"], target["port"]]


func _attach_transport(t: TezTransport) -> bool:
	transport = t
	_last_transport_state = TezTransport.State.CLOSED
	t.open()
	if t.state == TezTransport.State.CLOSED:
		_fail_internal(DisconnectReason.TRANSPORT_ERROR, t.last_error)
		return false
	return true


func _close_transport() -> void:
	_close_transport_obj(transport)


func _close_transport_obj(t: TezTransport) -> void:
	if t != null:
		t.close()


## Parse a Tez address. Accepts "host:port" (IPv6 in brackets), bare "host"
## (port 9000), and "ws://host[:port][/path]" / "wss://…" bridge URLs
## (scheme also selects protocol "auto"). Returns {} for junk.
static func parse_tez_addr(addr: String) -> Dictionary:
	var s := addr.strip_edges()
	if s == "":
		return {}
	var scheme := ""
	if s.begins_with("ws://"):
		scheme = "ws"
		s = s.trim_prefix("ws://")
	elif s.begins_with("wss://"):
		scheme = "wss"
		s = s.trim_prefix("wss://")
	elif s.find("://") >= 0:
		return {}
	var host_part := s
	var path_part := ""
	var slash := s.find("/")
	if slash >= 0:
		host_part = s.substr(0, slash)
		path_part = s.substr(slash)
	if host_part == "" or host_part.find("@") >= 0:
		return {}
	var host_name := ""
	var port := 0
	if host_part.begins_with("["):
		var close := host_part.find("]")
		if close <= 1 or host_part.substr(close + 1, 1) != ":":
			return {}
		host_name = host_part.substr(1, close - 1)
		var v6_port := host_part.substr(close + 2)
		if not _is_digits(v6_port):
			return {}
		port = int(v6_port)
	else:
		var colon := host_part.rfind(":")
		if colon < 0:
			host_name = host_part
			if scheme == "":
				port = 9000
			elif scheme == "ws":
				port = 80
			else:
				port = 443
		else:
			host_name = host_part.substr(0, colon)
			var port_str := host_part.substr(colon + 1)
			if not _is_digits(port_str) or host_name == "":
				return {}
			port = int(port_str)
	if port < 1 or port > 65535 or host_name == "":
		return {}
	var out := {
		"host": host_name,
		"port": port,
		"scheme": "udp",
		"addr": addr,
	}
	if scheme == "ws" or scheme == "wss":
		out["scheme"] = "ws"
		var path := path_part
		if path == "":
			path = "/tez"
		out["url"] = scheme + "://" + host_part + path
	return out


static func _is_digits(s: String) -> bool:
	if s == "":
		return false
	for i in s.length():
		if s.unicode_at(i) < 48 or s.unicode_at(i) > 57:
			return false
	return true


func _now() -> float:
	return float(Time.get_ticks_usec()) / 1000000.0


func _log(message: String) -> void:
	if debug_log:
		print("[Tez] ", message)
