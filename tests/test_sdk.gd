extends SceneTree

## Offline conformance tests for the Tez GDScript SDK.
## Run from this folder:
##   godot --headless --script tests/test_sdk.gd
## Everything here is pure logic — no sockets are opened.

var _pass := 0
var _fail := 0


func _init() -> void:
	_wire_frame_layout()
	_wire_roundtrips()
	_wire_rejections()
	_acked_window()
	_ack_tracker()
	_token_hmac()
	_token_mint_verify()
	_envelopes()
	_addr_parsing()
	_ack_duplicates()
	_late_ticks()
	_client_sessions()
	_client_reconnect()
	_pusher_presence()
	print("passed %d, failed %d" % [_pass, _fail])
	quit(1 if _fail > 0 else 0)


func _check(ok: bool, name: String) -> void:
	if ok:
		_pass += 1
	else:
		_fail += 1
		printerr("FAIL: ", name)


# ── wire: header layout is fixed bytes ─────────────────────────────────────
func _wire_frame_layout() -> void:
	var tok := "abc".to_utf8_buffer()
	var b := TezWire.encode({"type": "hello", "token": tok}, 0)
	_check(b.size() == 8 + 2 + 3, "hello length")
	_check(b[0] == 0xE2 and b[1] == 0x07, "magic u16 LE")
	_check(b[2] == TezWire.VERSION, "version byte")
	_check(b[3] == TezWire.T_HELLO, "hello msg type")
	_check(b[4] == 0 and b[7] == 0, "seq u32 LE zero")
	_check(b[8] == 3 and b[10] == 0x61 and b[12] == 0x63, "bytes16 token")
	# Reliable joinRoom carries a nonzero seq.
	var j := TezWire.encode({"type": "joinRoom", "name": "r1"}, 7)
	_check(j[3] == TezWire.T_JOIN_ROOM, "joinRoom msg type")
	_check(j[4] == 7 and j[5] == 0 and j[6] == 0 and j[7] == 0, "seq encoded LE")


# ── wire: encode→decode roundtrips for every message ───────────────────────
func _wire_roundtrips() -> void:
	var msgs := [
		{"type": "hello", "token": "tez-godot-client".to_utf8_buffer()},
		{"type": "welcome", "peerId": 4294967295, "tickRate": 30},
		{"type": "joinRoom", "name": "room-۱"},   # non-ASCII → UTF-8 str16
		{"type": "roomJoined", "room": 7},
		{"type": "roomRedirect", "addr": "10.0.0.2:9000"},
		{"type": "leaveRoom"},
		{"type": "input", "vel": Vector2(1.5, -2.25), "facing": 0.75},
		{"type": "action", "actionKind": 9, "target": 1234},
		{"type": "chat", "text": "سلام"},
		{"type": "custom", "customKind": 3, "data": PackedByteArray([0, 1, 2, 255])},
		{"type": "ping", "token": 1234567890123},
		{"type": "pong", "token": 987654321},
		{"type": "ack", "seq": 100, "bitmask": 4294967295},
		{"type": "stateDelta", "snapshot": {"tick": 55, "deltas": [
			{"peer": 1, "mask": TezWire.F_POS | TezWire.F_VEL | TezWire.F_FACING,
				"pos": Vector2(3, 4), "vel": Vector2(-1, 0), "facing": 1.25},
			{"peer": 2, "mask": TezWire.F_ALL,
				"pos": Vector2(1, 2), "vel": Vector2(3, 4), "facing": 0.5,
				"pos3d": Vector3(1, 2, 3), "vel3d": Vector3(4, 5, 6),
				"rotation": Quaternion(0.1, 0.2, 0.3, 0.9), "scale": Vector3(1, 1, 1)},
		]}},
		{"type": "event", "event": {"kind": "joined", "peer": 5, "room": 2}},
		{"type": "event", "event": {"kind": "left", "peer": 5, "room": 2, "reason": 1}},
		{"type": "event", "event": {"kind": "action", "peer": 5, "room": 2, "actionKind": 1, "target": 6}},
		{"type": "event", "event": {"kind": "chat", "peer": 5, "room": 2, "text": "hi"}},
		{"type": "event", "event": {"kind": "custom", "peer": 5, "room": 2, "customKind": 9, "data": PackedByteArray([7, 8])}},
	]
	for m in msgs:
		var seq := 1 if m["type"] != "ack" else 0
		var enc := TezWire.encode(m, seq)
		_check(not enc.is_empty(), "encode %s" % m["type"])
		if enc.is_empty():
			continue
		var dec := TezWire.decode(enc)
		_check(bool(dec["ok"]), "decode %s: %s" % [m["type"], dec.get("err", "")])
		if not bool(dec["ok"]):
			continue
		_check(int(dec["seq"]) == seq, "seq kept for %s" % m["type"])


# ── wire: malformed frames must be rejected ────────────────────────────────
func _wire_rejections() -> void:
	var good := TezWire.encode({"type": "leaveRoom"}, 0)
	_check(not bool(TezWire.decode(good.slice(0, 5))["ok"]), "TooShort rejected")
	_check(not bool(TezWire.decode(good + good)["ok"]), "TrailingBytes rejected")
	var bad_magic := good.duplicate()
	bad_magic[0] = 0xFF
	_check(not bool(TezWire.decode(bad_magic)["ok"]), "BadMagic rejected")
	var bad_ver := good.duplicate()
	bad_ver[2] = 99
	_check(not bool(TezWire.decode(bad_ver)["ok"]), "UnsupportedVersion rejected")
	# str16 with invalid UTF-8 must not be accepted as a string.
	var w := TezWire.encode({"type": "chat", "text": "ok"}, 0)
	var broken := w.slice(0, w.size() - 2) + PackedByteArray([0xC3, 0x28])
	_check(not bool(TezWire.decode(broken)["ok"]), "InvalidUtf8 rejected")


# ── ack helpers ────────────────────────────────────────────────────────────
func _acked_window() -> void:
	_check(TezWire.is_acked(10, 0b101, 10), "bit0 covered")
	_check(TezWire.is_acked(10, 0b101, 8), "bit2 covered")
	_check(not TezWire.is_acked(10, 0b101, 9), "bit1 not covered")
	_check(not TezWire.is_acked(10, 0, 10), "zero mask covers nothing")
	_check(not TezWire.is_acked(10, 0xFFFFFFFF, 10 - 33), "outside window")


func _ack_tracker() -> void:
	var t := TezAckTracker.new()
	_check(t.ack().is_empty(), "empty tracker emits nothing")
	t.observe(5)
	_check(t.ack() == {"seq": 5, "bitmask": 1}, "first seq")
	t.observe(7)
	_check(t.ack() == {"seq": 7, "bitmask": 0b101}, "gap at 6 not seen")
	t.observe(6)
	_check(t.ack() == {"seq": 7, "bitmask": 0b111}, "out-of-order fills bit")
	t.observe(7)
	_check(t.ack() == {"seq": 7, "bitmask": 0b111}, "duplicate is idempotent")


# ── token: HMAC-SHA256 against the RFC 4231 test case 2 ───────────────────
func _token_hmac() -> void:
	var got := TezToken.hmac_sha256("Jefe".to_utf8_buffer(),
		"what do ya want for nothing?".to_utf8_buffer())
	var want := "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
	_check(got.hex_encode() == want, "RFC4231 tc2 HMAC")


func _token_mint_verify() -> void:
	var key := "test-key".to_utf8_buffer()
	var tok := TezToken.mint(key, 60)
	_check(tok.size() == TezToken.TOKEN_LEN, "token is 48 bytes")
	_check(TezToken.verify(key, tok), "fresh token verifies")
	_check(not TezToken.verify("other-key".to_utf8_buffer(), tok), "wrong key rejects")
	var tampered := tok.duplicate()
	tampered[20] ^= 0xFF
	_check(not TezToken.verify(key, tampered), "tampered tag rejects")
	# Mint clamps negative TTLs (like the JS reference), so build a genuinely
	# past expiry and re-sign it to exercise the expiry branch, not the tag.
	var expired_head := TezToken.mint(key, 60).slice(0, 16)
	TezToken._write_u64_le(expired_head, 8, int(Time.get_unix_time_from_system()) - 120)
	var expired := expired_head + TezToken.hmac_sha256(key, expired_head)
	_check(not TezToken.verify(key, expired), "expired token rejects")


# ── data envelopes ─────────────────────────────────────────────────────────
func _envelopes() -> void:
	var s := TezData.encode_envelope(7, {"a": [1, 2], "b": "x"})
	var d := TezData.try_decode_envelope(s)
	_check(int(d.get("kind", -1)) == 7, "envelope kind")
	var payload: Variant = d.get("payload")
	_check(payload is Dictionary and String((payload as Dictionary).get("b", "")) == "x",
		"envelope payload roundtrip")
	var bytes := PackedByteArray([0, 1, 250, 255])
	var b := TezData.try_decode_envelope(TezData.encode_binary_envelope(2, bytes))
	_check(b.get("bytes") == bytes, "binary envelope roundtrip")
	_check(TezData.try_decode_envelope("plain chat").is_empty(), "plain chat is not an envelope")
	_check(not TezData.is_plain_chat(TezData.envelope_prefix() + "x"), "prefix blocks plain chat")


# ── address parsing ────────────────────────────────────────────────────────
func _addr_parsing() -> void:
	var a: Dictionary = TezClient.parse_tez_addr("10.0.0.5:9000")
	_check(a.get("scheme") == "udp" and a.get("host") == "10.0.0.5" and a.get("port") == 9000,
		"host:port")
	var u: Dictionary = TezClient.parse_tez_addr("example.com")
	_check(u.get("port") == 9000, "bare host defaults to 9000")
	var ws: Dictionary = TezClient.parse_tez_addr("wss://tez.cloudfort.ir/tez")
	_check(ws.get("scheme") == "ws" and ws.get("url") == "wss://tez.cloudfort.ir/tez",
		"wss url")
	var v6: Dictionary = TezClient.parse_tez_addr("[fe80::1]:9000")
	_check(v6.get("host") == "fe80::1" and v6.get("port") == 9000, "ipv6 bracket")
	_check(TezClient.parse_tez_addr("http://nope").is_empty(), "http scheme rejected")
	_check(TezClient.parse_tez_addr("host:0").is_empty(), "port 0 rejected")
	_check(TezClient.parse_tez_addr("host:70000").is_empty(), "port > 65535 rejected")
	_check(TezClient.parse_tez_addr("user@host:9000").is_empty(), "credentials rejected")

# ── session behaviour, driven through a fake transport ─────────────────────
class FakeTransport extends TezTransport:
	var sent: Array = []
	var refuse := false

	func open() -> void:
		state = State.CLOSED if refuse else State.OPEN

	func send(bytes: PackedByteArray) -> Error:
		sent.append(TezWire.decode(bytes))
		return OK

	func close() -> void:
		state = State.CLOSED

	func count(type: String) -> int:
		var n := 0
		for d in sent:
			if String(d["msg"]["type"]) == type:
				n += 1
		return n


func _client(made: Array, room := "") -> TezClient:
	var c := TezClient.new()
	c.room = room
	c.create_transport = func(_target: Dictionary) -> TezTransport:
		var t := FakeTransport.new()
		t.refuse = made.size() > 0 and bool(made[0].get_meta("refuse_next", false))
		made.append(t)
		return t
	c.start()
	c._process(0.05)
	return c


func _deliver(c: TezClient, msg: Dictionary, seq := 0) -> void:
	c.transport.inbox.append(TezWire.encode(msg, seq))
	c._process(0.0)


## Move the client clock forward and run one timer tick.
func _advance(c: TezClient, seconds: float) -> void:
	c._t0 -= seconds
	c._process(0.05)


func _ack_duplicates() -> void:
	var t := TezAckTracker.new()
	_check(t.observe(5) and not t.observe(5), "duplicate seq is not fresh")
	_check(t.observe(3) and not t.observe(3), "late seq is fresh once")
	t.observe(100)
	var old := t.ack(5)
	_check(TezWire.is_acked(int(old["seq"]), int(old["bitmask"]), 5), "seq outside the window gets its own ack")
	var w := TezAckTracker.new()
	_check(w.observe(0xFFFFFFFF) and w.observe(1) and not w.observe(0xFFFFFFFF), "ack tracker wraps")
	w.reset()
	_check(w.observe(1), "reset forgets seen seqs")


func _late_ticks() -> void:
	_check(TezWorldMirror.is_older_tick(9, 10), "older tick")
	_check(not TezWorldMirror.is_older_tick(10, 10), "same tick is not older")
	_check(not TezWorldMirror.is_older_tick(11, 10), "newer tick")
	_check(TezWorldMirror.is_older_tick(0xFFFFFFFF, 1), "older tick across wrap")
	_check(not TezWorldMirror.is_older_tick(1, 5000), "far lower tick is a restart")
	var w := TezWorldMirror.new()
	w.apply_snapshot(10, [{"peer": 1, "pos": Vector2(10, 0)}], 1.0)
	w.apply_snapshot(9, [{"peer": 1, "pos": Vector2(9, 0), "facing": 2.0}], 1.1)
	var v := w.get_view(1)
	_check(v.position.is_equal_approx(Vector2(10, 0)), "late snapshot does not move a player back")
	_check(is_equal_approx(v.facing, 2.0), "late snapshot fills an untouched field")
	_check(w.last_tick == 10, "late snapshot keeps last_tick")


func _client_sessions() -> void:
	var made: Array = []
	var c := _client(made, "lobby")
	var t: FakeTransport = made[0]
	var joins: Array = []
	var chats: Array = []
	var peers: Array = []
	c.join_succeeded.connect(func(r: int, _n: String) -> void: joins.append(r))
	c.player_chat.connect(func(_p: int, x: String) -> void: chats.append(x))
	c.connected.connect(func(p: int, _r: int) -> void: peers.append(p))
	_check(t.count("hello") == 1, "hello sent")
	_deliver(c, {"type": "welcome", "peerId": 7, "tickRate": 30}, 1)
	_deliver(c, {"type": "welcome", "peerId": 7, "tickRate": 30}, 1)
	_check(peers == [7], "repeated welcome is ignored")
	_check(t.count("joinRoom") == 1, "remembered room joined once")
	_deliver(c, {"type": "roomJoined", "room": 3}, 2)
	_deliver(c, {"type": "roomJoined", "room": 3}, 4)
	_check(joins == [3], "repeated roomJoined is ignored")
	var acks := t.count("ack")
	var chat := {"type": "event", "event": {"kind": "chat", "peer": 9, "text": "hi"}}
	_deliver(c, chat, 5)
	_deliver(c, chat, 5)
	_check(chats == ["hi"], "retransmitted event delivered once")
	_check(t.count("ack") == acks + 2, "duplicate is still acked")

	c.join_room("a")
	c.join_room("b")
	var names: Array = []
	for p in c._pending_reliable.values():
		names.append(TezWire.decode(p["data"])["msg"].get("name", ""))
	_check(names == ["b"], "only the latest room request is resent")
	var failed: Array = []
	c.join_failed.connect(func(n: String) -> void: failed.append(n))
	for i in 3:
		c._last_server_packet_at += 6.0
		_advance(c, 5.5)
	_check(failed == ["b"], "watchdog covers a room switch")
	_check(c.room_id == 3 and c._online(), "failed switch stays in the old room")

	_deliver(c, {"type": "welcome", "peerId": 8, "tickRate": 30}, 1)
	_check(peers == [7, 8] and c.peer_id == 8, "newer session adopted")
	c.disconnect_now()
	c.free()


func _client_reconnect() -> void:
	var made: Array = []
	var c := _client(made)
	var tries: Array = []
	var ends: Array = []
	c.reconnecting.connect(func(n: int) -> void: tries.append(n))
	c.disconnected.connect(func(r: int, _d: String) -> void: ends.append(r))
	_deliver(c, {"type": "welcome", "peerId": 7, "tickRate": 30})
	_advance(c, 9.0)
	_check(c.client_state == TezClient.State.RECONNECTING, "silence starts a reconnect")
	_advance(c, 1.0)
	_check(made.size() == 2 and c.client_state == TezClient.State.CONNECTING, "factory transport is opened on reconnect")
	_deliver(c, {"type": "welcome", "peerId": 11, "tickRate": 30})
	_check(c.peer_id == 11 and c._online(), "reconnect succeeds")

	tries.clear()
	made[0].set_meta("refuse_next", true)
	_advance(c, 9.0)
	for i in 6:
		_advance(c, 5.0)
	_check(tries == [1, 2, 3], "failed reconnects use the whole budget")
	_check(ends == [TezClient.DisconnectReason.RECONNECT_FAILED], "then the client gives up once")
	c.free()

	made = []
	c = _client(made)
	tries.clear()
	ends.clear()
	c.reconnecting.connect(func(n: int) -> void: tries.append(n))
	c.disconnected.connect(func(r: int, _d: String) -> void: ends.append(r))
	_deliver(c, {"type": "welcome", "peerId": 7, "tickRate": 30})
	_advance(c, 9.0)
	for i in 12:
		_advance(c, 11.0)
	_check(tries == [1, 2, 3], "unanswered handshakes use the whole budget")
	_check(ends == [TezClient.DisconnectReason.RECONNECT_FAILED], "unanswered handshakes end the episode")
	c.free()


func _pusher_presence() -> void:
	var chan := "presence-lobby"
	var frame := func(event: String, data: Variant) -> Dictionary:
		return TezChannels.parse_frame(JSON.stringify({"event": event, "channel": chan, "data": JSON.stringify(data)}))
	var c := TezChannels.new()
	var log: Array = []
	c.presence_joined.connect(func(_c: String, u: String, _i: Variant) -> void: log.append("+" + u))
	c.presence_left.connect(func(_c: String, u: String, _i: Variant) -> void: log.append("-" + u))
	c.error_raised.connect(func(code: String, _m: String, _c: String) -> void: log.append(code))
	c._subs[chan] = {"phase": "subscribed", "timer": 0.0, "ready": false, "roster": {},
		"revision": -1, "seen": {}, "seen_order": [], "node": null}
	c._accept(chan, frame.call("pusher_internal:subscription_succeeded",
		{"presence": {"count": 1, "ids": ["1"], "hash": {"1": {"n": "a"}}}})["frame"])
	c._accept(chan, frame.call("pusher_internal:member_added", {"user_id": 2, "user_info": {}})["frame"])
	c._accept(chan, frame.call("pusher_internal:member_added", {"user_id": "2", "user_info": {}})["frame"])
	c._accept(chan, frame.call("pusher_internal:member_added", {"user_id": "3", "user_info": {}})["frame"])
	c._accept(chan, frame.call("pusher_internal:member_removed", {"user_id": "1"})["frame"])
	c._accept(chan, frame.call("pusher_internal:member_removed", {"user_id": "1"})["frame"])
	_check(log == ["+2", "+3", "-1"], "pusher presence changes: %s" % str(log))
	_check(c.member_list(chan).size() == 2, "pusher roster is current")
	c.free()
	var bad: Dictionary = frame.call("pusher_internal:member_added", {"user_id": ""})
	_check(bad == TezChannels._bad_frame(), "empty user_id rejected")
	_check(TezChannels.parse_frame('{"event":"pusher:connection_established","data":"{}"}') == TezChannels._bad_frame(), "missing socket_id rejected")
	var ok: Dictionary = TezChannels.parse_frame('{"event":"pusher:connection_established","data":"{\\"socket_id\\":\\"1.2\\"}"}')["frame"]
	_check(String(ok.get("socket_id", "")) == "1.2", "socket_id accepted")
