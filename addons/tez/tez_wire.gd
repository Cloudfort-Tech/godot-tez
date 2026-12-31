class_name TezWire
extends RefCounted
## ترمیزِ سیمِ Tez — پورتِ `src/wire.ts` (SDKِ JS/TS) و
## `Runtime/Protocol/TezCodec.cs` (SDKِ Unity). هر دو آینهٔ
## `tez-core/src/protocol.rs`‌اند، پس این فایل هم باید بایت‌به‌بایت با هر دو یکی
## باشد؛ بردارهای برابری در tests/test_sdk.gd است.
##
## +--------+---------+----------+----------+-------------+
## | magic  | version | msg_type |   seq    |   payload   |
## | u16 LE | u8      | u8       | u32 LE   | variable    |
## +--------+---------+----------+----------+-------------+
##
## `seq` صفر برای پیام‌های غیرقابل‌اطمینان است؛ شماره‌های ناصفر به کانالِ قابل‌اطمینان
## تعلق دارند و با `Ack` تأیید می‌شوند.
##
## سقفِ بسته ۱۲۰۰ بایت است و هیچ لایهٔ تکه‌تکه‌کردنی در پروتکل نیست
## («One frame/datagram per send() call, never fragmented or merged» — transport.ts:9)،
## پس بارِ مفیدِ یک Custom حداکثر ~۱۱۷۸ بایت است. پیامِ بزرگ‌تر را
## خودِ لایهٔ بازی باید بشکند.

const MAGIC := 0x07E2
## v2 ROOM_REDIRECT را اضافه کرد؛ رمزگشا با بارِ v1 هم سازگار می‌ماند.
const VERSION := 2
const MIN_VERSION := 1
const HEADER_LEN := 8
## زیرِ MTU معمولی با جای امن.
const MAX_PACKET := 1200
## پنجرهٔ بیت‌مَسکِ ack.
const ACK_WINDOW := 32

const T_HELLO := 0
const T_WELCOME := 1
const T_JOIN_ROOM := 2
const T_ROOM_JOINED := 3
const T_INPUT := 5
const T_ACTION := 6
const T_STATE_DELTA := 7
const T_EVENT := 8
const T_PING := 9
const T_PONG := 10
const T_ACK := 11
const T_CHAT := 12
const T_CUSTOM := 13
const T_ROOM_REDIRECT := 14
const T_LEAVE_ROOM := 4

const EV_JOINED := 0
const EV_LEFT := 1
const EV_ACTION := 2
const EV_CHAT := 3
const EV_CUSTOM := 4

const LEAVE_VOLUNTARY := 0
const LEAVE_TIMEOUT := 1

const F_POS := 0x01
const F_VEL := 0x02
const F_FACING := 0x04
const F_POS3D := 0x08
const F_VEL3D := 0x10
const F_ROTATION := 0x20
const F_SCALE := 0x40
const F_ALL := 0x7F


# ── writer ────────────────────────────────────────────────────────────────
class W:
	extends RefCounted
	var b: PackedByteArray
	var p := 0
	var err := ""

	func _init(cap: int) -> void:
		b = PackedByteArray()
		b.resize(cap)

	func need(n: int) -> bool:
		if err != "":
			return false
		if p + n > b.size():
			err = "encode overflow: need %d, have %d" % [p + n, b.size()]
			return false
		return true

	func u8(v: int) -> void:
		if need(1):
			b[p] = v & 0xff
			p += 1

	# همهٔ صحیح‌ها صریحاً کم‌ترمیز_written_ می‌شوند؛ encode_u16/… در PackedByteArray
	# ترتیبِ میزبان را دنبال می‌کند و خواستگارِ این فایل روی کاغذ little-endian است،
	# ولی تکیه‌کردن بر آن یعنی پروتکل به پلتفرم می‌بازد.
	func u16(v: int) -> void:
		if need(2):
			b[p] = v & 0xff
			b[p + 1] = (v >> 8) & 0xff
			p += 2

	func u32(v: int) -> void:
		if need(4):
			b[p] = v & 0xff
			b[p + 1] = (v >> 8) & 0xff
			b[p + 2] = (v >> 16) & 0xff
			b[p + 3] = (v >> 24) & 0xff
			p += 4

	func u64(v: int) -> void:
		if need(8):
			for i in range(8):
				b[p + i] = (v >> (8 * i)) & 0xff
			p += 8

	func f32(v: float) -> void:
		if need(4):
			b.encode_float(p, v)
			p += 4

	func vec2v(v: Vector2) -> void:
		f32(v.x)
		f32(v.y)

	func vec3v(v: Vector3) -> void:
		f32(v.x)
		f32(v.y)
		f32(v.z)

	func quatv(q: Quaternion) -> void:
		f32(q.x)
		f32(q.y)
		f32(q.z)
		f32(q.w)

	func bytes16(d: PackedByteArray) -> void:
		if d.size() > 0xffff:
			err = "tez bytes16 too long: %d" % d.size()
			return
		u16(d.size())
		# PackedByteArray.blit وجود ندارد (اندازه‌گیری: Parse Error در همین build)،
		# پس کپیِ دستی؛ سقفِ هر بسته ۱۲۰۰ بایت است و این حلقه در ۳۰ هرتز گلوگاه نیست.
		if need(d.size()):
			for i in range(d.size()):
				b[p + i] = d[i]
			p += d.size()

	func str16(s: String) -> void:
		bytes16(s.to_utf8_buffer())


# ── reader ────────────────────────────────────────────────────────────────
class R:
	extends RefCounted
	var b: PackedByteArray
	var p := 0
	var len := 0
	var err := ""

	func _init(buf: PackedByteArray, n: int) -> void:
		b = buf
		len = n

	func need(n: int) -> bool:
		if err != "":
			return false
		if p + n > len:
			err = "Truncated"
			return false
		return true

	func u8() -> int:
		if not need(1):
			return 0
		var v: int = b[p]
		p += 1
		return v

	func u16() -> int:
		if not need(2):
			return 0
		var v: int = b[p] | (b[p + 1] << 8)
		p += 2
		return v

	func u32() -> int:
		if not need(4):
			return 0
		var v: int = b[p] | (b[p + 1] << 8) | (b[p + 2] << 16) | (b[p + 3] << 24)
		p += 4
		return v

	func u64() -> int:
		if not need(8):
			return 0
		var v: int = 0
		for i in range(8):
			v |= b[p + i] << (8 * i)
		p += 8
		# کانالِ u64 اینجا ping/pong است و مقدارش شمارندهٔ میکروثانیهٔ سمتِ ماست؛
		# زیرِ ۲^۶۳ می‌ماند، پس علامت‌دار خواندنش بی‌خطر است.
		return v

	func f32() -> float:
		if not need(4):
			return 0.0
		var v: float = b.decode_float(p)
		p += 4
		return v

	func vec2v() -> Vector2:
		var x := f32()
		return Vector2(x, f32())

	func vec3v() -> Vector3:
		var x := f32()
		var y := f32()
		return Vector3(x, y, f32())

	func quatv() -> Quaternion:
		var x := f32()
		var y := f32()
		var z := f32()
		return Quaternion(x, y, z, f32())

	func bytes16() -> PackedByteArray:
		var n := u16()
		if not need(n):
			return PackedByteArray()
		var out := b.slice(p, p + n)
		p += n
		return out

	func str16() -> String:
		var n := u16()
		if not need(n):
			return ""
		# رمزگشایِ Rust یک بارِ UTF-8 را سخت می‌خواند و InvalidUtf8 می‌دهد؛
		# get_string_from_utf8 به‌جای خطا کاراکترِ جایگزین می‌گذارد و پیامِ خراب را
		# قبول می‌کرد، پس اول اعتبارسنجی صریح.
		if not _utf8_ok(p, n):
			err = "InvalidUtf8"
			return ""
		var s := b.slice(p, p + n).get_string_from_utf8()
		p += n
		return s

	## اعتبارسنجیِ سختِ UTF-8 — همان کاری که TextDecoder('utf-8',{fatal:true}) و
	## std::str::from_utf8 می‌کنند. داخلِ خودِ R است چون کلاسِ تودرتو به ایستاهای
	## کلاسِ بیرونی با نامِ خام دسترسی ندارد (اندازه‌گیری: «_utf8_ok() not found in
	## base self» وقتی بیرون تعریفش کرده بودم).
	func _utf8_ok(at: int, n: int) -> bool:
		var i := at
		var end := at + n
		while i < end:
			var c0: int = b[i]
			if c0 < 0x80:
				i += 1
				continue
			var extra := 0
			var cp := 0
			if c0 >= 0xC2 and c0 <= 0xDF:
				extra = 1
				cp = c0 & 0x1F
			elif c0 >= 0xE0 and c0 <= 0xEF:
				extra = 2
				cp = c0 & 0x0F
			elif c0 >= 0xF0 and c0 <= 0xF4:
				extra = 3
				cp = c0 & 0x07
			else:
				return false
			if i + extra >= end:
				return false
			for k in range(1, extra + 1):
				var ck: int = b[i + k]
				if ck < 0x80 or ck > 0xBF:
					return false
				cp = (cp << 6) | (ck & 0x3F)
			# جابه‌جایی‌هایِ زائد و بازهٔ جایگزینِ surrogate مردودند.
			if extra == 2 and (cp < 0x800 or (cp >= 0xD800 and cp <= 0xDFFF)):
				return false
			if extra == 3 and (cp < 0x10000 or cp > 0x10FFFF):
				return false
			i += extra + 1
		return true


static func msg_type_of(msg: Dictionary) -> int:
	match String(msg.get("type", "")):
		"hello":
			return T_HELLO
		"welcome":
			return T_WELCOME
		"joinRoom":
			return T_JOIN_ROOM
		"roomJoined":
			return T_ROOM_JOINED
		"leaveRoom":
			return T_LEAVE_ROOM
		"input":
			return T_INPUT
		"action":
			return T_ACTION
		"stateDelta":
			return T_STATE_DELTA
		"event":
			return T_EVENT
		"ping":
			return T_PING
		"pong":
			return T_PONG
		"ack":
			return T_ACK
		"chat":
			return T_CHAT
		"custom":
			return T_CUSTOM
		"roomRedirect":
			return T_ROOM_REDIRECT
	return -1


## پیامِ dictionay → بایت. `out` را می‌دهد تا فراخوان بتواند بافرِ دست‌کُشتِ خودش را
## دوباره استفاده کند؛ پیش‌فرض یکِ تازه است. بردارِ خالی یعنی خطا (detail در `why`).
static func encode(msg: Dictionary, seq: int, cap: int = MAX_PACKET) -> PackedByteArray:
	var w := W.new(cap)
	w.u16(MAGIC)
	w.u8(VERSION)
	w.u8(msg_type_of(msg))
	w.u32(seq)
	var kind := String(msg.get("type", ""))
	match kind:
		"hello":
			w.bytes16(msg.get("token", PackedByteArray()))
		"welcome":
			w.u32(int(msg.get("peerId", 0)))
			w.u8(int(msg.get("tickRate", 0)))
		"joinRoom":
			w.str16(String(msg.get("name", "")))
		"roomJoined":
			w.u32(int(msg.get("room", 0)))
		"roomRedirect":
			w.str16(String(msg.get("addr", "")))
		"leaveRoom":
			pass
		"input":
			w.vec2v(msg.get("vel", Vector2.ZERO))
			w.f32(float(msg.get("facing", 0.0)))
		"action":
			w.u16(int(msg.get("actionKind", 0)))
			w.u32(int(msg.get("target", 0)))
		"chat":
			w.str16(String(msg.get("text", "")))
		"custom":
			w.u16(int(msg.get("customKind", 0)))
			w.bytes16(msg.get("data", PackedByteArray()))
		"stateDelta":
			_encode_delta(w, msg)
		"event":
			_encode_event(w, msg.get("event", {}) as Dictionary)
		"ping", "pong":
			w.u64(int(msg.get("token", 0)))
		"ack":
			w.u32(int(msg.get("seq", 0)))
			w.u32(int(msg.get("bitmask", 0)))
		_:
			w.err = "unknown message type '%s'" % kind
	if w.err != "":
		return PackedByteArray()
	return w.b.slice(0, w.p)


static func _encode_delta(w: W, msg: Dictionary) -> void:
	var snap: Dictionary = msg.get("snapshot", {}) as Dictionary
	w.u32(int(snap.get("tick", 0)))
	var deltas: Array = snap.get("deltas", [])
	w.u16(deltas.size())
	for raw in deltas:
		var d: Dictionary = raw
		w.u32(int(d.get("peer", 0)))
		var mask := 0
		var has_pos := d.has("pos")
		var has_vel := d.has("vel")
		var has_facing := d.has("facing")
		var has_pos3d := d.has("pos3d")
		var has_vel3d := d.has("vel3d")
		var has_rot := d.has("rotation")
		var has_scale := d.has("scale")
		mask |= F_POS if has_pos else 0
		mask |= F_VEL if has_vel else 0
		mask |= F_FACING if has_facing else 0
		mask |= F_POS3D if has_pos3d else 0
		mask |= F_VEL3D if has_vel3d else 0
		mask |= F_ROTATION if has_rot else 0
		mask |= F_SCALE if has_scale else 0
		w.u8(mask)
		if has_pos:
			w.vec2v(d["pos"])
		if has_vel:
			w.vec2v(d["vel"])
		if has_facing:
			w.f32(float(d["facing"]))
		if has_pos3d:
			w.vec3v(d["pos3d"])
		if has_vel3d:
			w.vec3v(d["vel3d"])
		if has_rot:
			w.quatv(d["rotation"])
		if has_scale:
			w.vec3v(d["scale"])


static func _encode_event(w: W, ev: Dictionary) -> void:
	match String(ev.get("kind", "")):
		"joined":
			w.u8(EV_JOINED)
			w.u32(int(ev.get("peer", 0)))
			w.u32(int(ev.get("room", 0)))
		"left":
			w.u8(EV_LEFT)
			w.u32(int(ev.get("peer", 0)))
			w.u32(int(ev.get("room", 0)))
			w.u8(int(ev.get("reason", LEAVE_VOLUNTARY)))
		"action":
			w.u8(EV_ACTION)
			w.u32(int(ev.get("peer", 0)))
			w.u32(int(ev.get("room", 0)))
			w.u16(int(ev.get("actionKind", 0)))
			w.u32(int(ev.get("target", 0)))
		"chat":
			w.u8(EV_CHAT)
			w.u32(int(ev.get("peer", 0)))
			w.u32(int(ev.get("room", 0)))
			w.str16(String(ev.get("text", "")))
		"custom":
			w.u8(EV_CUSTOM)
			w.u32(int(ev.get("peer", 0)))
			w.u32(int(ev.get("room", 0)))
			w.u16(int(ev.get("customKind", 0)))
			w.bytes16(ev.get("data", PackedByteArray()))
		_:
			w.err = "unknown event kind"


## یک دیتاگرام را می‌خواند.
## {"ok":bool, "err":String, "seq":int, "msg":Dictionary}
static func decode(buf: PackedByteArray, n: int = -1) -> Dictionary:
	var len := buf.size() if n < 0 else mini(n, buf.size())
	if len < HEADER_LEN:
		return {"ok": false, "err": "TooShort"}
	var r := R.new(buf, len)
	if r.u16() != MAGIC:
		return {"ok": false, "err": "BadMagic"}
	var version := r.u8()
	if version < MIN_VERSION or version > VERSION:
		return {"ok": false, "err": "UnsupportedVersion", "detail": version}
	var msg_type := r.u8()
	var seq := r.u32()
	var msg := _decode_body(r, msg_type)
	if r.err != "":
		return {"ok": false, "err": r.err, "detail": msg_type}
	# بایتِ اضافه یعنی فریم را کس دیگری ساخته؛ Rust آن را مردود می‌داند.
	if r.p != len:
		return {"ok": false, "err": "TrailingBytes", "detail": msg_type}
	return {"ok": true, "err": "", "seq": seq, "msg": msg}


static func _decode_body(r: R, msg_type: int) -> Dictionary:
	match msg_type:
		T_HELLO:
			return {"type": "hello", "token": r.bytes16()}
		T_WELCOME:
			var peer_id := r.u32()
			var rate := r.u8()
			return {"type": "welcome", "peerId": peer_id, "tickRate": rate}
		T_JOIN_ROOM:
			return {"type": "joinRoom", "name": r.str16()}
		T_ROOM_JOINED:
			return {"type": "roomJoined", "room": r.u32()}
		T_ROOM_REDIRECT:
			return {"type": "roomRedirect", "addr": r.str16()}
		T_LEAVE_ROOM:
			return {"type": "leaveRoom"}
		T_INPUT:
			var vel := r.vec2v()
			var fac := r.f32()
			return {"type": "input", "vel": vel, "facing": fac}
		T_ACTION:
			var ak := r.u16()
			var tg := r.u32()
			return {"type": "action", "actionKind": ak, "target": tg}
		T_CHAT:
			return {"type": "chat", "text": r.str16()}
		T_CUSTOM:
			var ck := r.u16()
			var cd := r.bytes16()
			return {"type": "custom", "customKind": ck, "data": cd}
		T_STATE_DELTA:
			return _decode_delta(r)
		T_EVENT:
			return {"type": "event", "event": _decode_event(r)}
		T_PING:
			return {"type": "ping", "token": r.u64()}
		T_PONG:
			return {"type": "pong", "token": r.u64()}
		T_ACK:
			var aseq := r.u32()
			var bits := r.u32()
			return {"type": "ack", "seq": aseq, "bitmask": bits}
	r.err = "UnknownMessageType"
	return {"type": "?"}


static func _decode_delta(r: R) -> Dictionary:
	var tick := r.u32()
	var count := r.u16()
	var deltas: Array = []
	for i in range(count):
		if r.err != "":
			break
		var peer := r.u32()
		var mask := r.u8()
		var d := {"peer": peer, "mask": mask}
		if mask & F_POS:
			d["pos"] = r.vec2v()
		if mask & F_VEL:
			d["vel"] = r.vec2v()
		if mask & F_FACING:
			d["facing"] = r.f32()
		if mask & F_POS3D:
			d["pos3d"] = r.vec3v()
		if mask & F_VEL3D:
			d["vel3d"] = r.vec3v()
		if mask & F_ROTATION:
			d["rotation"] = r.quatv()
		if mask & F_SCALE:
			d["scale"] = r.vec3v()
		if mask & ~F_ALL:
			r.err = "InvalidDeltaMask"
			break
		deltas.append(d)
	return {"type": "stateDelta", "snapshot": {"tick": tick, "deltas": deltas}}


static func _decode_event(r: R) -> Dictionary:
	var kind := r.u8()
	match kind:
		EV_JOINED:
			var p := r.u32()
			var rm := r.u32()
			return {"kind": "joined", "peer": p, "room": rm}
		EV_LEFT:
			var p := r.u32()
			var rm := r.u32()
			var reason := r.u8()
			return {
				"kind": "left", "peer": p, "room": rm,
				"reason": LEAVE_TIMEOUT if reason != LEAVE_VOLUNTARY else LEAVE_VOLUNTARY,
			}
		EV_ACTION:
			var p := r.u32()
			var rm := r.u32()
			var ak := r.u16()
			var tg := r.u32()
			return {"kind": "action", "peer": p, "room": rm, "actionKind": ak, "target": tg}
		EV_CHAT:
			var p := r.u32()
			var rm := r.u32()
			var text := r.str16()
			return {"kind": "chat", "peer": p, "room": rm, "text": text}
		EV_CUSTOM:
			var p := r.u32()
			var rm := r.u32()
			var ck := r.u16()
			var cd := r.bytes16()
			return {"kind": "custom", "peer": p, "room": rm, "customKind": ck, "data": cd}
	r.err = "UnknownEventKind"
	return {}


## آیا `seq` زیرِ پوششِ یک ackِ (ack_seq, bitmask) است؟ — wire.ts:513
static func is_acked(ack_seq: int, bitmask: int, seq: int) -> bool:
	if bitmask == 0:
		return false
	var bit := (ack_seq - seq) & 0xFFFFFFFF
	return bit < ACK_WINDOW and (bitmask & (1 << bit)) != 0


static func hex(b: PackedByteArray) -> String:
	# کمکِ تست: PackedByteArray.to_hex_string() در این build نیست (اندازه‌گیری شد).
	var s := ""
	for i in range(b.size()):
		s += "%02x" % b[i]
	return s
