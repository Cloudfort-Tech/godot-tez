class_name TezChannels
extends Node

## TezChannels — پورتِ GDScript از سطحِ *Channels* پروتکل Tez
## (`src/channels/{protocol,client,channel}.ts` در SDKِ JS/TS).
##
## ── این جایگزینِ tez_client.gd نیست؛ سطحِ دومِ همان سرویس است ──────────────
## Tez دو سطحِ کاملاً جدا دارد:
##   • موتورِ UDP (tez_wire.gd + tez_client.gd): input، snapshot، رویدادِ اتاق.
##     دوسویه، بدونِ secret سمتِ کاربر، روی LAN هم کار می‌کند.
##   • Channels (این فایل): WebSocketِ JSON با قراردادِ Pusher روی
##     /v1/channels/ws?key=<api_key>. **فقط downlink** — سرور جزِ
##     subscribe/unsubscribe/ping/pong هیچ فریمِ client را نمی‌پذیرد. پخشِ پیام
##     از `POST /v1/channels/events` سمتِ سرور با HMAC می‌آید، نه از این‌جا.
## پس private/presence برای «کی در لابی است و چه چیزی روی چنل افتاد» است، نه برای
## snapshotِ بازی. هر دو لازم‌اند و هیچ‌کدام دیگری را پوشش نمی‌دهد.
##
## ── سه محدودیتی که از خودِ مرجع کپی شده‌اند و باید دانسته بمانند ──────────
## ۱. private/presence به grant نیاز دارد: `POST <auth_url>` با بدنهٔ
##    `{channel_name, socket_id}` و پاسخِ `{"auth": "…"}`. grant حداکثر ۶۰ ثانیه
##    عمر دارد و به یک socket_id گره می‌خورد. کلیدِ امضا هرگز به کلاینت نمی‌آید.
## ۲. presence فقط با `user_id`/`user_info` معنا دارد و grant را سرورِ شما باید
##    برای همان channel امضا کند، وگرنه اشتراک با `auth_error` رد می‌شود. مسیرِ
##    auth از بیرونِ این کلاس هم قابلِ تزریق است (`grant_provided`).
## ۳. سرورِ پخش، عضوِ تازه‌وارد را در state خودش می‌گذارد و snapshot را فقط به همان
##    عضو می‌دهد و `member_added` را برای بقیه fan-out **نمی‌کند**، ولی revision را
##    جلو می‌برد. مشترکِ قدیمی پس گپِ revision می‌بیند، `presence_gap` می‌گیرد و
##    reconnect (channel.ts:121-141). یعنی UXِ لابی نمی‌تواند به اعلانِ بلادرنگِ
##    پیوستن تکیه کند؛ باید دوره‌ای بپرسد. رفتارِ این فایل همان رفتارِ مرجع است.

# ── ثابت‌های زمانی، یکی‌یکی از client.ts ────────────────────────────────────
const PATH_DEFAULT := "/v1/channels/ws"
const AUTH_TIMEOUT_MS := 10000.0
const CONNECTION_TIMEOUT_MS := 10000.0
const SUBSCRIPTION_TIMEOUT_MS := 10000.0
const HEARTBEAT_MS := 20000.0
const HEARTBEAT_DEADLINE_MS := 10000.0
const RECONNECT_INITIAL_MS := 500.0
const RECONNECT_MAX_MS := 30000.0
## سقفِ `seen` در channel.ts:118 — بیشتر از این قدیمی‌ترین event_id دور می‌ریزد،
## پس dedupe بی‌حد حافظه نمی‌گیرد (و در عوضِاش یک رویدادِ خیلی کهنه ممکن است تکراری
## از آب دربیاید؛ همان معاملهٔ مرجع).
const SEEN_LIMIT := 1024

const STATUS_DISCONNECTED := "disconnected"
const STATUS_CONNECTING := "connecting"
const STATUS_CONNECTED := "connected"
const STATUS_RECONNECTING := "reconnecting"
const STATUS_FAILED := "failed"

const PHASE_IDLE := "idle"
const PHASE_AUTHORIZING := "authorizing"
const PHASE_SUBSCRIBING := "subscribing"
const PHASE_SUBSCRIBED := "subscribed"

## سیگنال به‌جای مجموعه‌callback های TS. channel در همهٔ آن‌ها هست، پس یک شنونده
## می‌تواند چند چنل را خدمت کند.
signal status_changed(status: String)
signal error_raised(code: String, message: String, channel: String)
signal subscribed(channel: String, revision: int)
signal unsubscribed(channel: String)
signal event_received(channel: String, event: String, data: Variant, event_id: String)
## بر خلافِ `here()` در مرجع که اگر اشتراک فعال باشد فوراً roster فعلی را صدا می‌زند،
## این سیگنال فقط هنگامِ رسیدنِ subscribed شلیک می‌شود؛ شنوندهٔ دیررس باید
## member_list() را بخواند.
signal presence_snapshot(channel: String, members: Array)
signal presence_joined(channel: String, user_id: String, user_info: Variant)
signal presence_left(channel: String, user_id: String, user_info: Variant)
## فقط وقتی auth_url تنظیم نشده: بازی grant را خودش می‌سازد و grant_provided می‌زند.
signal auth_requested(channel: String, socket_id: String)

var url := ""
var api_key := ""
## آدرسِ کاملِ route احراز (مثل https://host/api/broadcasting/auth). خالی = auth_requested.
var auth_url := ""
var auto_connect := true
var reconnect_enabled := true
## هدرهای اضافهٔ درخواستِ احراز — اگر سرورِ شما با session cookie کار می‌کند، مثلاً
## "Cookie: session=…" از لایهٔ ورود اینجا می‌آید و در فایل نمی‌نشیند.
var auth_headers: Array[String] = []
var last_error := ""

var _status := STATUS_DISCONNECTED
var _enabled := false
var _endpoint := ""
var _socket_id := ""
var _session := 0
var _attempts := 0
var _peer: WebSocketPeer = null
## channel -> {phase, timer, ready, roster, revision, seen, seen_order, node}
var _subs: Dictionary = {}
## channel -> میلی‌ثانیهٔ باقی‌مانده تا پایانِ مهلتِ unsubscribed
var _retiring: Dictionary = {}
var _heartbeat_ms := 0.0
var _deadline_ms := -1.0
var _reconnect_ms := -1.0
var _awaiting_pong := false
var _uplink_refused := false
var _pending_uplink: Array[String] = []


func _ready() -> void:
	set_process(false)
	if auto_connect and url != "" and api_key != "":
		connect_now()


func _process(delta: float) -> void:
	var ms := delta * 1000.0
	_tick_retiring(ms)
	_tick_subs(ms)
	if _deadline_ms > 0.0:
		_deadline_ms -= ms
		if _deadline_ms <= 0.0:
			_deadline_ms = -1.0
			if _awaiting_pong:
				_protocol_failure("heartbeat_timeout", "Channel heartbeat timed out.", "")
			else:
				_protocol_failure("connection_timeout", "Channel welcome timed out.", "")
	if _reconnect_ms > 0.0:
		_reconnect_ms -= ms
		if _reconnect_ms <= 0.0:
			_reconnect_ms = -1.0
			_open()
	if _peer == null:
		return
	_heartbeat_ms -= ms
	if _heartbeat_ms <= 0.0:
		_heartbeat_ms = HEARTBEAT_MS
		if _socket_id != "" and not _awaiting_pong:
			if _send_frame({"v": 1, "type": "ping"}):
				_awaiting_pong = true
				_deadline_ms = HEARTBEAT_DEADLINE_MS
	_poll_socket()


# ── چرخهٔ حیاتِ اتصال ───────────────────────────────────────────────────────
func connect_now() -> bool:
	last_error = ""
	var built := build_endpoint(url, api_key)
	if String(built["err"]) != "":
		last_error = String(built["err"])
		push_warning("TezChannels: %s" % last_error)
		_set_status(STATUS_FAILED)
		return false
	_endpoint = String(built["url"])
	_enabled = true
	set_process(true)
	if _peer == null and _reconnect_ms <= 0.0:
		_open()
	return true


func disconnect_now() -> void:
	_enabled = false
	_attempts = 0
	_reconnect_ms = -1.0
	_invalidate()
	_set_status(STATUS_DISCONNECTED)
	set_process(false)


func socket_id() -> String:
	return _socket_id


func status() -> String:
	return _status


## http(s) به ws(s) تبدیل می‌شود، مسیرِ خالی یا "/" به /v1/channels/ws، و key به
## query می‌رود — دقیقاً مثلِ client.ts:83-91. خروجی همیشه {"err","url"} است تا
## «خطا» با «آدرسِ معتبر» قاطع نشود (هر دو String بودند و اولین نسخه همین را خراب کرد).
static func build_endpoint(raw_url: String, key: String) -> Dictionary:
	if raw_url.strip_edges() == "":
		return {"err": "TezChannels needs a url.", "url": ""}
	if key.strip_edges() == "":
		return {"err": "A public Tez API key is required.", "url": ""}
	var u := raw_url
	if u.begins_with("http://"):
		u = "ws://" + u.trim_prefix("http://")
	elif u.begins_with("https://"):
		u = "wss://" + u.trim_prefix("https://")
	elif not u.begins_with("ws://") and not u.begins_with("wss://"):
		return {"err": "Channels require a WS(S) or HTTP(S) URL.", "url": ""}
	var scheme_len := 6 if u.begins_with("ws://") else 7
	var body := u.substr(scheme_len)
	var slash := body.find("/")
	var query_at := body.find("?")
	var cut := -1
	if slash < 0:
		cut = query_at
	elif query_at < 0:
		cut = slash
	else:
		cut = min(slash, query_at)
	var host_part := body if cut < 0 else body.substr(0, cut)
	var rest := "" if cut < 0 else body.substr(cut)
	if host_part.find("@") >= 0 or u.find("#") >= 0:
		return {"err": "Channel URLs cannot contain credentials or fragments.", "url": ""}
	## path و query جدا می‌شوند، چون `new URL("https://h?x=1")` مسیرِ خالی دارد و
	## مرجع آن را به /v1/channels/ws تبدیل می‌کند در حالی که ?x=1 می‌ماند:
	## wss://h/v1/channels/ws?x=1&key=… (این را دقیقاً بردارِ endpoint ثابت کرد).
	var path := rest
	var query := ""
	if rest.begins_with("?"):
		path = ""
		query = rest
	elif rest.find("?") >= 0:
		var qi := rest.find("?")
		path = rest.substr(0, qi)
		query = rest.substr(qi)
	if path == "" or path == "/":
		path = PATH_DEFAULT
	var out := u.substr(0, scheme_len) + host_part + path
	## `String.percent_encode` در این build وجود ندارد (اندازه‌گیری: Parse Error)؛
	## معادلش `uri_encode()` است. برای کلیدهایِ الفبایی با
	## URLSearchParams مرجع یکی است، و همین در بردارهای endpoint سنجیده شده.
	var enc := key.uri_encode()
	if query != "":
		out += query + "&key=" + enc
	else:
		out += "?key=" + enc
	return {"err": "", "url": out}


## تنها جایی که آدرس واقعی ديال می‌شود. آزمون (tests/_fake_tez_channels.gd) این را
## no-op می‌کند تا فریم‌ها از بیرون تزریق شوند و هیچ دیالی به شبکه زده نشود.
func _dial(endpoint: String) -> Error:
	return _peer.connect_to_url(endpoint)


func _open() -> void:
	if not _enabled or _peer != null:
		return
	_set_status(STATUS_RECONNECTING if _attempts > 0 else STATUS_CONNECTING)
	_session += 1
	_peer = WebSocketPeer.new()
	## `_dial` تنها جاست که آدرس واقعی ديال می‌شود؛ آزمون آن را no-op می‌کند تا
	## فریم‌ها از بیرون تزریق شوند و هیچ دیالی به شبکه نزده شود.
	var err := _dial(_endpoint)
	if err != OK:
		_peer = null
		last_error = "Unable to create the channel WebSocket: %s" % error_string(err)
		_report("connection_error", last_error, "")
		_lost()
		return
	_awaiting_pong = false
	_heartbeat_ms = HEARTBEAT_MS
	_deadline_ms = CONNECTION_TIMEOUT_MS


## حلقهٔ خواناتِ سوکت. `_protocol_failure` وسطِ خواندن سوکت را null می‌کند و
## invalidate می‌کند، پس هر دور باید presence را دوباره چک کند — این اولین نسخه
## را روی فریمِ خرابِ دوم با «Null instance» می‌ترکاند.
func _poll_socket() -> void:
	if _peer == null:
		return
	_peer.poll()
	if _peer == null:
		return
	match _peer.get_ready_state():
		WebSocketPeer.State.STATE_OPEN:
			## API این build (Godot 4.7.2.custom_build) نام‌های قدیمی را نگه داشته:
			## get_available_packet_count/get_packet/was_string_packet — و نه
			## get_packet_count/put_text. اندازهٔ آفلاین این را نمی‌گرفت؛ اولین اجرای
			## زنده هر بسته را با «Nonexistent function» رد می‌کرد.
			while _peer != null and _peer.get_available_packet_count() > 0:
				var bytes: PackedByteArray = _peer.get_packet()
				if not _peer.was_string_packet():
					_protocol_failure("invalid_frame", "Channel frames must be text.", "")
					return
				_receive_text(bytes.get_string_from_utf8())
		WebSocketPeer.State.STATE_CLOSED:
			var code := _peer.get_close_code()
			var why := _peer.get_close_reason()
			# 1000/1001 = بستنِ نرمال؛ بقیه (۱۰۰۶ و …) یعنی شکستِ واقعی.
			if code != 1000 and code != 1001:
				_report("connection_error",
					"Channel WebSocket failed (code %d, %s): the server answers 403 before the upgrade unless this origin is allowed." % [code, why], "")
			_lost()
		_:
			pass


func _invalidate() -> void:
	_session += 1
	var old := _peer
	_peer = null
	_socket_id = ""
	_deadline_ms = -1.0
	_reconnect_ms = -1.0
	_awaiting_pong = false
	_heartbeat_ms = 0.0
	_retiring.clear()
	_pending_uplink.clear()
	## keys() یک کپیِ snapshot است؛ `_cancel`/`_reset_handle` هیچ کلیدی پاک نمی‌کنند.
	## `_subs` عمداً پاک نمی‌شود: مرجع هم اشتراک‌ها را نگه می‌دارد تا بعدِ reconnect
	## خودکار دوباره subscribe شوند (client.ts:271-273 و receive() در 323-326) —
	## اولین نسخه این‌جا `_subs.clear()` داشت و reconnect لابی را بی‌چنل می‌کرد.
	for name in _subs.keys():
		var e: Dictionary = _subs[name]
		_cancel(e)
		_reset_handle(name)
	if old != null:
		old.close()


func _lost() -> void:
	_invalidate()
	if not _enabled:
		return
	if not reconnect_enabled:
		_set_status(STATUS_FAILED)
		return
	## equal jitter (client.ts:280-285): نصفِ ثابت + نصفِ تصادفی، تا حلقهٔ داغ
	## درست نشود و سقفِ ۳۰ ثانیه هم حفظ بماند.
	var cap := minf(RECONNECT_MAX_MS, RECONNECT_INITIAL_MS * pow(2.0, float(min(_attempts, 30))))
	_attempts += 1
	_reconnect_ms = cap * (0.5 + randf() * 0.5)
	_set_status(STATUS_RECONNECTING)


func _send_frame(frame: Dictionary) -> bool:
	return _write_text(JSON.stringify(frame))


## تنها جایی که این کلاس به WebSocketPeer دست می‌زند. آزمون (و روزی holderِ
## جایگزین) همین یک متد را override می‌کند و بقیهٔ ماشین‌حالت خالص می‌ماند؛
## بدونِ این درز، هیچ راهی نبود که رفتارِ state machine را آفلاین سنجید.
func _write_text(text: String) -> bool:
	if _peer == null or _peer.get_ready_state() != WebSocketPeer.State.STATE_OPEN:
		return false
	if _peer.send_text(text) != OK:
		_protocol_failure("send_error", "Unable to send a channel frame.", "")
		return false
	return true


# ── عضویت ───────────────────────────────────────────────────────────────────
func subscribe(name: String) -> bool:
	if not validate_channel(name):
		_report("invalid_channel", "Channel names must contain 1–200 ASCII letters, digits, or ._:-.", name)
		return false
	if not _subs.has(name):
		_subs[name] = {
			"phase": PHASE_IDLE, "timer": 0.0, "ready": false, "roster": {},
			"revision": -1, "seen": {}, "seen_order": [], "node": null,
		}
	_request(name)
	return true


func private_channel(short_name: String) -> bool:
	return subscribe("private-" + short_name)


func presence_channel(short_name: String) -> bool:
	return subscribe("presence-" + short_name)


func leave(name: String) -> void:
	_release(name)


func leave_all() -> void:
	for name in _subs.keys():
		_release(String(name))


func is_subscribed(name: String) -> bool:
	return bool(_subs.get(name, {}).get("ready", false))


func member_list(name: String) -> Array:
	var roster: Dictionary = _subs.get(name, {}).get("roster", {})
	return _roster_list(roster)


func revision(name: String) -> int:
	return int(_subs.get(name, {}).get("revision", -1))


## معادلِ getter ی `client.channels` در مرجع. سیگنال‌ها replay نمی‌کنند، پس هر کس که
## بعدِ subscribed وصل می‌شود باید roster را با همین دو getter بخواند.
func channel_names() -> Array:
	return _subs.keys()


func _request(name: String) -> void:
	var e: Dictionary = _subs.get(name, {})
	if e.is_empty() or String(e["phase"]) != PHASE_IDLE:
		return
	if _socket_id == "" or _peer == null or _retiring.has(name):
		return
	if name.begins_with("private-") or name.begins_with("presence-"):
		_authorize(name)
	else:
		_send_subscribe(name, "")


func _release(name: String) -> void:
	var e: Dictionary = _subs.get(name, {})
	if e.is_empty():
		return
	var sent := String(e["phase"]) == PHASE_SUBSCRIBING or String(e["phase"]) == PHASE_SUBSCRIBED
	_subs.erase(name)
	_cancel(e)
	if sent and _socket_id != "":
		_retiring[name] = SUBSCRIPTION_TIMEOUT_MS
		_send_frame({"v": 1, "type": "unsubscribe", "channel": name})
	## در مرجع reset() بعدِ delete صدا می‌زند (client.ts:169-178): handle دیگر در
	## نقشه نیست ولی شنونده‌های presence یک hereِ خالی می‌گیرند. entry را نگه داشته‌ام
	## تا همان notify اینجا بسوزد.
	_reset_handle(name, e)


## grant یا از auth_url می‌آید (HTTPRequest) یا، اگر تنظیم نشده، از بازی خواسته
## می‌شود. هیچ کلیدِ امضایی این‌جا ساخته نمی‌شود؛ امضا کارِ سرور است.
func _authorize(name: String) -> void:
	var e: Dictionary = _subs[name]
	e["phase"] = PHASE_AUTHORIZING
	e["timer"] = AUTH_TIMEOUT_MS
	if auth_url == "":
		auth_requested.emit(name, _socket_id)
		return
	var req := HTTPRequest.new()
	req.timeout = AUTH_TIMEOUT_MS / 1000.0
	add_child(req)
	e["node"] = req
	var headers := PackedStringArray(["Content-Type: application/json", "Accept: application/json"])
	for h in auth_headers:
		headers.append(h)
	var body := JSON.stringify({"channel_name": name, "socket_id": _socket_id})
	req.request_completed.connect(_on_auth_completed.bind(name, _session, _socket_id))
	var err := req.request(auth_url, headers, HTTPClient.METHOD_POST, body)
	if err != OK:
		_cancel(e)
		_report("auth_error", "Channel authorization request failed: %s" % error_string(err), name)


func _on_auth_completed(result: int, http_code: int, _hdrs: PackedStringArray, body: PackedByteArray, name: String, session: int, sid: String) -> void:
	var e: Dictionary = _subs.get(name, {})
	var alive := not e.is_empty() and session == _session and sid == _socket_id \
		and String(e.get("phase", "")) == PHASE_AUTHORIZING
	if not alive:
		_free_auth_node(e)
		return
	var auth := ""
	if result == HTTPRequest.Result.RESULT_SUCCESS and http_code >= 200 and http_code < 300:
		var parsed: Variant = JSON.parse_string(body.get_string_from_utf8())
		if parsed is Dictionary and String((parsed as Dictionary).get("auth", "")) != "":
			auth = String((parsed as Dictionary)["auth"]).strip_edges()
	_free_auth_node(e)
	if auth == "":
		e["node"] = null
		_cancel(e)
		_report("auth_error", "Channel authorization failed.", name)
		return
	e["node"] = null
	_send_subscribe(name, auth)


func _free_auth_node(e: Dictionary) -> void:
	var node: Variant = e.get("node")
	if node is HTTPRequest and is_instance_valid(node):
		(node as HTTPRequest).queue_free()


## بازی/رلهٔ محلی grant را از جای دیگری می‌آورد: auth_requested را می‌گیرد و این
## را صدا می‌زند. مسیرِ تستِ آفلاینِ state machine هم همین است.
func grant_provided(name: String, auth: String) -> void:
	var e: Dictionary = _subs.get(name, {})
	if e.is_empty() or String(e["phase"]) != PHASE_AUTHORIZING:
		return
	if auth.strip_edges() == "":
		_cancel(e)
		_report("auth_error", "Channel authorization failed.", name)
		return
	_send_subscribe(name, auth)


func _send_subscribe(name: String, auth: String) -> void:
	var e: Dictionary = _subs[name]
	e["phase"] = PHASE_SUBSCRIBING
	e["timer"] = SUBSCRIPTION_TIMEOUT_MS
	var frame := {"v": 1, "type": "subscribe", "channel": name}
	if auth != "":
		frame["auth"] = auth
	if not _send_frame(frame):
		_cancel(e)


# ── دریافتِ فریم ────────────────────────────────────────────────────────────
func _receive_text(raw: String) -> void:
	var res := parse_frame(raw)
	if not bool(res["ok"]):
		_protocol_failure(String(res["code"]), String(res["message"]), "")
		return
	_receive(res["frame"])


func _receive(frame: Variant) -> void:
	var f: Dictionary = frame
	var kind := String(f.get("type", ""))
	if kind == "welcome":
		if _socket_id != "":
			_protocol_failure("invalid_frame", "Duplicate channel welcome.", "")
			return
		_deadline_ms = -1.0
		_socket_id = String(f["socket_id"])
		_pending_uplink.clear()
		_attempts = 0
		_uplink_refused = false
		_heartbeat_ms = HEARTBEAT_MS
		_set_status(STATUS_CONNECTED)
		for name in _subs.keys():
			_request(String(name))
		return
	if kind == "error":
		var code := String(f.get("code", ""))
		var chan := String(f.get("channel", ""))
		## سرور client event را با یک invalid_requestِ بی‌channel رد می‌کند، پس
		## نسبت‌دادن باید از فریم‌هایی که خودمان نوشتیم انجام شود (client.ts:48-51).
		if chan == "" and code == "invalid_request" and _pending_uplink.size() > 0:
			_uplink_refused = true
			var victims := _pending_uplink.duplicate()
			_pending_uplink.clear()
			for ch in victims:
				_report("unsupported", refused_uplink_message(), String(ch))
			return
		if chan != "":
			if _retiring.has(chan):
				return
			var e: Dictionary = _subs.get(chan, {})
			if not e.is_empty():
				_cancel(e)
				_reset_handle(chan)
		_report(code, String(f.get("message", "")), chan)
		return
	if _socket_id == "":
		_protocol_failure("invalid_frame", "Channel frame received before welcome.", "")
		return
	match kind:
		"ping":
			_send_frame({"v": 1, "type": "pong"})
		"pong":
			_awaiting_pong = false
			_deadline_ms = -1.0
		"unsubscribed":
			var chan2 := String(f.get("channel", ""))
			if _retiring.has(chan2):
				_retiring.erase(chan2)
				if _subs.has(chan2):
					_request(chan2)
				unsubscribed.emit(chan2)
			else:
				var e2: Dictionary = _subs.get(chan2, {})
				if not e2.is_empty():
					_cancel(e2)
					_reset_handle(chan2)
		_:
			_route_to_channel(f)


func _route_to_channel(f: Dictionary) -> void:
	var chan := String(f.get("channel", ""))
	if not _subs.has(chan) or _retiring.has(chan):
		return
	var e: Dictionary = _subs[chan]
	var phase := String(e["phase"])
	match String(f.get("type", "")):
		"subscribed":
			if phase != PHASE_SUBSCRIBING:
				return
			e["timer"] = 0.0
			e["phase"] = PHASE_SUBSCRIBED
			_accept(chan, f)
		"event", "member_added", "member_removed":
			if phase == PHASE_SUBSCRIBED:
				_accept(chan, f)
		_:
			pass


## accept() در channel.ts:107-143 — چون اینجا handle آبجکتی نداریم، حالتِ هر چنل
## در _subs می‌نشیند و سیگنال‌ها channel را argument می‌گیرند.
func _accept(chan: String, f: Dictionary) -> void:
	if not _subs.has(chan):
		return
	var e: Dictionary = _subs[chan]
	var kind := String(f.get("type", ""))
	match kind:
		"subscribed":
			if bool(e["ready"]):
				return
			var roster := {}
			for m in (f.get("members", []) as Array):
				if not (m is Dictionary):
					continue
				var uid := String((m as Dictionary).get("user_id", ""))
				roster[uid] = {"user_id": uid, "user_info": (m as Dictionary).get("user_info")}
			e["roster"] = roster
			e["revision"] = int(f["revision"]) if validate_revision(f.get("revision")) else -1
			e["ready"] = true
			if chan.begins_with("presence-"):
				presence_snapshot.emit(chan, _roster_list(roster))
			subscribed.emit(chan, int(e["revision"]))
		"event":
			if not bool(e["ready"]):
				return
			var eid := String(f.get("event_id", ""))
			var seen: Dictionary = e["seen"]
			var order: Array = e["seen_order"]
			if seen.has(eid):
				return
			seen[eid] = true
			order.append(eid)
			if order.size() > SEEN_LIMIT:
				seen.erase(order.pop_front())
			event_received.emit(chan, String(f.get("event", "")), f.get("data"), eid)
		"member_added", "member_removed":
			if not bool(e["ready"]):
				return
			if not f.has("revision"):
				_apply_unversioned_presence(chan, e, f)
				return
			var rev := int(f.get("revision", 0))
			var cur := int(e["revision"])
			if cur >= 0 and rev <= cur:
				return
			if cur < 0 or rev != cur + 1:
				_protocol_failure("presence_gap", "Presence revision gap; a fresh snapshot is required.", chan)
				return
			var uid2 := String(f.get("user_id", ""))
			var roster2: Dictionary = e["roster"]
			var had := roster2.has(uid2)
			if (kind == "member_added" and had) or (kind == "member_removed" and not had):
				_protocol_failure("invalid_presence", "Inconsistent presence transition.", chan)
				return
			e["revision"] = rev
			if kind == "member_added":
				roster2[uid2] = {"user_id": uid2, "user_info": f.get("user_info")}
				presence_joined.emit(chan, uid2, f.get("user_info"))
			else:
				var prev: Variant = roster2[uid2]
				roster2.erase(uid2)
				presence_left.emit(chan, uid2, (prev as Dictionary).get("user_info") if prev is Dictionary else null)
		_:
			pass


## Pusher presence frames carry no revision, so they are applied idempotently.
func _apply_unversioned_presence(chan: String, e: Dictionary, f: Dictionary) -> void:
	var uid := String(f.get("user_id", ""))
	var roster: Dictionary = e["roster"]
	var had := roster.has(uid)
	if String(f["type"]) == "member_added":
		roster[uid] = {"user_id": uid, "user_info": f.get("user_info")}
		if not had:
			presence_joined.emit(chan, uid, f.get("user_info"))
	elif had:
		var prev: Variant = roster[uid]
		roster.erase(uid)
		presence_left.emit(chan, uid, (prev as Dictionary).get("user_info") if prev is Dictionary else null)


func _roster_list(roster: Dictionary) -> Array:
	var out: Array = []
	for uid in roster.keys():
		out.append(roster[uid])
	return out


func _reset_handle(chan: String, entry: Dictionary = {}) -> void:
	var e := entry if not entry.is_empty() else (_subs.get(chan, {}) as Dictionary)
	if e.is_empty():
		return
	var notify := bool(e["ready"]) or (e["roster"] as Dictionary).size() > 0
	e["ready"] = false
	e["revision"] = -1
	e["roster"] = {}
	e["seen"] = {}
	e["seen_order"] = []
	if notify and chan.begins_with("presence-"):
		presence_snapshot.emit(chan, [])


# ── تایمرها ──────────────────────────────────────────────────────────────────
## انقضاها اول جمع می‌شوند و بعد اجرا، چون یک `_protocol_failure` وسطِ حلقه
## `_subs` را خالی می‌کند و ادامهٔ iteration روی کلیدِ پریده خطاست.
func _tick_subs(ms: float) -> void:
	var expired: Array = []
	for name in _subs.keys():
		var e: Dictionary = _subs[name]
		var t := float(e["timer"])
		if t <= 0.0:
			continue
		t -= ms
		e["timer"] = maxf(t, 0.0)
		if t <= 0.0:
			expired.append([String(name), String(e["phase"])])
	for row in expired:
		if not _subs.has(row[0]):
			continue
		var e2: Dictionary = _subs[row[0]]
		e2["timer"] = 0.0
		if row[1] == PHASE_AUTHORIZING:
			_cancel(e2)
			_report("auth_timeout", "Channel authorization timed out.", String(row[0]))
		elif row[1] == PHASE_SUBSCRIBING:
			_protocol_failure("subscription_timeout", "Subscribe acknowledgement timed out.", String(row[0]))
			return


func _tick_retiring(ms: float) -> void:
	if _retiring.is_empty():
		return
	var expired: Array = []
	for name in _retiring.keys():
		var t := float(_retiring[name]) - ms
		_retiring[name] = maxf(t, 0.0)
		if t <= 0.0:
			expired.append(String(name))
	for name in expired:
		_retiring.erase(name)
		_protocol_failure("subscription_timeout", "Unsubscribe acknowledgement timed out.", name)
		return


func _cancel(e: Dictionary) -> void:
	e["phase"] = PHASE_IDLE
	e["timer"] = 0.0
	_free_auth_node(e)
	e["node"] = null


func _set_status(next: String) -> void:
	if next == _status:
		return
	_status = next
	status_changed.emit(next)


func _protocol_failure(code: String, message: String, chan: String) -> void:
	_lost()
	_report(code, message, chan)


func _report(code: String, message: String, chan: String) -> void:
	last_error = message
	error_raised.emit(code, message, chan)


# ── uplink: فقط برای این که سکوتِ بی‌دلیل نشود ──────────────────────────────
## سرور جزِ چهار فریمِ مجاز هیچ client event را نمی‌پذیرد و پاسخ را به هیچ channel
## ای نسبت نمی‌دهد؛ مرجع این refus را latch می‌کند تا بازی فکر نکند پیامی رفته است
## (client.ts:50، 188-196). whisper هم همین‌جا هیچ‌وقت نوشته نمی‌شود: در مرجع
## همیشه throw است، پس stubِ پرتاب‌کننده ارزشی اضافه نمی‌کند.
static func refused_uplink_message() -> String:
	return "Tez channels are downlink-only; publish from your server via POST /v1/channels/events, or use TezClient.sendData for room uplink."


func send_event(chan: String, event: String, data: Variant) -> bool:
	if not validate_event(event):
		_report("invalid_event", "Event names must contain 1–200 UTF-8 bytes without control characters.", chan)
		return false
	if _uplink_refused:
		_report("unsupported", refused_uplink_message(), chan)
		return false
	if not _send_frame({"v": 1, "type": "event", "channel": chan, "event": event, "data": data}):
		return false
	if not _pending_uplink.has(chan):
		_pending_uplink.append(chan)
	return true


# ── اعتبارسنجیِ فریم (parseFrame در protocol.ts:56-109) ─────────────────────
## static و مستقل از سوکت — همان چیزی که با بردارهایِ تولیدشده از
## dist/channels/protocol.js آفلاین قابلِ سنجش است.
static func parse_frame(raw: Variant) -> Dictionary:
	if typeof(raw) != TYPE_STRING:
		return _bad_frame()
	var parsed: Variant = JSON.parse_string(String(raw))
	if not (parsed is Dictionary):
		return _bad_frame()
	var f: Dictionary = parsed
	## قالبِ سازگار با Pusher: {"event":"…","data":"…","channel":"…"} بدونِ type.
	if not f.has("type") and f.get("event") is String:
		var n: Dictionary = normalize_pusher(f)
		## normalize_pusher یا یک فریمِ خالص می‌دهد یا همان پوششِ خطا (که کلیدِ ok
		## دارد)؛ هیچ فریمِ واقعی کلیدِ ok ندارد، پس همین تفکیک کافی است. بدونِ این
		## پوشش، فریم‌های Pusher لخت برمی‌گشتند و `_receive_text` آن‌ها را
		## invalid_frame می‌خواند.
		if n.has("ok"):
			return n
		return {"ok": true, "frame": n, "code": "", "message": ""}
	## `float` نه `int`: JSON این build همهٔ عدد را float می‌دهد و 1.5 در مرجع با
	## `v !== 1` رد می‌شود، ولی int(1.5)==1 آن را می‌پذیرفت.
	if float(f.get("v", 0)) != 1.0 or not (f.get("type") is String):
		return _bad_frame()
	if f.has("channel") and not validate_channel(String(f["channel"])):
		return _bad_frame()
	match String(f["type"]):
		"welcome":
			if not validate_text(f.get("socket_id"), 200):
				return _bad_frame()
		"ping", "pong":
			pass
		"error":
			if not validate_text(f.get("code"), 200) or not (f.get("message") is String) \
					or String(f["message"]).length() > 4096:
				return _bad_frame()
		"unsubscribed":
			if not (f.get("channel") is String):
				return _bad_frame()
		"subscribed":
			if not (f.get("channel") is String):
				return _bad_frame()
			var has_rev := f.has("revision") and f["revision"] != null
			if has_rev and not validate_revision(f["revision"]):
				return _bad_frame()
			if String(f["channel"]).begins_with("presence-") \
					and (not (f.get("members") is Array) or not has_rev):
				return _bad_frame()
			if f.get("members") is Array:
				var ids := {}
				for m in (f["members"] as Array):
					if not (m is Dictionary):
						return _bad_frame()
					var md: Dictionary = m
					if not validate_text(md.get("user_id"), 128) or not validate_json(md.get("user_info")) \
							or ids.has(md.get("user_id")):
						return _bad_frame()
					ids[md.get("user_id")] = true
		"event":
			if not (f.get("channel") is String) or not validate_text(f.get("event"), 200) \
					or not validate_text(f.get("event_id"), 200) or not validate_json(f.get("data")):
				return _bad_frame()
		"member_added", "member_removed":
			if not (f.get("channel") is String) or not String(f["channel"]).begins_with("presence-") \
					or not validate_text(f.get("user_id"), 128) or not validate_revision(f.get("revision")):
				return _bad_frame()
			if String(f["type"]) == "member_added" and not validate_json(f.get("user_info")):
				return _bad_frame()
		_:
			return _bad_frame()
	return {"ok": true, "frame": f, "code": "", "message": ""}


static func _bad_frame() -> Dictionary:
	## هیچ ورودیِ خام، grant امضاشده یا جزئیاتِ parser لو نمی‌رود (protocol.ts:105-108).
	return {"ok": false, "frame": null, "code": "invalid_frame", "message": "Invalid Tez channel frame."}


## normalizePusherFrame در protocol.ts:112-187. خروجی همان قالبِ native است، پس
## بقیهٔ کلاینت تنها یک مسیر می‌خواند.
static func normalize_pusher(f: Dictionary) -> Dictionary:
	var event := String(f.get("event", ""))
	var chan := String(f.get("channel", ""))
	var raw: Variant = f.get("data")
	var data: Variant = raw
	if raw is String:
		var again: Variant = JSON.parse_string(String(raw))
		data = again if again != null else raw
	var d: Dictionary = data if data is Dictionary else {}
	match event:
		"pusher:connection_established":
			var sid := String(d.get("socket_id", "")) if d.get("socket_id") is String else ""
			if not validate_text(sid, 200):
				return _bad_frame()
			return {"v": 1, "type": "welcome", "socket_id": sid}
		"pusher:error":
			var msg := "Pusher error"
			var code := "pusher_error"
			if d.get("message") is String:
				msg = String(d["message"])
			if d.get("code") is String:
				code = String(d["code"])
			var out := {"v": 1, "type": "error", "code": code, "message": msg}
			if chan != "":
				out["channel"] = chan
			return out
		"pusher:ping":
			return {"v": 1, "type": "ping"}
		"pusher:pong":
			return {"v": 1, "type": "pong"}
		"pusher_internal:subscription_succeeded":
			if chan != "" and not validate_channel(chan):
				return _bad_frame()
			var res := {"v": 1, "type": "subscribed", "channel": chan}
			if chan.begins_with("presence-") and data is Dictionary:
				var pres: Variant = d.get("presence")
				if pres is Dictionary:
					var pd: Dictionary = pres
					var members: Array = []
					var hash: Variant = pd.get("hash")
					if hash is Dictionary:
						for uid in (hash as Dictionary).keys():
							members.append({"user_id": String(uid), "user_info": (hash as Dictionary)[uid]})
					res["members"] = members
			return res
		"pusher_internal:member_added":
			if chan != "" and not validate_channel(chan):
				return _bad_frame()
			var added_id := _pusher_user_id(d.get("user_id"))
			if not validate_text(added_id, 128):
				return _bad_frame()
			return {
				"v": 1, "type": "member_added", "channel": chan,
				"user_id": added_id, "user_info": d.get("user_info", null),
			}
		"pusher_internal:member_removed":
			if chan != "" and not validate_channel(chan):
				return _bad_frame()
			var removed_id := _pusher_user_id(d.get("user_id"))
			if not validate_text(removed_id, 128):
				return _bad_frame()
			return {
				"v": 1, "type": "member_removed", "channel": chan,
				"user_id": removed_id,
			}
		_:
			if chan != "" and not validate_channel(chan):
				return _bad_frame()
			return {
				"v": 1, "type": "event", "channel": chan, "event": event, "data": data,
				## مرجع event_id را با Date.now()+Math.random می‌سازد؛ اینجا ticks_usec
				## یکتاییِ لازم برای dedupe را می‌دهد (channel.ts:116).
				"event_id": "p:%d" % Time.get_ticks_usec(),
			}


static func validate_channel(name: Variant) -> bool:
	if not (name is String):
		return false
	var s := String(name)
	## private-encrypted- در مرجع throw unsupported است (protocol.ts:30) — یعنی رد.
	if s.begins_with("private-encrypted-"):
		return false
	if s.length() < 1 or s.length() > 200:
		return false
	for i in s.length():
		var c := s.unicode_at(i)
		var ok_char := (c >= 65 and c <= 90) or (c >= 97 and c <= 122) or (c >= 48 and c <= 57) \
			or c == 46 or c == 95 or c == 58 or c == 45
		if not ok_char:
			return false
	return true


static func validate_event(event: Variant) -> bool:
	return validate_text(event, 200)


## text() در protocol.ts:34-38: غیر‌خالی، حداکثر N بایتِ UTF-8، بدونِ کنترلی.
## surrogate تنها در Godot String امکان ندارد (کدپوینتِ جداگانه ذخیره می‌شود)، پس
## همان کدپوینت 0xD800..0xDFFF رد می‌شود تا فریمِ دست‌کاری‌شده از این در نگذرد.
static func validate_text(value: Variant, limit: int) -> bool:
	if not (value is String):
		return false
	var s := String(value)
	if s.length() == 0:
		return false
	if s.to_utf8_buffer().size() > limit:
		return false
	for i in s.length():
		var c := s.unicode_at(i)
		if c <= 0x1f or (c >= 0x7f and c <= 0x9f):
			return false
		if c >= 0xd800 and c <= 0xdfff:
			return false
	return true


## Pusher servers may send numeric user ids; JSON parses those as floats.
static func _pusher_user_id(value: Variant) -> String:
	if value is String:
		return value
	if value is int or (value is float and is_finite(value) and value == floorf(value)):
		return str(int(value))
	return ""


static func validate_revision(value: Variant) -> bool:
	if value is int:
		return int(value) >= 0
	if value is float:
		var f := float(value)
		return f >= 0.0 and f == floorf(f) and f < 9.0e15
	return false


static func validate_json(value: Variant) -> bool:
	match typeof(value):
		TYPE_NIL, TYPE_BOOL, TYPE_STRING, TYPE_INT:
			return true
		TYPE_FLOAT:
			var f := float(value)
			return not (is_nan(f) or is_inf(f))
		TYPE_ARRAY:
			for x in (value as Array):
				if not validate_json(x):
					return false
			return true
		TYPE_DICTIONARY:
			for k in (value as Dictionary).keys():
				if not validate_json((value as Dictionary)[k]):
					return false
			return true
	return false
