class_name TezWsTransport
extends TezTransport

## WebSocket datagram-tunnel transport — the restricted-network and web path
## to a Tez engine. A TezBridge process relays one raw Tez datagram per
## *binary* frame; *text* frames are an out-of-band JSON control channel
## (lobby glue + the `tez:repoint` redirect message). Port of
## `src/transports/websocket.ts`.
##
## Framing contract (must match the bridge, bit for bit):
##   binary frame = exactly one raw Tez datagram, unmodified;
##   text frame   = control JSON, surfaced through control_inbox.

var url := ""
var _ws: WebSocketPeer = null


func _init(p_url: String = "") -> void:
	label = "ws"
	supports_repoint = true
	if p_url != "":
		url = p_url


func open() -> void:
	last_error = ""
	if url == "":
		last_error = "TezWsTransport needs a ws:// or wss:// url"
		state = State.CLOSED
		return
	_ws = WebSocketPeer.new()
	var err := _ws.connect_to_url(url)
	if err != OK:
		_ws = null
		last_error = "connect_to_url %s: %s" % [url, error_string(err)]
		state = State.CLOSED
		return
	inbox.clear()
	control_inbox.clear()
	state = State.CONNECTING


func poll() -> void:
	if _ws == null or state == State.CLOSED:
		return
	_ws.poll()
	match _ws.get_ready_state():
		WebSocketPeer.STATE_OPEN:
			state = State.OPEN
			while _ws.get_available_packet_count() > 0:
				var raw: PackedByteArray = _ws.get_packet()
				if _ws.was_string_packet():
					control_inbox.append(raw.get_string_from_utf8())
				elif raw.size() > 0:
					inbox.append(raw)
		WebSocketPeer.STATE_CLOSED:
			var code := _ws.get_close_code()
			var reason := _ws.get_close_reason()
			if state == State.CONNECTING:
				last_error = "tunnel connect failed for %s (code %d %s)" % [url, code, reason]
			state = State.CLOSED
		_:
			pass


func send(bytes: PackedByteArray) -> Error:
	if _ws == null or state != State.OPEN:
		return ERR_UNCONFIGURED
	if bytes.size() > TezWire.MAX_PACKET:
		return FAILED
	return _ws.put_packet(bytes)


func send_control(text: String) -> void:
	if _ws == null or state != State.OPEN:
		return
	_ws.send_text(text)


## Reconnect after a loss: one fresh engine session behind the bridge.
## (Redirects go through send_control(repoint) instead, keeping the socket.)
func reopen(_host: String, _port: int) -> Error:
	close()
	open()
	return OK if state != State.CLOSED else ERR_CONNECTION_ERROR


func close() -> void:
	state = State.CLOSED
	if _ws != null:
		_ws.close()
		_ws = null
