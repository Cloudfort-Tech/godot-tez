class_name TezUdpTransport
extends TezTransport

## Raw UDP datagram transport (desktop/mobile/console exports). Speaks the Tez
## wire protocol directly to `host:port` — the lowest-latency path. Not
## available in web exports (no raw UDP there); use TezWsTransport there.

var host := "127.0.0.1"
var port := 9000
## Optional local bind port (0 = ephemeral). Some restrictive NATs want a
## fixed source port; the engine does not care.
var local_port := 0

var _udp := PacketPeerUDP.new()


func _init(p_host: String = "", p_port: int = 0) -> void:
	label = "udp"
	if p_host != "":
		host = p_host
	if p_port > 0:
		port = p_port


func open() -> void:
	last_error = ""
	_udp.close()  # a connected socket cannot be re-targeted in place
	if local_port > 0:
		var err := _udp.bind(local_port)
		if err != OK:
			last_error = "bind %d: %s" % [local_port, error_string(err)]
			state = State.CLOSED
			return
	# A connected socket only delivers datagrams that come from the server, so
	# nobody else can inject packets into the session.
	var err2 := _udp.connect_to_host(host, port)
	if err2 != OK:
		last_error = "connect_to_host %s:%d: %s" % [host, port, error_string(err2)]
		state = State.CLOSED
		return
	# Datagram sockets have no handshake layer — the protocol handshake
	# (Hello/Welcome) decides whether the link actually works.
	state = State.OPEN


func poll() -> void:
	if state != State.OPEN:
		return
	# A failed send shows up here as a socket error; surface it but stay up —
	# server silence on the client side is the authoritative liveness check.
	while _udp.get_available_packet_count() > 0:
		var raw: PackedByteArray = _udp.get_packet()
		if raw.size() > 0:
			inbox.append(raw)


func send(bytes: PackedByteArray) -> Error:
	if state != State.OPEN:
		return ERR_UNCONFIGURED
	if bytes.size() > TezWire.MAX_PACKET:
		return FAILED
	return _udp.put_packet(bytes)


func reopen(p_host: String, p_port: int) -> Error:
	host = p_host
	port = p_port
	open()
	return OK if state == State.OPEN else ERR_CONNECTION_ERROR


func close() -> void:
	state = State.CLOSED
	_udp.close()


## Fresh socket after close(): Godot reuses buffers fine, but a new peer
## object guarantees no stale NAT mapping assumptions.
func reset_peer() -> void:
	_udp = PacketPeerUDP.new()
