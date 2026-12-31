class_name TezTransport
extends RefCounted

## Transport interface for TezClient — mirrors the TS `TezTransport` contract:
## one send() = one datagram/frame, never fragmented or merged. The client
## drives everything through poll(); Godot has no event loop here, so both
## transports are non-blocking and state-machine based.

enum State { CLOSED, CONNECTING, OPEN }

var state := State.CLOSED
var last_error := ""
var label := "none"
## Received binary datagrams; the client drains this each frame.
var inbox: Array = []
## Received text frames (bridge control channel; WS transports only).
var control_inbox: Array = []
## True when a `{"type":"tez:repoint"}` control frame can retarget the peer
## leg through the bridge (WS tunnel).
var supports_repoint := false


func is_open() -> bool:
	return state == State.OPEN


## Begin bringing the transport up. Never blocks; poll() advances the state.
func open() -> void:
	push_warning("TezTransport.open() not implemented")


## Service the socket: append received frames to inbox/control_inbox and
## update `state`. Safe to call every frame.
func poll() -> void:
	pass


## Send one raw Tez datagram.
func send(_bytes: PackedByteArray) -> Error:
	return ERR_UNAVAILABLE


## Send a text frame on the bridge control channel (no-op for UDP).
func send_control(_text: String) -> void:
	pass


## Re-target an already-open transport in place (UDP). Default unsupported;
## the WS tunnel answers redirects with send_control(repoint) instead.
func reopen(_host: String, _port: int) -> Error:
	return ERR_UNAVAILABLE


func close() -> void:
	pass
