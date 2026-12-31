class_name TezAckTracker
extends RefCounted

## Cumulative ack tracker for reliable packets — port of `src/ack.ts`
## (itself a mirror of `tez-core::protocol::AckTracker`). Bit `i` of the
## bitmask covers sequence `highest - i`; the window is 32 wide.

const ACK_WINDOW := 32
const U32 := 0xFFFFFFFF
## How many recent sequence numbers are remembered to spot retransmissions.
const SEEN_SIZE := 1024

var _highest := 0
var _mask := 0
var _seen := PackedInt64Array()


func _init() -> void:
	_seen.resize(SEEN_SIZE)


## Record a reliable sequence number. Returns true the first time it is seen
## and false for a retransmission, which must be acked but not delivered again.
func observe(seq: int) -> bool:
	seq = seq & U32
	var slot := seq % SEEN_SIZE
	var fresh := _seen[slot] != seq
	_seen[slot] = seq
	if _mask == 0:
		_highest = seq
		_mask = 1
		return fresh
	var ahead := (seq - _highest) & U32
	if ahead < 0x80000000:
		_mask = (((_mask << ahead) | 1) & U32) if ahead < ACK_WINDOW else 1
		_highest = seq
	else:
		var behind := (_highest - seq) & U32
		if behind < ACK_WINDOW:
			_mask = (_mask | (1 << behind)) & U32
	return fresh


## The ack frame to send, or an empty Dictionary when nothing reliable was
## seen. Pass the sequence that was just received: one that already fell out of
## the window gets an ack of its own, or its sender would resend it forever.
func ack(received := -1) -> Dictionary:
	if _mask == 0:
		return {}
	if received >= 0:
		var behind := (_highest - received) & U32
		if behind >= ACK_WINDOW and behind < 0x80000000:
			return {"seq": received & U32, "bitmask": 1}
	return {"seq": _highest, "bitmask": _mask}


func reset() -> void:
	_highest = 0
	_mask = 0
	_seen.fill(0)
