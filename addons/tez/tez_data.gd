class_name TezData
extends RefCounted

## Structured-data envelope codec for the legacy Chat channel — port of
## `src/data.ts`. The v1 wire had no generic payload carrier, so JSON/binary
## payloads ride on reliable Chat with a reserved NUL-prefix envelope:
##   envelope_prefix() + JSON   where JSON is {k, p} (payload) or {k, b} (base64).
## Plain chat never starts with NUL, so the two are unambiguous.
## Current clients prefer the native Custom message (TezClient.send_data);
## this codec keeps older envelope traffic readable.

## Built with char(0) rather than a literal escape for the same reason the TS
## source uses a unicode escape: GDScript string escapes of the
## unicode form are easy to mangle across copy/paste.


static func envelope_prefix() -> String:
	return char(0) + "t1:"


## Reliable structured payload as an envelope chat text (any JSON value).
static func encode_envelope(kind: int, payload: Variant) -> String:
	return envelope_prefix() + JSON.stringify({"k": kind, "p": payload})


## Reliable binary payload as an envelope chat text (base64 body).
static func encode_binary_envelope(kind: int, data: PackedByteArray) -> String:
	return envelope_prefix() + JSON.stringify({"k": kind, "b": Marshalls.raw_to_base64(data)})


## Parse a chat text. Returns {} for plain chat or a malformed envelope
## (surface it as chat), otherwise {kind, payload} or {kind, bytes}.
static func try_decode_envelope(text: String) -> Dictionary:
	var p := envelope_prefix()
	if not text.begins_with(p):
		return {}
	var parsed: Variant = JSON.parse_string(text.substr(p.length()))
	if not (parsed is Dictionary):
		return {}
	var env: Dictionary = parsed
	if not (env.get("k") is float or env.get("k") is int):
		return {}
	var kind := int(env["k"])
	if env.get("b") is String:
		var bytes := Marshalls.base64_to_raw(String(env["b"]))
		if bytes.is_empty() and String(env["b"]) != "":
			return {}
		return {"kind": kind, "bytes": bytes}
	return {"kind": kind, "payload": env.get("p")}


## True when this text could be sent as plain chat (NUL prefix is reserved).
static func is_plain_chat(text: String) -> bool:
	return text.is_empty() or text[0] != char(0)
