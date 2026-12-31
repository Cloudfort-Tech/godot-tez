class_name TezToken
extends RefCounted

## Handshake token minting/verification — exact mirror of the engine's auth
## module and the JS SDK's `src/token.ts`.
##
## Token layout (48 bytes, v1 global-key):
##   +--------+--------------+----------------------------+
## | nonce u64 LE | expiry u64 LE secs | HMAC-SHA256 head (32 B) |
##   +--------+--------------+----------------------------+
##
## With `--auth-key` unset (dev/LAN) the engine accepts any bytes. Production
## mints tokens server-side — never ship the shared key to players. Per-app
## v2 tokens (--auth-apps-mysql) are variable length; the client passes their
## bytes through opaquely, so no SDK support is needed for them.

const TOKEN_LEN := 48
const NONCE_LEN := 8
const EXPIRY_LEN := 8


## Mint a v1 token for `key` expiring after `ttl_secs` (unix seconds from now).
static func mint(key: PackedByteArray, ttl_secs: int) -> PackedByteArray:
	var head := PackedByteArray()
	head.resize(NONCE_LEN + EXPIRY_LEN)
	_write_u64_le(head, 0, int(Time.get_ticks_usec()))
	_write_u64_le(head, NONCE_LEN, int(Time.get_unix_time_from_system()) + maxi(ttl_secs, 0))
	var tag := hmac_sha256(key, head)
	var token := head + tag
	assert(token.size() == TOKEN_LEN)
	return token


static func mint_text(key: String, ttl_secs: int) -> PackedByteArray:
	return mint(key.to_utf8_buffer(), ttl_secs)


## Constant-time verification (signature + expiry), mirroring token.ts.
static func verify(key: PackedByteArray, token: PackedByteArray) -> bool:
	if token.size() != TOKEN_LEN:
		return false
	var head := token.slice(0, NONCE_LEN + EXPIRY_LEN)
	var tag := token.slice(NONCE_LEN + EXPIRY_LEN)
	var expected := hmac_sha256(key, head)
	var diff := 0
	for i in tag.size():
		diff |= expected[i] ^ tag[i]
	if diff != 0:
		return false
	var expires_at := _read_u64_le(token, NONCE_LEN)
	return int(Time.get_unix_time_from_system()) <= expires_at


## HMAC-SHA256 built on HashingContext (Godot has no native HMAC):
##   H(key ^ opad || H(key ^ ipad || msg)), per RFC 2104.
static func hmac_sha256(key: PackedByteArray, msg: PackedByteArray) -> PackedByteArray:
	const BLOCK := 64
	var k := key
	if k.size() > BLOCK:
		k = sha256(k)
	if k.size() < BLOCK:
		k.resize(BLOCK)  # zero-padded
	var ipad := PackedByteArray()
	ipad.resize(BLOCK)
	var opad := PackedByteArray()
	opad.resize(BLOCK)
	for i in BLOCK:
		ipad[i] = k[i] ^ 0x36
		opad[i] = k[i] ^ 0x5c
	var inner := HashingContext.new()
	inner.start(HashingContext.HASH_SHA256)
	inner.update(ipad)
	inner.update(msg)
	var ih: PackedByteArray = inner.finish()
	var outer := HashingContext.new()
	outer.start(HashingContext.HASH_SHA256)
	outer.update(opad)
	outer.update(ih)
	return outer.finish()


static func sha256(data: PackedByteArray) -> PackedByteArray:
	var h := HashingContext.new()
	h.start(HashingContext.HASH_SHA256)
	h.update(data)
	return h.finish()


static func _write_u64_le(buf: PackedByteArray, at: int, value: int) -> void:
	for i in range(8):
		buf[at + i] = (value >> (8 * i)) & 0xff


static func _read_u64_le(buf: PackedByteArray, at: int) -> int:
	var v := 0
	for i in range(8):
		v |= buf[at + i] << (8 * i)
	return v
