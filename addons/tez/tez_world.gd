class_name TezWorldMirror
extends RefCounted

## Client-side mirror of the authoritative room state — port of
## `src/world.ts`. The engine's state model is planar pos/vel/facing plus
## optional 3D fields (pos3d, vel3d, rotation, scale); every view keeps a
## receive-timestamped sample ring so renderers of any dimension can sample
## smooth poses between snapshots.

const BUFFER_SIZE := 32
## Positions jumping farther than this between consecutive samples reset the
## interpolation history — never sweep across a discontinuity.
const TELEPORT_DISTANCE := 25.0
## UDP can reorder snapshots. One at most this many ticks behind is late; a
## bigger step back means the server's tick counter restarted.
const MAX_LATE_TICKS := 300

var players := {}
## Server tick of the most recently applied snapshot.
var last_tick := 0


func count() -> int:
	return players.size()


## All players in the current room, including the local one.
func all() -> Array:
	return players.values()


func get_view(peer_id: int) -> TezPlayerView:
	return players.get(peer_id)


## Get or create the view for a peer (new views start at the deterministic
## spawn grid). Handy when the joined event arrives before the first snapshot.
func ensure(peer_id: int) -> TezPlayerView:
	var view: TezPlayerView = players.get(peer_id)
	if view == null:
		view = TezPlayerView.new(peer_id)
		players[peer_id] = view
	return view


func remove(peer_id: int) -> bool:
	return players.erase(peer_id)


func clear() -> void:
	players.clear()
	last_tick = 0


## Apply a decoded snapshot (deltas onto per-player views, stamped with the
## client network clock `now` in seconds).
func apply_snapshot(tick: int, deltas: Array, now: float) -> void:
	for d in deltas:
		ensure(int(d["peer"])).apply_delta(d, tick, now)
	if deltas.size() > 0 and not is_older_tick(tick, last_tick):
		last_tick = tick


## True when `tick` is a late arrival relative to `reference` (u32 wrap-safe).
static func is_older_tick(tick: int, reference: int) -> bool:
	var behind := (reference - tick) & 0xFFFFFFFF
	return behind > 0 and behind <= MAX_LATE_TICKS


# ── deterministic spawn (mirrors PlayerState::spawn) ────────────────────────
static func spawn_position(peer_id: int) -> Vector2:
	return Vector2(float(peer_id % 32) * 4.0, float(int(peer_id / 32.0) % 32) * 4.0)


static func spawn_position_3d(peer_id: int) -> Vector3:
	var p := spawn_position(peer_id)
	return Vector3(p.x, 0.0, p.y)


class TezPlayerView:
	extends RefCounted

	var peer_id := 0
	# 2D (planar) state — the engine's authoritative model.
	var position := Vector2.ZERO
	var velocity := Vector2.ZERO
	var facing := 0.0
	# 3D extras — populated when the host publishes pos3d/vel3d/rotation/scale.
	var position_3d := Vector3.ZERO
	var velocity_3d := Vector3.ZERO
	var rotation := Quaternion.IDENTITY
	var scale := Vector3.ONE
	var last_tick := 0
	## True once at least one full (F_ALL) snapshot has been applied.
	var has_full_snapshot := false

	const FIELDS: Array[String] = ["pos", "vel", "facing", "pos3d", "vel3d", "rotation", "scale"]

	## Tick that last wrote each field (-1 = never), so that a late snapshot
	## cannot overwrite newer state.
	var _field_ticks: Array[int] = [-1, -1, -1, -1, -1, -1, -1]
	var _buf: Array = []
	var _start := 0
	var _count := 0

	func _init(pid: int) -> void:
		peer_id = pid
		position = TezWorldMirror.spawn_position(pid)
		position_3d = TezWorldMirror.spawn_position_3d(pid)
		_buf.resize(TezWorldMirror.BUFFER_SIZE)
		for i in range(TezWorldMirror.BUFFER_SIZE):
			_buf[i] = {}


	## delta: one decoded PlayerDelta dict (from TezWire), tick: snapshot tick,
	## now: client network-clock seconds at receive time.
	func apply_delta(delta: Dictionary, tick: int, now: float) -> void:
		var late := TezWorldMirror.is_older_tick(tick, last_tick)
		var changed := false
		for i in FIELDS.size():
			var field := FIELDS[i]
			if not delta.has(field):
				continue
			if _field_ticks[i] >= 0 and TezWorldMirror.is_older_tick(tick, _field_ticks[i]):
				continue
			_field_ticks[i] = tick
			changed = true
			match field:
				"pos": position = delta[field]
				"vel": velocity = delta[field]
				"facing": facing = float(delta[field])
				"pos3d": position_3d = delta[field]
				"vel3d": velocity_3d = delta[field]
				"rotation": rotation = delta[field]
				"scale": scale = delta[field]
		if late and not changed:
			return  # nothing in it is news
		if not late:
			last_tick = tick
		if int(delta.get("mask", 0)) == TezWire.F_ALL:
			has_full_snapshot = true

		# Discontinuities wipe history (2D distance, like the JS mirror).
		if _count > 0:
			var last: Dictionary = _at(_count - 1)
			var d := position - Vector2(last["x"], last["y"])
			if d.length_squared() > TezWorldMirror.TELEPORT_DISTANCE * TezWorldMirror.TELEPORT_DISTANCE:
				_start = 0
				_count = 0

		var end := (_start + _count) % TezWorldMirror.BUFFER_SIZE
		_buf[end] = {
			"time": now,
			"x": position.x, "y": position.y, "facing": facing,
			"x3": position_3d.x, "y3": position_3d.y, "z3": position_3d.z,
			"rx": rotation.x, "ry": rotation.y, "rz": rotation.z, "rw": rotation.w,
			"sx": scale.x, "sy": scale.y, "sz": scale.z,
		}
		if _count == TezWorldMirror.BUFFER_SIZE:
			_start = (_start + 1) % TezWorldMirror.BUFFER_SIZE
		else:
			_count += 1

	func sample_count() -> int:
		return _count

	func _at(i: int) -> Dictionary:
		return _buf[(_start + i) % TezWorldMirror.BUFFER_SIZE]

	## Interpolated 2D pose at render_time (same clock as apply_delta's `now`).
	## Clamps outside the buffered range; extrapolates along velocity for at
	## most max_extrapolation seconds. Returns {pos: Vector2, facing: float}.
	func sample_interpolated(render_time: float, max_extrapolation: float) -> Dictionary:
		if _count == 0:
			return {"pos": position, "facing": facing}
		var newest: Dictionary = _at(_count - 1)
		if render_time >= newest["time"]:
			var ahead := minf(render_time - newest["time"], max_extrapolation)
			return {
				"pos": Vector2(newest["x"], newest["y"]) + velocity * ahead,
				"facing": newest["facing"],
			}
		var oldest: Dictionary = _at(0)
		if render_time <= oldest["time"]:
			return {"pos": Vector2(oldest["x"], oldest["y"]), "facing": oldest["facing"]}
		for i in range(_count - 1, 0, -1):
			var s1: Dictionary = _at(i)
			var s0: Dictionary = _at(i - 1)
			if render_time >= s0["time"] and render_time <= s1["time"]:
				var span: float = s1["time"] - s0["time"]
				var t: float = 1.0
				if span > 0.0:
					t = float(render_time - float(s0["time"])) / span
				return {
					"pos": Vector2(
						lerpf(s0["x"], s1["x"], t),
						lerpf(s0["y"], s1["y"], t)),
					"facing": TezWorldMirror.lerp_angle(s0["facing"], s1["facing"], t),
				}
		return {"pos": Vector2(newest["x"], newest["y"]), "facing": newest["facing"]}

	## Interpolated 3D pose at render_time. Returns
	## {pos: Vector3, rotation: Quaternion, scale: Vector3}.
	func sample_interpolated_3d(render_time: float, max_extrapolation: float) -> Dictionary:
		if _count == 0:
			return {"pos": position_3d, "rotation": rotation, "scale": scale}
		var newest: Dictionary = _at(_count - 1)
		if render_time >= newest["time"]:
			var ahead := minf(render_time - newest["time"], max_extrapolation)
			return {
				"pos": Vector3(newest["x3"], newest["y3"], newest["z3"]) + velocity_3d * ahead,
				"rotation": Quaternion(newest["rx"], newest["ry"], newest["rz"], newest["rw"]),
				"scale": Vector3(newest["sx"], newest["sy"], newest["sz"]),
			}
		var oldest: Dictionary = _at(0)
		if render_time <= oldest["time"]:
			return {
				"pos": Vector3(oldest["x3"], oldest["y3"], oldest["z3"]),
				"rotation": Quaternion(oldest["rx"], oldest["ry"], oldest["rz"], oldest["rw"]),
				"scale": Vector3(oldest["sx"], oldest["sy"], oldest["sz"]),
			}
		for i in range(_count - 1, 0, -1):
			var s1: Dictionary = _at(i)
			var s0: Dictionary = _at(i - 1)
			if render_time >= s0["time"] and render_time <= s1["time"]:
				var span: float = s1["time"] - s0["time"]
				var t: float = 1.0
				if span > 0.0:
					t = float(render_time - float(s0["time"])) / span
				return {
					"pos": Vector3(
						lerpf(s0["x3"], s1["x3"], t),
						lerpf(s0["y3"], s1["y3"], t),
						lerpf(s0["z3"], s1["z3"], t)),
					"rotation": Quaternion(
						s0["rx"], s0["ry"], s0["rz"], s0["rw"])
						.slerp(Quaternion(s1["rx"], s1["ry"], s1["rz"], s1["rw"]), t),
					"scale": Vector3(
						lerpf(s0["sx"], s1["sx"], t),
						lerpf(s0["sy"], s1["sy"], t),
						lerpf(s0["sz"], s1["sz"], t)),
				}
		return {
			"pos": Vector3(newest["x3"], newest["y3"], newest["z3"]),
			"rotation": Quaternion(newest["rx"], newest["ry"], newest["rz"], newest["rw"]),
			"scale": Vector3(newest["sx"], newest["sy"], newest["sz"]),
		}


## Shortest-arc angle interpolation (radians) — port of lerpAngle.
static func lerp_angle(a: float, b: float, t: float) -> float:
	var delta := fmod(b - a, TAU)
	if delta > PI:
		delta -= TAU
	if delta < -PI:
		delta += TAU
	return a + delta * t
