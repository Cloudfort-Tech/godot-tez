extends Node2D

## Tez SDK demo — the smallest complete game-agnostic round trip:
## connect → join "godot-demo" → stream WASD input → draw every remote peer at
## its interpolated pose → press keys for action/chat/data.
##
## Run: drop this node in a scene, set client_host below (or your server),
## press Play. For web exports switch protocol to "ws" (raw UDP is
## unavailable in browsers).

const INTERP_DELAY := 0.1  # seconds rendered behind the newest sample

var client: TezClient
var local_pos := Vector2.ZERO
var local_facing := 0.0
var speed := 220.0


func _ready() -> void:
	client = TezClient.new()
	client.name = "TezClient"
	# Production endpoints (pick one):
	#   raw UDP:  host = "your-tez-server:9000"      protocol = "udp"
	#   WS tunnel: host = "wss://tez.cloudfort.ir/tez"  (or protocol "ws"
	#              + your own bridge_url)
	client.host = "127.0.0.1:9000"
	client.protocol = "auto"
	client.token = "godot-demo"
	client.room = "godot-demo"
	client.debug_log = true
	client.connected.connect(_on_connected)
	client.join_succeeded.connect(_on_joined)
	client.join_failed.connect(func(_n): push_warning("join failed"))
	client.disconnected.connect(func(r, d): push_warning("disconnected %s: %s" % [r, d]))
	client.player_joined.connect(func(p): print("peer joined: ", p))
	client.player_left.connect(func(p, _r): print("peer left: ", p))
	client.player_chat.connect(func(p, t): print("chat %d: %s" % [p, t]))
	client.data_received.connect(_on_data)
	add_child(client)
	client.start()


func _on_connected(peer: int, rate: int) -> void:
	print("welcome: peer %d, tick %d/s" % [peer, rate])
	client.predictor.initialize(local_pos, local_facing)


func _on_joined(_room: int, _name: String) -> void:
	client.send_chat("hello from Godot")
	client.send_data(1, {"kind": "greeting", "engine": "godot"})


func _on_data(peer: int, kind: int, payload: Variant) -> void:
	print("data %d kind=%d: %s" % [peer, kind, payload])


func _process(delta: float) -> void:
	# Local movement: predict, send input, reconcile from the authoritative
	# snapshots the client already applied to its world mirror.
	var dir := Input.get_vector("ui_left", "ui_right", "ui_up", "ui_down")
	if dir != Vector2.ZERO:
		local_facing = dir.angle()
	var vel := dir * speed
	client.predictor.integrate(vel, delta)
	client.send_input(vel, local_facing)
	if client.peer_id != 0:
		var self_view := client.world.ensure(client.peer_id)
		client.predictor.reconcile(self_view.position, self_view.facing, delta)
		local_pos = client.predictor.predicted_position
	queue_redraw()


func _unhandled_input(event: InputEvent) -> void:
	if event is InputEventKey and event.pressed and not event.echo and client.client_state >= TezClient.State.JOINED_ROOM:
		match event.keycode:
			KEY_SPACE:
				client.send_action(1, client.peer_id)
			KEY_ENTER:
				client.send_chat("ping!")


## Draw every remote peer at its interpolated pose (rendered behind by
## INTERP_DELAY so samples exist between snapshots).
func _draw() -> void:
	if client == null:
		return
	var now := client.network_time() - INTERP_DELAY
	for view in client.world.all():
		if view.peer_id == client.peer_id:
			continue
		var pose: Dictionary = view.sample_interpolated(now, INTERP_DELAY * 2.0)
		var p: Vector2 = pose["pos"]
		var f: float = pose["facing"]
		# A little arrow per peer.
		var tip := p + Vector2.RIGHT.rotated(f) * 18.0
		draw_circle(p, 12.0, Color(0.9, 0.4, 0.2, 0.9))
		draw_line(p, tip, Color.WHITE, 3.0)
		draw_string(ThemeDB.fallback_font, p + Vector2(-16, -22),
			"peer %d" % view.peer_id, HORIZONTAL_ALIGNMENT_LEFT, -1, 16, Color(0.3, 1.0, 0.4))
	if client.peer_id != 0:
		draw_circle(local_pos, 12.0, Color(0.2, 0.6, 1.0))
