class_name TezPredictor
extends RefCounted

## Local-player movement prediction — port of `src/predictor.ts`. The server
## stays authoritative (it integrates pos += vel * dt at its tick rate); this
## predictor integrates the same velocity locally and softly reconciles toward
## every authoritative snapshot instead of waiting a full round-trip.
## Works in both 2D (Vector2 + facing) and 3D (Vector3 + Quaternion) modes.

## Hard snap threshold (world units) for reconciliation errors.
var snap_distance := 3.0
## Per-second rate at which smaller errors are corrected.
var correction_rate := 10.0

var predicted_position := Vector2.ZERO
var predicted_facing := 0.0
var predicted_position_3d := Vector3.ZERO
var predicted_rotation := Quaternion.IDENTITY
var initialized := false


func initialize(position: Vector2, facing: float = 0.0) -> void:
	predicted_position = position
	predicted_facing = facing
	# 2D maps onto the XZ plane (y = 0), same convention as the JS SDK.
	predicted_position_3d = Vector3(position.x, 0.0, position.y)
	predicted_rotation = Quaternion.IDENTITY
	initialized = true


func initialize_3d(position: Vector3, rotation: Quaternion) -> void:
	predicted_position_3d = position
	predicted_rotation = rotation
	predicted_position = Vector2(position.x, position.z)
	predicted_facing = rotation.get_euler().y
	initialized = true


func integrate(desired_velocity: Vector2, dt: float) -> void:
	if not initialized:
		return
	predicted_position += desired_velocity * dt


func integrate_3d(desired_velocity: Vector3, dt: float) -> void:
	if not initialized:
		return
	predicted_position_3d += desired_velocity * dt


func reconcile(authoritative_position: Vector2, authoritative_facing: float, dt: float) -> void:
	if not initialized:
		initialize(authoritative_position, authoritative_facing)
		return
	var err := authoritative_position - predicted_position
	if err.length() > snap_distance:
		predicted_position = authoritative_position
	else:
		var t := minf(1.0, correction_rate * dt)
		predicted_position += err * t
	predicted_facing = authoritative_facing


func reconcile_3d(authoritative_position: Vector3, authoritative_rotation: Quaternion, dt: float) -> void:
	if not initialized:
		initialize_3d(authoritative_position, authoritative_rotation)
		return
	var err := authoritative_position - predicted_position_3d
	var t := minf(1.0, correction_rate * dt)
	if err.length() > snap_distance:
		predicted_position_3d = authoritative_position
	else:
		predicted_position_3d += err * t
	# Soft correction toward the authoritative rotation.
	predicted_rotation = predicted_rotation.slerp(authoritative_rotation, t)


func reset() -> void:
	initialized = false
