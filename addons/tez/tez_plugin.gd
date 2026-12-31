@tool
extends EditorPlugin

## Registers the SDK classes as creatable custom nodes in the editor.
## All classes are plain scripts with class_name; the only node types worth
## adding from the scene dock are TezClient and TezChannels.

const BASE := "res://addons/tez/"


func _enter_tree() -> void:
	add_custom_type("TezClient", "Node",
		load(BASE + "tez_client.gd"), null)
	add_custom_type("TezChannels", "Node",
		load(BASE + "tez_channels.gd"), null)


func _exit_tree() -> void:
	remove_custom_type("TezClient")
	remove_custom_type("TezChannels")
