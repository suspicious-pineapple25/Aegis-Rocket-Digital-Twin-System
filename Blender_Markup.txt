import websockets
import sys
import site
import bpy
import asyncio
import json
import threading

user_site = site.getusersitepackages()
if user_site not in sys.path:
    sys.path.append(user_site)

sys_path = r"C:\Users\Rithwik Gajula\AppData\Local\Python\pythoncore-3.14-64\Lib\site-packages"
if sys_path not in sys.path:
    sys.path.append(sys_path)


latest_telemetry = {}


async def fetch_telemetry():
    uri = "ws://localhost:8000/ws/telemetry"
    global latest_telemetry

    try:
        async with websockets.connect(uri) as websocket:
            print("[Aegis Twin] Connected!")
            while True:
                response = await websocket.recv()
                latest_telemetry = json.loads(response)
    except Exception as e:
        print(f"[Aegis Twin] WS Error: {e}")


def start_websocket_thread():
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    loop.run_until_complete(fetch_telemetry())


ws_thread = threading.Thread(target=start_websocket_thread, daemon=True)
ws_thread.start()


def update_rocket_twin():
    global latest_telemetry
    if not latest_telemetry:
        return 0.05

    # We are tracking Node 101 (MAIN_FUEL_TANK)
    fuel_node = latest_telemetry.get("101")
    if not fuel_node:
        return 0.05

    battery = fuel_node.get("battery", 0)
    is_active = fuel_node.get("active", False)

    if "Flame_Mesh" in bpy.data.objects:
        flame = bpy.data.objects["Flame_Mesh"]

        if not is_active or battery <= 0:
            flame.hide_viewport = False
            flame.hide_render = False
        else:
            flame.hide_viewport = False
            flame.hide_render = False

            # Scale height proportionally
            scale_z = max(0.1, (battery / 100.0) * 1.5)
            flame.scale = (scale_z * 0.4, scale_z * 0.4, scale_z)

            # Bulletproof Shader Color Shift
            if "Mat_Flame" in bpy.data.materials:
                mat = bpy.data.materials["Mat_Flame"]
                if mat.use_nodes:
                    nodes = mat.node_tree.nodes
                    shader = nodes.get("Emission") or nodes.get(
                        "Principled BSDF")
                    if shader:
                        try:
                            # Automatically find the correct socket names
                            color_socket = "Emission Color" if "Emission Color" in shader.inputs else "Color"
                            strength_socket = "Emission Strength" if "Emission Strength" in shader.inputs else "Strength"

                            if battery > 50:
                                # Cyan
                                shader.inputs[color_socket].default_value = (
                                    0.0, 0.7, 1.0, 1.0)
                                shader.inputs[strength_socket].default_value = 20.0
                            else:
                                # Red
                                shader.inputs[color_socket].default_value = (
                                    1.0, 0.0, 0.0, 1.0)
                                shader.inputs[strength_socket].default_value = 35.0
                        except Exception as e:
                            pass  # Prevent timer crash if node setup is weird

    # Force Blender to visually update the screen
    bpy.context.view_layer.update()
    return 0.05


if not bpy.app.timers.is_registered(update_rocket_twin):
    bpy.app.timers.register(update_rocket_twin)
