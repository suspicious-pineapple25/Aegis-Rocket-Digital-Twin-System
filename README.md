# Aegis Rocket Digital Twin System

A real-time 3D aerospace digital twin linking an asynchronous Python telemetry generator to a live Blender (`bpy`) 3D viewport and terminal monitor over WebSockets.

## System Architecture

```text
[Python Telemetry Backend] ──(WebSocket JSON @ ws://localhost:8000/ws/telemetry)──▶ [Blender Background Listener]
        │                                                                                  │
  Async Command Worker                                                            Thread-Safe State Dict
  (Failsafe Cutoff +                                                                       │
   Diagnostic Worker)                                                             Blender Main Thread Timer (20 Hz)
                                                                                           ├── Node 101 ──▶ Flame_Mesh Scale & Mat_Flame
                                                                                           └── Node 102 ──▶ mat_LED Status Emission
```
