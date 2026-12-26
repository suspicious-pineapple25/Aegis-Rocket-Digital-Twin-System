import asyncio
import time
import logging
from pydantic import BaseModel
import json
import httpx
import random
from contextlib import asynccontextmanager
from fastapi import FastAPI, WebSocket
from fastapi.middleware.cors import CORSMiddleware

logging.basicConfig(level=logging.INFO)


class DataTypes(BaseModel):
    sensor_id: int
    sensor_name: str
    sensor_value: float
    sensor_true: bool
    sensor_pressure: int
    sensor_battery: int


class Data_Randomizer():
    def __init__(self, sensor_id: int, sensor_name: str, base_battery: int = 100):
        self.sensor_id = sensor_id
        self.sensor_name = sensor_name
        self.battery = base_battery
        self.pressure = random.randint(300, 450)
        self.is_active = True

    def generate_telemetry(self) -> dict:
        if not self.is_active or self.battery <= 0:
            self.is_active = False
            return {
                "sensor_id": self.sensor_id,
                "sensor_name": self.sensor_name,
                "sensor_value": 0.0,
                "sensor_true": False,
                "sensor_pressure": 0,
                "sensor_battery": 0
            }

        # Drain battery progressively by 1 to 3 units per tick
        self.battery = max(0, self.battery - random.randint(1, 3))

        # Sensor value now drops proportionally with battery drain
        sensor_val = round((self.battery / 100.0) *
                           random.uniform(90.0, 100.0), 2)

        return {
            "sensor_id": self.sensor_id,
            "sensor_name": self.sensor_name,
            "sensor_value": sensor_val,
            "sensor_true": True,
            "sensor_pressure": self.pressure,
            "sensor_battery": self.battery
        }

    def recharge(self):
        self.battery = 100
        self.is_active = True


class AegisCore():
    def __init__(self):
        self.stack_history = []
        self.processing_queue = asyncio.Queue()
        self.heartbeat = {}
        self.nodes = {}
        self.black_box = []
        self.kill_map = {
            101: [303, 102],
            202: [101]
        }

    def push_phase(self, new_phase):
        self.stack_history.append(new_phase)

    def kill_logic(self, id):
        targets = self.kill_map.get(id, [])
        for t in targets:
            self.switch_state(t, False)
            self.log_data(
                t, f"CHAIN KILL: Node {t} shut down by parent {id}", logging.WARNING)
            self.kill_logic(t)

    async def push_command(self, command):
        await self.processing_queue.put(command)

    async def get_command(self):
        return await self.processing_queue.get()

    def log_data(self, id, msg, level):
        # FIX 1: Math filter removed. ALL logs go to console AND black_box.json
        logging.log(level=level, msg=msg)
        entry = {"status": level, "Id": int(id), "error": str(msg)}
        self.black_box.append(entry)

    def save_report(self):
        with open("black_box.json", "w") as f:
            json.dump(self.black_box, f, indent=4)

    def update_pulse(self, sensor_name, sensor_time):
        self.heartbeat[sensor_name] = sensor_time

    def get_pulse(self, sensor_name):
        return self.heartbeat.get(sensor_name, 0)

    def track_values(self, verified_data):
        packet = AegisProcessing(
            verified_data.sensor_id, verified_data.sensor_name, verified_data.sensor_value,
            verified_data.sensor_true, verified_data.sensor_pressure, verified_data.sensor_battery)
        self.nodes[verified_data.sensor_id] = packet

    def switch_state(self, id, new_status):
        if id in self.nodes:
            self.nodes[id].sensor_true = new_status

    def get_sitrep(self):
        # Broadcast ALL nodes so Blender receives explicit 'active: False' signals
        return {
            str(id): {
                "name": node.sensor_name,
                "value": node.sensor_value,
                "battery": node.sensor_battery,
                "active": node.sensor_true
            }
            for id, node in self.nodes.items()
        }


class AegisProcessing():
    def __init__(self, sensor_id, sensor_name, sensor_value, sensor_true, sensor_pressure, sensor_battery):
        self.sensor_id = sensor_id
        self.sensor_name = sensor_name
        self.sensor_value = sensor_value
        self.sensor_true = sensor_true
        self.sensor_pressure = sensor_pressure
        self.sensor_battery = sensor_battery


async def sensor_worker(core, simulator):
    while True:
        raw_packet = simulator.generate_telemetry()
        verified_data = DataTypes(**raw_packet)
        core.track_values(verified_data)
        current_time = time.time()

        if simulator.is_active:
            core.update_pulse(simulator.sensor_name, current_time)
        else:
            core.update_pulse(simulator.sensor_name, 0)
        await asyncio.sleep(0.5)


async def supervisor(core, id):
    logged_dead = False  # FIX 2: Prevents infinite spam in black_box
    while True:
        current_time = time.time()
        last_time = core.get_pulse(core.nodes[id].sensor_name)

        if last_time == 0 or (current_time - last_time) > 2.0:
            if not logged_dead:
                core.log_data(
                    id, msg=f"Sensor {core.nodes[id].sensor_name} is dead", level=logging.ERROR)
                core.save_report()
                logged_dead = True
        else:
            logged_dead = False
            core.log_data(
                id, msg=f"Sensor {core.nodes[id].sensor_name} : {core.nodes[id].sensor_value}", level=logging.INFO)

        await asyncio.sleep(0.2)


async def battery_supervisor(core, id):
    alert_sent = False  # FIX 3: Prevents flooding the AI worker queue
    while True:
        if id in core.nodes and core.nodes[id].sensor_true:
            battery = core.nodes[id].sensor_battery
            if battery > 80:
                core.log_data(
                    id, msg=f"[{core.nodes[id].sensor_name}] : Battery levels Normal", level=logging.INFO)
            elif 40 <= battery <= 80:
                core.log_data(
                    id, msg=f"[{core.nodes[id].sensor_name}] : Battery levels Low - Requesting to back up", level=logging.WARNING)
            else:
                if not alert_sent:
                    core.log_data(
                        id, msg=f"[{core.nodes[id].sensor_name}] : Battery levels VERY LOW!!!!!", level=logging.ERROR)
                    await core.push_command({
                        "sender_id": id,
                        "issue": "BATTERY_CRITICAL",
                        "priority": 1
                    })
                    core.save_report()
                    alert_sent = True
        await asyncio.sleep(1)


async def command_worker(core, worker_id):
    while True:
        packet = await core.get_command()
        id = packet.get("sender_id")
        issue = packet.get("issue")

        if issue == "BATTERY_CRITICAL":
            core.log_data(
                id, msg=f"Critical battery level detected in sensor by Worker [{worker_id}] : {core.nodes[id].sensor_name}. Initiating backup protocols.", level=logging.CRITICAL)
            ai_response = await AI_agent(core, issue, id)
            logging.info(
                f"[AI DIAGNOSTIC WORKER FOR {issue}--{worker_id}]: {ai_response}")
            core.switch_state(id, False)
            if id in simulators_map:
                simulators_map[id].is_active = False

        elif issue == "THRUSTER_FIRE":
            core.kill_logic(id)
            core.log_data(
                id, msg=f"Critical spike detected in sensor by Worker [{worker_id}] : {core.nodes[id].sensor_name}. Initiating kill logic.", level=logging.CRITICAL)
            ai_response = await AI_agent(core, issue, id)
            logging.info(
                f"[AI DIAGNOSTIC WORKER FOR {issue}--{worker_id}]: {ai_response}")


async def AI_agent(core, issue, id):
    prompt_text = f"""
        [SYSTEM: AEGISCORE TELEMETRY TRIAGE PROTOCOL]
        You are AegisCore AI, an autonomous system monitoring critical mission telemetry.
        An immediate hardware alert has been triggered on Node {id} ({core.nodes[id].sensor_name}).

        Alert Details:
        - Issue: {issue}
        - Battery Level: {core.nodes[id].sensor_battery}%
        - Sensor Reading: {core.nodes[id].sensor_value}

        Task: Output a strict 1-sentence emergency directive for ground operators.
        Do not include preambles, greetings, or conversational fluff.
        State the diagnostic and immediate corrective action directly.
        """
    payload = {
        "model": "llama3",
        "prompt": prompt_text,
        "stream": False
    }

    try:
        async with httpx.AsyncClient() as client:
            response = await client.post("http://localhost:11434/api/generate", json=payload, timeout=None)
            result = response.json()
            return result.get("response", "No response")
    except Exception as e:
        return f"Error connecting to Ollama: {e}"


aegis_engine = AegisCore()
simulators_map = {}


async def start_engine():
    tasks = []
    simulators = [
        Data_Randomizer(101, "MAIN_FUEL_TANK"),
        Data_Randomizer(202, "BUSTER"),
        Data_Randomizer(102, "OXYGEN_LEVEL")
    ]

    for sim in simulators:
        simulators_map[sim.sensor_id] = sim
        try:
            raw_packet = sim.generate_telemetry()
            verified_data = DataTypes(**raw_packet)
            aegis_engine.track_values(verified_data)
        except Exception as e:
            logging.error(f"Values given are Not-verified!! as {e}")
            continue

        tasks.append(sensor_worker(aegis_engine, sim))
        tasks.append(supervisor(aegis_engine, sim.sensor_id))
        tasks.append(battery_supervisor(aegis_engine, sim.sensor_id))

    for i in range(1, 4):
        tasks.append(command_worker(aegis_engine, i))

    await asyncio.gather(*tasks)


@asynccontextmanager
async def lifespan(app: FastAPI):
    engine_task = asyncio.create_task(start_engine())
    yield
    engine_task.cancel()

app = FastAPI(lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.websocket("/ws/telemetry")
async def live_data_feed(websocket: WebSocket):
    await websocket.accept()
    try:
        while True:
            live_data = aegis_engine.get_sitrep()
            await websocket.send_json(live_data)
            # FIX 4: 10 Hz telemetry stream to Blender
            await asyncio.sleep(0.1)
    except Exception:
        print("Error!!! Blender Disconnected")
