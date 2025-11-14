#!/usr/bin/env python3
"""
Virtual BACnet AC device + WebSocket bridge + realistic AC behavior.

- BACnet/IP on UDP 47808
- WebSocket on TCP 9308 (ws://host:9308/ws)
- Uses bacpypes 0.19.x (classic) + aiohttp + websockets-compatible JSON protocol
"""

import asyncio
import json
import logging
from threading import Thread

from aiohttp import web, WSMsgType

from bacpypes.app import BIPSimpleApplication
from bacpypes.local.device import LocalDeviceObject
from bacpypes.object import (
    AnalogValueObject,
    BinaryValueObject,
    MultiStateValueObject,
)
from bacpypes.core import run as bacnet_run

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("bacnet-ws-bridge")

# ---------------------------------------------------------------------------
# BACnet point definitions
# ---------------------------------------------------------------------------

# Object mapping: point name -> (objectType, instanceId)
# You can extend this map to include all your AC points
POINTS = {
    "Room Temp": ("analogValue", 1),            # °C (measured)
    "Temp Adjust": ("analogValue", 2),          # °C (setpoint)
    "Start Stop Status": ("binaryValue", 1),    # 0=OFF, 1=ON
    "Alarm": ("binaryValue", 2),                # 0=OK, 1=ALARM
    "Air Con Mode Status": ("multiStateValue", 1),  # 1=OFF, 2=COOL, 3=HEAT, 4=FAN
    "Elec Total Power": ("analogValue", 3),     # kWh (cumulative)
    "Compressor Status": ("binaryValue", 3),    # 0=OFF, 1=ON
    # You can map more later:
    # "Indoor Fan Status": ("binaryValue", 4),
    # "Heater Status": ("binaryValue", 5),
}

# Initial default state for each point
state_store = {}

# realistic AC simulation parameters
SIM_CONFIG = {
    "ambient_temp": 30.0,           # °C when AC is off
    "initial_room_temp": 28.0,      # start temp
    "cooling_rate": 0.15,           # °C per second when compressor ON (cooling)
    "heating_rate": 0.15,           # °C per second when heater ON (heating)
    "drift_rate": 0.02,             # °C per second towards ambient when OFF
    "deadband": 0.5,                # °C hysteresis around setpoint
    "compressor_power_kw": 3.5,     # kW when compressor ON
    "fan_power_kw": 0.2,            # kW when only fan ON
    "tick_seconds": 1.0,            # simulation step
}

# Fill state store with sane defaults
def init_state_store():
    # base defaults
    for name in POINTS.keys():
        state_store[name] = 0

    state_store["Room Temp"] = SIM_CONFIG["initial_room_temp"]
    state_store["Temp Adjust"] = 24.0
    state_store["Start Stop Status"] = 1  # ON by default
    state_store["Air Con Mode Status"] = 2  # COOL
    state_store["Alarm"] = 0
    state_store["Elec Total Power"] = 0.0
    state_store["Compressor Status"] = 0
    # optional later:
    # state_store["Indoor Fan Status"] = 0
    # state_store["Heater Status"] = 0


init_state_store()

# BACnet application handle (set in main)
bac_app_global = None

# ---------------------------------------------------------------------------
# BACnet device & objects
# ---------------------------------------------------------------------------

def make_local_device(device_id=12345, address="0.0.0.0:47808"):
    """
    Create the BACnet local device and application for classic bacpypes.
    """
    this_device = LocalDeviceObject(
        objectName="VirtualACDevice",
        objectIdentifier=("device", device_id),
        maxApduLengthAccepted=1024,
        segmentationSupported="segmentedBoth",
        vendorIdentifier=15,
    )

    app = BIPSimpleApplication(this_device, address)
    return app


def create_and_add_objects(app):
    """
    Create BACnet objects from POINTS and add them to the application.
    """
    for name, (otype, iid) in POINTS.items():
        if otype == "analogValue":
            obj = AnalogValueObject(
                objectIdentifier=(otype, iid),
                objectName=name,
            )
            obj.presentValue = float(state_store[name])
        elif otype == "binaryValue":
            obj = BinaryValueObject(
                objectIdentifier=(otype, iid),
                objectName=name,
            )
            obj.presentValue = int(state_store[name])
        elif otype == "multiStateValue":
            obj = MultiStateValueObject(
                objectIdentifier=(otype, iid),
                objectName=name,
            )
            obj.presentValue = int(state_store[name])
        else:
            continue

        app.add_object(obj)
        logger.info("Added BACnet object %s (%s,%d)", name, otype, iid)

# ---------------------------------------------------------------------------
# WebSocket handling
# ---------------------------------------------------------------------------

clients = set()  # set of WebSocketResponse objects

async def broadcast(message: str):
    """
    Send message to all connected WS clients.
    """
    to_remove = []
    for ws in clients:
        try:
            await ws.send_str(message)
        except Exception:
            to_remove.append(ws)
    for ws in to_remove:
        clients.discard(ws)


async def ws_handler(request):
    """
    WebSocket endpoint for reading/writing virtual AC points.
    """
    ws = web.WebSocketResponse()
    await ws.prepare(request)
    clients.add(ws)
    logger.info("WS client connected")

    try:
        async for msg in ws:
            if msg.type == WSMsgType.TEXT:
                try:
                    j = json.loads(msg.data)
                except Exception:
                    await ws.send_str(json.dumps({"error": "invalid_json"}))
                    continue

                cmd = j.get("cmd")
                if cmd == "list":
                    await ws.send_str(json.dumps({"points": list(POINTS.keys())}))

                elif cmd == "get":
                    p = j.get("point")
                    if p in state_store:
                        await ws.send_str(
                            json.dumps({"point": p, "value": state_store[p]})
                        )
                    else:
                        await ws.send_str(json.dumps({"error": "unknown_point"}))

                elif cmd == "set":
                    p = j.get("point")
                    v = j.get("value")
                    if p not in state_store:
                        await ws.send_str(json.dumps({"error": "unknown_point"}))
                        continue

                    # update internal store
                    state_store[p] = v

                    # update BACnet object
                    try:
                        bacapp = request.app["bacapp"]
                        bacnet_obj = bacapp.get_object_name(p)

                        if hasattr(bacnet_obj, "presentValue"):
                            bacnet_obj.presentValue = v

                        logger.info("Updated BACnet object '%s' -> %s", p, v)

                    except Exception as e:
                        logger.exception(
                            "Failed to update BACnet point '%s': %s", p, e
                        )
                        await ws.send_str(json.dumps({"error": "write_failed"}))
                        continue

                    # ack
                    await ws.send_str(
                        json.dumps({"ok": True, "point": p, "value": v})
                    )
                    # notify others
                    await broadcast(
                        json.dumps({"update": {"point": p, "value": v}})
                    )

                else:
                    await ws.send_str(json.dumps({"error": "unknown_cmd"}))

            elif msg.type == WSMsgType.ERROR:
                logger.error("WS error: %s", ws.exception())
    finally:
        clients.discard(ws)
        logger.info("WS client disconnected")

    return ws

# ---------------------------------------------------------------------------
# AC behavior simulation
# ---------------------------------------------------------------------------

async def ac_simulation_loop():
    """
    Periodic loop that simulates AC behavior:

    - Temperature drift towards ambient when OFF
    - Cooling/heating based on setpoint and mode
    - Compressor status and power usage
    - Updates BACnet objects and notifies WS clients on changes
    """
    global bac_app_global

    tick = SIM_CONFIG["tick_seconds"]
    last_time = asyncio.get_event_loop().time()

    while True:
        await asyncio.sleep(tick)
        now = asyncio.get_event_loop().time()
        dt = now - last_time
        last_time = now

        # read current state
        room_temp = float(state_store["Room Temp"])
        setpoint = float(state_store["Temp Adjust"])
        start_stop = int(state_store["Start Stop Status"])
        mode = int(state_store["Air Con Mode Status"])  # 1=OFF,2=COOL,3=HEAT,4=FAN
        elec_kwh = float(state_store["Elec Total Power"])
        compressor = int(state_store["Compressor Status"])

        ambient = SIM_CONFIG["ambient_temp"]
        cooling_rate = SIM_CONFIG["cooling_rate"]
        heating_rate = SIM_CONFIG["heating_rate"]
        drift_rate = SIM_CONFIG["drift_rate"]
        deadband = SIM_CONFIG["deadband"]
        comp_kw = SIM_CONFIG["compressor_power_kw"]
        fan_kw = SIM_CONFIG["fan_power_kw"]

        fan_on = 0
        heater_on = 0
        comp_on = 0
        power_kw = 0.0

        if not start_stop or mode == 1:
            # AC is off completely -> drift toward ambient
            if room_temp < ambient:
                room_temp = min(ambient, room_temp + drift_rate * dt)
            else:
                room_temp = max(ambient, room_temp - drift_rate * dt)
        else:
            # AC is configured ON
            if mode == 2:  # COOL
                fan_on = 1
                if room_temp > setpoint + deadband:
                    comp_on = 1
                elif room_temp < setpoint - deadband:
                    comp_on = 0
                else:
                    # keep previous compressor status for hysteresis
                    comp_on = compressor

                if comp_on:
                    room_temp = max(
                        -10.0, room_temp - cooling_rate * dt
                    )
                else:
                    # small drift toward ambient even with fan
                    if room_temp < ambient:
                        room_temp = min(ambient, room_temp + drift_rate * dt)
                    else:
                        room_temp = max(ambient, room_temp - drift_rate * dt)

            elif mode == 3:  # HEAT
                fan_on = 1
                if room_temp < setpoint - deadband:
                    heater_on = 1
                elif room_temp > setpoint + deadband:
                    heater_on = 0
                else:
                    heater_on = compressor  # reuse previous as hysteresis

                if heater_on:
                    room_temp = min(
                        40.0, room_temp + heating_rate * dt
                    )
                else:
                    # drift towards ambient
                    if room_temp < ambient:
                        room_temp = min(ambient, room_temp + drift_rate * dt)
                    else:
                        room_temp = max(ambient, room_temp - drift_rate * dt)

                comp_on = heater_on  # treat heater as "compressor" for status

            elif mode == 4:  # FAN only
                fan_on = 1
                comp_on = 0
                # just drift towards ambient slowly
                if room_temp < ambient:
                    room_temp = min(ambient, room_temp + drift_rate * dt)
                else:
                    room_temp = max(ambient, room_temp - drift_rate * dt)

        # power usage
        if start_stop and mode != 1:
            if comp_on:
                power_kw = comp_kw + fan_kw
            elif fan_on:
                power_kw = fan_kw

        # integrate kWh
        elec_kwh += power_kw * (dt / 3600.0)

        # write back to state_store
        state_store["Room Temp"] = room_temp
        state_store["Elec Total Power"] = elec_kwh
        state_store["Compressor Status"] = int(comp_on)
        # optional: we could store fan/heater in additional points

        # update BACnet objects
        try:
            if bac_app_global is not None:
                for pname in ["Room Temp", "Elec Total Power", "Compressor Status"]:
                    try:
                        obj = bac_app_global.get_object_name(pname)
                        if hasattr(obj, "presentValue"):
                            obj.presentValue = state_store[pname]
                    except Exception as e:
                        logger.debug("Failed to update BACnet obj '%s': %s", pname, e)
        except Exception as e:
            logger.debug("BAC update error: %s", e)

        # push updates to WS clients
        await broadcast(
            json.dumps(
                {
                    "update": {
                        "Room Temp": room_temp,
                        "Elec Total Power": elec_kwh,
                        "Compressor Status": int(comp_on),
                    }
                }
            )
        )

# ---------------------------------------------------------------------------
# Main entry
# ---------------------------------------------------------------------------

def main():
    global bac_app_global

    # BACnet address: IP:port or IP/prefix:port
    bac_address = "0.0.0.0:47808"

    app_bac = make_local_device(device_id=12345, address=bac_address)
    create_and_add_objects(app_bac)
    bac_app_global = app_bac

    # aiohttp app for WebSocket
    aio_app = web.Application()
    aio_app["bacapp"] = app_bac
    aio_app.add_routes([web.get("/ws", ws_handler)])
    runner = web.AppRunner(aio_app)

    loop = asyncio.get_event_loop()

    async def start_all():
        await runner.setup()
        site = web.TCPSite(runner, "0.0.0.0", 9308)
        await site.start()
        logger.info("WebSocket server started at ws://0.0.0.0:9308/ws")

        # start BACpypes stack in background thread
        def bac_thread():
            logger.info("Starting BACpypes core loop...")
            bacnet_run()   # BACpypes 0.x starts immediately when run() is called


        t = Thread(target=bac_thread, daemon=True)
        t.start()

        logger.info("BACnet device started on %s", bac_address)

        # start AC simulation loop
        loop.create_task(ac_simulation_loop())

        # keep event loop alive
        try:
            while True:
                await asyncio.sleep(3600)
        except asyncio.CancelledError:
            logger.info("Shutting down")

    try:
        loop.run_until_complete(start_all())
    except KeyboardInterrupt:
        logger.info("Shutting down")
    finally:
        loop.run_until_complete(runner.cleanup())


if __name__ == "__main__":
    main()
