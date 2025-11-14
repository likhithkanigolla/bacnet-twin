#!/usr/bin/env python3
"""
Simple BACnet virtual device + WebSocket bridge using bacpypes3 + aiohttp.

Install: pip install bacpypes3 aiohttp
Run: python bacnet_ws_bridge.py
"""
import asyncio
import json
import logging
from aiohttp import web, WSMsgType

# bacpypes imports (names match bacpypes 3.x / bacpypes)
from bacpypes.app import BIPSimpleApplication
from bacpypes.local.device import LocalDeviceObject
from bacpypes.object import AnalogValueObject, BinaryValueObject, MultiStateValueObject
from bacpypes.core import run, stop

# basics
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("bacnet-ws-bridge")

# mapping config: point name -> (objectType, instanceId)
POINTS = {
    "Room Temp": ("analogValue", 1),
    "Temp Adjust": ("analogValue", 2),
    "Start Stop Status": ("binaryValue", 1),
    "Alarm": ("binaryValue", 2),
    "Air Con Mode Status": ("multiStateValue", 1),
    "Elec Total Power": ("analogValue", 3),
    "Compressor Status": ("binaryValue", 3),
}

# simple in-memory store to keep present values (start with defaults)
state_store = {}
for name in POINTS.keys():
    # default numeric 0 or False
    state_store[name] = 0 if "Temp" in name or "Power" in name else 0

# ---- BACnet device creation ----
def make_local_device(device_id=12345, address="0.0.0.0/47808"):
    this_device = LocalDeviceObject(
        objectName="VirtualACDevice",
        objectIdentifier=("device", device_id),
        maxApduLengthAccepted=1024,
        segmentationSupported="noSegmentation",
        vendorIdentifier=15,
    )
    this_app = BIPSimpleApplication(this_device, address)
    return this_app

def create_and_add_objects(app):
    # create BACnet objects from POINTS and add to app
    for name, (otype, iid) in POINTS.items():
        if otype == "analogValue":
            obj = AnalogValueObject(objectIdentifier=(otype, iid), objectName=name)
            # set presentValue property
            obj.presentValue = float(state_store[name])
        elif otype == "binaryValue":
            obj = BinaryValueObject(objectIdentifier=(otype, iid), objectName=name)
            obj.presentValue = int(state_store[name])
        elif otype == "multiStateValue":
            obj = MultiStateValueObject(objectIdentifier=(otype, iid), objectName=name)
            obj.presentValue = int(state_store[name])
        else:
            continue
        app.add_object(obj)
        logger.info("Added BACnet object %s (%s,%d)", name, otype, iid)

# ---- WebSocket server ----
clients = set()

async def ws_handler(request):
    ws = web.WebSocketResponse()
    await ws.prepare(request)
    clients.add(ws)
    logger.info("WS client connected")
    try:
        async for msg in ws:
            if msg.type == WSMsgType.TEXT:
                try:
                    j = json.loads(msg.data)
                except Exception as e:
                    await ws.send_str(json.dumps({"error": "invalid json"}))
                    continue

                cmd = j.get("cmd")
                if cmd == "list":
                    await ws.send_str(json.dumps({"points": list(POINTS.keys())}))
                elif cmd == "get":
                    p = j.get("point")
                    if p in state_store:
                        await ws.send_str(json.dumps({"point": p, "value": state_store[p]}))
                    else:
                        await ws.send_str(json.dumps({"error": "unknown point"}))
                        
                elif cmd == "set":
                    p = j.get("point")
                    v = j.get("value")

                    if p not in state_store:
                        await ws.send_str(json.dumps({"error": "unknown point"}))
                        continue

                    # update stored value
                    state_store[p] = v

                    try:
                        # use the correct object lookup for BACpypes Classic
                        bacnet_obj = request.app['bacapp'].get_object_name(p)

                        if hasattr(bacnet_obj, "presentValue"):
                            bacnet_obj.presentValue = v

                        logger.info(f"Updated BACnet object '{p}' → {v}")

                    except Exception as e:
                        logger.exception(f"Failed to update BACnet point '{p}': {e}")
                        await ws.send_str(json.dumps({"error": "write_failed"}))
                        continue

                    # response to sender
                    await ws.send_str(json.dumps({
                        "ok": True,
                        "point": p,
                        "value": v
                    }))

                    # notify all other subscribers
                    await broadcast(json.dumps({
                        "update": {"point": p, "value": v}
                    }))

                else:
                    await ws.send_str(json.dumps({"error": "unknown cmd"}))
            elif msg.type == WSMsgType.ERROR:
                logger.error("WS connection closed with exception %s", ws.exception())
    finally:
        clients.discard(ws)
        logger.info("WS client disconnected")
    return ws

async def broadcast(message):
    to_remove = []
    for c in clients:
        try:
            await c.send_str(message)
        except Exception:
            to_remove.append(c)
    for r in to_remove:
        clients.discard(r)

# ---- Run both servers ----
def main():
    # address format: "192.168.1.50/24:47808" or "0.0.0.0/47808"
    # adjust as needed
    bac_address = "0.0.0.0:47808"
    app_bac = make_local_device(device_id=12345, address=bac_address)
    create_and_add_objects(app_bac)

    # stash bac app in aiohttp app so ws handlers can access it
    aio = web.Application()
    aio['bacapp'] = app_bac
    aio.add_routes([web.get('/ws', ws_handler)])
    runner = web.AppRunner(aio)

    loop = asyncio.get_event_loop()

    async def start_all():
        await runner.setup()
        site = web.TCPSite(runner, '0.0.0.0', 9308)
        await site.start()
        logger.info("WebSocket server started at ws://0.0.0.0:9308/ws")
        # start bacpypes run in background
        # bacpypes uses its own mainloop; the simple approach is run it in a background thread
        from threading import Thread
        def bac_run():
            logger.info("Starting BACpypes core loop...")
            try:
                #app_bac.run()
                run()
            except Exception as e:
                logger.exception("BAC run error: %s", e)
        t = Thread(target=bac_run, daemon=True)
        t.start()
        logger.info("BACnet device started on %s", bac_address)
        # keep alive
        while True:
            await asyncio.sleep(3600)

    try:
        loop.run_until_complete(start_all())
    except KeyboardInterrupt:
        logger.info("Shutting down")
    finally:
        loop.run_until_complete(runner.cleanup())

if __name__ == "__main__":
    main()
