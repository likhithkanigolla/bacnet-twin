import asyncio
import json
import websockets

async def test():
    uri = "ws://localhost:9308/ws"
    async with websockets.connect(uri) as websocket:
        print("Connected to WebSocket.")

        # List all BACnet points
        await websocket.send(json.dumps({"cmd": "list"}))
        response = await websocket.recv()
        print("LIST:", response)

        # Read Room Temp
        await websocket.send(json.dumps({"cmd": "get", "point": "Room Temp"}))
        response = await websocket.recv()
        print("GET Room Temp:", response)

        # Write (set a new temperature)
        await websocket.send(json.dumps({"cmd": "set", "point": "Room Temp", "value": 23.7}))
        response = await websocket.recv()
        print("SET Response:", response)

asyncio.run(test())
