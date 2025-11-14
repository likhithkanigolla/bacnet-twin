#!/usr/bin/env python3
"""
FastAPI backend for Virtual BACnet AC

- Talks to bacnet_ws_bridge.py via WebSocket (ws://localhost:9308/ws)
- Exposes REST API:
    GET  /api/points
    GET  /api/points/{name}
    POST /api/points/{name}
- Serves a simple HTML UI at /
"""

import json
import pathlib
from typing import Dict, Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from pydantic import BaseModel
import websockets
import asyncio

BASE_DIR = pathlib.Path(__file__).parent

WS_URL = "ws://localhost:9308/ws"

app = FastAPI(title="Virtual BACnet AC API")


class SetPointRequest(BaseModel):
    value: float | int


async def ws_request(payload: Dict[str, Any]) -> Dict[str, Any]:
    """
    Send one command to the simulator WS and return the first JSON response.
    """
    try:
        async with websockets.connect(WS_URL) as ws:
            await ws.send(json.dumps(payload))
            resp = await ws.recv()
            return json.loads(resp)
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"Simulator not reachable: {e}")


@app.get("/api/points")
async def list_points():
    """
    List all available point names.
    """
    resp = await ws_request({"cmd": "list"})
    if "points" not in resp:
        raise HTTPException(status_code=500, detail="Bad response from simulator")
    return resp


@app.get("/api/points/{name}")
async def get_point(name: str):
    """
    Get current value of a point.
    """
    resp = await ws_request({"cmd": "get", "point": name})
    if "error" in resp:
        raise HTTPException(status_code=404, detail=resp["error"])
    return resp


@app.post("/api/points/{name}")
async def set_point(name: str, body: SetPointRequest):
    """
    Set a point value (write).
    """
    resp = await ws_request({"cmd": "set", "point": name, "value": body.value})
    if "error" in resp:
        raise HTTPException(status_code=400, detail=resp["error"])
    return resp


# -------------------- Simple UI --------------------

@app.get("/", response_class=HTMLResponse)
async def index():
    """
    Serve a very simple HTML UI for the AC.
    """
    html = (BASE_DIR / "ui.html").read_text(encoding="utf-8")
    return HTMLResponse(content=html)
