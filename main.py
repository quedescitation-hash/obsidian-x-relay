import asyncio
import json
import time
from typing import Optional
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import websockets

app = FastAPI(title="OBSIDIAN X — Relay Server")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

PO_WS_URL = "wss://api-eu.po.market/socket.io/?EIO=4&transport=websocket"

class RelayState:
    token: Optional[str] = None
    connected: bool = False
    demo_balance: float = 0.0
    real_balance: float = 0.0

state = RelayState()

def format_ssid_message(raw_token: str, is_demo: int = 1) -> str:
    raw = raw_token.strip()
    if raw.startswith('42["auth"'):
        return raw
    payload = {
        "session": raw,
        "isDemo": is_demo,
        "uid": 0,
        "platform": 2
    }
    return f'42["auth",{json.dumps(payload)}]'

async def send_po_command(message: str, wait_response: bool = True):
    if not state.token:
        raise HTTPException(status_code=401, detail="Jeton manquant")
    try:
        async with websockets.connect(
            PO_WS_URL,
            extra_headers={"Origin": "https://pocketoption.com"}
        ) as ws:
            await ws.recv()
            await ws.send("40")
            await ws.recv()

            auth_msg = format_ssid_message(state.token)
            await ws.send(auth_msg)

            responses = []
            for _ in range(4):
                try:
                    msg = await asyncio.wait_for(ws.recv(), timeout=2.0)
                    responses.append(msg)
                    if '"balance"' in msg:
                        data = json.loads(msg[2:])[1]
                        if data.get("isDemo") == 1:
                            state.demo_balance = float(data.get("balance", 0))
                        else:
                            state.real_balance = float(data.get("balance", 0))
                except asyncio.TimeoutError:
                    break

            if message:
                await ws.send(message)
                if wait_response:
                    reply = await asyncio.wait_for(ws.recv(), timeout=3.0)
                    responses.append(reply)

            state.connected = True
            return responses
    except Exception as e:
        state.connected = False
        raise HTTPException(status_code=502, detail=f"Erreur Pocket Option : {str(e)}")

@app.get("/")
@app.get("/health")
@app.get("/status")
@app.get("/api/status")
def health_check():
    return {
        "service": "OBSIDIAN X Relay",
        "status": "online",
        "connected": state.connected,
        "demo_balance": state.demo_balance,
        "real_balance": state.real_balance
    }

@app.post("/connect")
@app.post("/api/connect")
async def connect(request: Request):
    body = await request.json()
    token = body.get("ci_session") or body.get("token") or body.get("ssid") or ""
    if not token.strip():
        raise HTTPException(status_code=400, detail="Jeton ci_session ou SSID vide")
    state.token = token.strip()
    await send_po_command("", wait_response=False)
    return {
        "status": "connected",
        "connected": state.connected,
        "demo_balance": state.demo_balance,
        "real_balance": state.real_balance
    }

@app.get("/balances")
@app.get("/api/balances")
async def get_balances():
    if not state.token:
        return {"connected": False, "demo_balance": 0, "real_balance": 0}
    await send_po_command("", wait_response=False)
    return {
        "connected": state.connected,
        "demo_balance": state.demo_balance,
        "real_balance": state.real_balance
    }@app.post("/signal")
@app.post("/api/signal")
async def get_signal(request: Request):
    body = await request.json()
    asset = body.get("asset", "EUR/USD OTC")
    duration = int(body.get("duration", 1))
    strategy = body.get("strategy", "NEXUS TREND")
    po_asset = asset.replace("/", "").replace(" OTC", "_otc").replace(" ", "")
    if state.token:
        sub_cmd = f'42["changeSymbol",{{"asset":"{po_asset}","period":{duration * 60}}}]'
        await send_po_command(sub_cmd)
    return {
        "asset": asset,
        "po_asset": po_asset,
        "duration": duration,
        "strategy": strategy,
        "timestamp": time.strftime("%H:%M:%S"),
        "signal": None,
        "reason": "Flux connecté — en attente de 30 bougies fermées"
    }

@app.post("/trade")
@app.post("/api/trade")
async def place_trade(request: Request):
    body = await request.json()
    if not state.token:
        raise HTTPException(status_code=401, detail="Session non connectée")
    asset = body.get("asset", "EUR/USD OTC")
    direction = body.get("direction", "CALL")
    amount = float(body.get("amount", 500))
    duration = int(body.get("duration", 60))
    account_type = body.get("account_type", "demo")

    po_asset = asset.replace("/", "").replace(" OTC", "_otc").replace(" ", "")
    action = "call" if direction.upper() in ["BUY", "CALL"] else "put"
    is_demo = 1 if account_type.lower() == "demo" else 0
    request_id = int(time.time() * 1000)

    order_payload = {
        "asset": po_asset,
        "amount": amount,
        "action": action,
        "isDemo": is_demo,
        "requestId": request_id,
        "optionType": 100,
        "time": duration
    }
    cmd = f'42["openOrder",{json.dumps(order_payload)}]'
    await send_po_command(cmd)
    return {
        "status": "sent",
        "request_id": request_id,
        "asset": po_asset,
        "direction": action.upper(),
        "amount": amount,
        "account_type": account_type
    }
