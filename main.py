import asyncio
import json
import time
from typing import Optional

from fastapi import FastAPI, HTTPException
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
    candles: dict = {}
    last_trade_result: dict = {}


state = RelayState()


class ConnectPayload(BaseModel):
    ci_session: str


class SignalPayload(BaseModel):
    asset: str
    duration: int
    strategy: str


class TradePayload(BaseModel):
    asset: str
    direction: str  # "CALL" ou "PUT" (ou "BUY"/"SELL")
    amount: float
    duration: int   # en secondes
    account_type: str  # "demo" ou "real"


def normalize_asset(asset: str) -> str:
    return asset.replace("/", "").replace(" OTC", "_otc").replace(" ", "")


def format_ssid_message(raw_token: str, is_demo: int = 1) -> str:
    """Formate le jeton ci_session ou la chaîne SSID complète pour Pocket Option."""
    raw = raw_token.strip()
    if raw.startswith('42["auth"'):
        return raw
    payload = {
        "session": raw,
        "isDemo": is_demo,
        "uid": 0,
        "platform": 2,
    }
    return f'42["auth",{json.dumps(payload)}]'


def parse_socketio_event(msg: str):
    """Extrait (event_name, payload) si le message est un événement Socket.IO '42[...]'."""
    if not msg.startswith("42"):
        return None, None
    try:
        parsed = json.loads(msg[2:])
        if isinstance(parsed, list) and len(parsed) >= 2:
            return parsed[0], parsed[1]
    except (ValueError, TypeError):
        pass
    return None, None


async def send_po_command(message: str = "", wait_response: bool = True, is_demo: int = 1):
    """Ouvre une transaction WebSocket avec Pocket Option."""
    if not state.token:
        raise HTTPException(status_code=401, detail="Aucun jeton ci_session/SSID configuré")

    connect_kwargs = {}
    headers = {"Origin": "https://pocketoption.com"}
    # Compatibilité websockets >= 13 (additional_headers) et versions antérieures (extra_headers)
    if "additional_headers" in websockets.connect.__code__.co_varnames:
        connect_kwargs["additional_headers"] = headers
    else:
        connect_kwargs["extra_headers"] = headers

    try:
        async with websockets.connect(PO_WS_URL, **connect_kwargs) as ws:
            # Handshake Socket.IO
            await asyncio.wait_for(ws.recv(), timeout=5.0)
            await ws.send("40")
            await asyncio.wait_for(ws.recv(), timeout=5.0)

            # Authentification
            auth_msg = format_ssid_message(state.token, is_demo=is_demo)
            await ws.send(auth_msg)

            # Lecture des réponses initiales (soldes, confirmation)
            responses = []
            for _ in range(4):
                try:
                    msg = await asyncio.wait_for(ws.recv(), timeout=2.0)
                    responses.append(msg)
                    event, data = parse_socketio_event(msg)
                    if event == "balance" and isinstance(data, dict):
                        bal = float(data.get("balance", 0.0))
                        if int(data.get("isDemo", 1)) == 1:
                            state.demo_balance = bal
                        else:
                            state.real_balance = bal
                except asyncio.TimeoutError:
                    break

            if message:
                await ws.send(message)
                if wait_response:
                    try:
                        reply = await asyncio.wait_for(ws.recv(), timeout=3.0)
                        responses.append(reply)
                    except asyncio.TimeoutError:
                        pass

            state.connected = True
            return responses
    except HTTPException:
        raise
    except Exception as e:
        state.connected = False
        raise HTTPException(status_code=502, detail="Erreur WebSocket Pocket Option") from e


@app.get("/")
def health_check():
    return {"service": "OBSIDIAN X Relay", "status": "online", "connected": state.connected}


@app.post("/connect")
async def connect(payload: ConnectPayload):
    state.token = payload.ci_session.strip()
    await send_po_command("", wait_response=False, is_demo=1)
    return {
        "connected": state.connected,
        "demo_balance": state.demo_balance,
        "real_balance": state.real_balance,
    }


@app.get("/balances")
async def get_balances():
    if not state.token:
        return {"connected": False, "demo_balance": 0, "real_balance": 0}
    await send_po_command("", wait_response=False, is_demo=1)
    return {
        "connected": state.connected,
        "demo_balance": state.demo_balance,
        "real_balance": state.real_balance,
    }


@app.post("/signal")
async def get_signal(payload: SignalPayload):
    if not state.token:
        raise HTTPException(status_code=401, detail="Session non connectée")

    po_asset = normalize_asset(payload.asset)
    sub_cmd = f'42["changeSymbol",{json.dumps({"asset": po_asset, "period": payload.duration * 60})}]'
    await send_po_command(sub_cmd)

    return {
        "asset": payload.asset,
        "po_asset": po_asset,
        "duration": payload.duration,
        "strategy": payload.strategy,
        "timestamp": time.strftime("%H:%M:%S"),
        "signal": None,
        "reason": "Flux connecté — en attente d'accumulation de 30 bougies fermées",
    }


@app.post("/trade")
async def place_trade(payload: TradePayload):
    if not state.token:
        raise HTTPException(status_code=401, detail="Session non connectée")

    direction_upper = payload.direction.upper()
    if direction_upper not in ("BUY", "CALL", "SELL", "PUT"):
        raise HTTPException(status_code=400, detail="Direction invalide (CALL/PUT ou BUY/SELL)")

    account_lower = payload.account_type.lower()
    if account_lower not in ("demo", "real"):
        raise HTTPException(status_code=400, detail="Type de compte invalide (demo ou real)")

    po_asset = normalize_asset(payload.asset)
    action = "call" if direction_upper in ("BUY", "CALL") else "put"
    is_demo = 1 if account_lower == "demo" else 0
    request_id = int(time.time() * 1000)

    order_payload = {
        "asset": po_asset,
        "amount": payload.amount,
        "action": action,
        "isDemo": is_demo,
        "requestId": request_id,
        "optionType": 100,
        "time": payload.duration,
    }
    cmd = f'42["openOrder",{json.dumps(order_payload)}]'
    await send_po_command(cmd, is_demo=is_demo)

    return {
        "status": "sent",
        "request_id": request_id,
        "asset": po_asset,
        "direction": action.upper(),
        "amount": payload.amount,
        "account_type": account_lower,
    }
