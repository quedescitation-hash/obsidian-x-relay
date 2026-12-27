import asyncio
import json
import time
from typing import Optional
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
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

def decode_ws_msg(raw_msg) -> str:
    """Convertit en toute sécurité les trames bytes ou str reçues de Pocket Option."""
    if isinstance(raw_msg, bytes):
        return raw_msg.decode("utf-8", errors="ignore")
    return str(raw_msg)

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
            additional_headers={"Origin": "https://pocketoption.com"}
        ) as ws:
            # Handshake Socket.IO
            await ws.recv()
            await ws.send("40")
            await ws.recv()

            # Authentification avec le jeton
            auth_msg = format_ssid_message(state.token)
            await ws.send(auth_msg)

            responses = []
            for _ in range(8):
                try:
                    raw = await asyncio.wait_for(ws.recv(), timeout=2.0)
                    msg = decode_ws_msg(raw)
                    responses.append(msg)

                    # Répondre au ping Socket.IO si nécessaire
                    if msg == "2":
                        await ws.send("3")

                    # Extraction des soldes (Pocket Option envoie souvent le solde en trame binaire JSON)
                    if '"balance"' in msg:
                        json_part = msg[msg.find("{"):] if "{" in msg else msg
                        try:
                            data = json.loads(json_part)
                            if isinstance(data, dict) and "balance" in data:
                                if data.get("isDemo") == 1:
                                    state.demo_balance = float(data["balance"])
                                else:
                                    state.real_balance = float(data["balance"])
                        except Exception:
                            pass
                except asyncio.TimeoutError:
                    break

            if message:
                await ws.send(message)
                if wait_response:
                    raw_reply = await asyncio.wait_for(ws.recv(), timeout=3.0)
                    responses.append(decode_ws_msg(raw_reply))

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
    }@app.post("/connect")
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
    }

@app.post("/signal")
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
    }# 1. Demande de signal
    if "signal" in path or "analyze" in path:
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

    # 2. Exécution d'un trade
    if "trade" in path or "order" in path or "buy" in path or "sell" in path:
        if not state.token:
            raise HTTPException(status_code=401, detail="Session non connectée")
        asset = body.get("asset", "EUR/USD OTC")
        direction = body.get("direction") or body.get("action") or "CALL"
        amount = float(body.get("amount", 500))
        duration = int(body.get("duration", 60))
        account_type = body.get("account_type") or body.get("mode") or "demo"

        po_asset = asset.replace("/", "").replace(" OTC", "_otc").replace(" ", "")
        action = "call" if direction.upper() in ["BUY", "CALL"] else "put"
        is_demo = 1 if str(account_type).lower() == "demo" else 0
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

    # 3. Connexion avec jeton (ci_session / SSID)
    token = body.get("ci_session") or body.get("token") or body.get("ssid") or body.get("session")
    if token and str(token).strip():
        state.token = str(token).strip()
        await send_po_command("", wait_response=False)
        return build_status_response()

    # 4. Vérification de statut ou lecture des soldes
    if state.token and ("balance" in path or "sync" in path or "status" in path):
        await send_po_command("", wait_response=False)

    return build_status_response()
state.connected = False
    state.last_error = last_err
    return {"ok": False, "error": last_err}

def build_status_response():
    return {
        "service": "OBSIDIAN X Relay",
        "status": "connected" if state.connected else "online",
        "connected": state.connected,
        "demo_balance": state.demo_balance,
        "real_balance": state.real_balance,
        "demoBalance": state.demo_balance,
        "realBalance": state.real_balance,
        "error": state.last_error
    }

@app.get("/")
def root():
    return build_status_response()

@app.api_route("/{full_path:path}", methods=["GET", "POST", "PUT", "OPTIONS"])
async def universal_handler(full_path: str, request: Request):
    if request.method == "OPTIONS":
        return JSONResponse(content={"ok": True})

    try:
        path = full_path.lower()
        body = {}
        if request.method in ["POST", "PUT"]:
            try:
                body = await request.json()
            except Exception:
                body = {}

        if "signal" in path or "analyze" in path:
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

        if "trade" in path or "order" in path or "buy" in path or "sell" in path:
            if not state.token:
                return JSONResponse(status_code=401, content={"detail": "Session non connectée"})
            asset = body.get("asset", "EUR/USD OTC")
            direction = body.get("direction") or body.get("action") or "CALL"
            amount = float(body.get("amount", 500))
            duration = int(body.get("duration", 60))
            account_type = body.get("account_type") or body.get("mode") or "demo"

            po_asset = asset.replace("/", "").replace(" OTC", "_otc").replace(" ", "")
            action = "call" if direction.upper() in ["BUY", "CALL"] else "put"
            is_demo = 1 if str(account_type).lower() == "demo" else 0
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
            res = await send_po_command(cmd)
            if not res["ok"]:
                return JSONResponse(status_code=502, content={"detail": res["error"]})
            return {
                "status": "sent",
                "request_id": request_id,
                "asset": po_asset,
                "direction": action.upper(),
                "amount": amount,
                "account_type": account_type
            }

        token = body.get("ci_session") or body.get("token") or body.get("ssid") or body.get("session")
        if token and str(token).strip():
            state.token = str(token).strip()
            res = await send_po_command("", wait_response=False)
            if not res["ok"]:
                return JSONResponse(status_code=502, content={"detail": res["error"]})
            return build_status_response()

        if state.token and ("balance" in path or "sync" in path or "status" in path):
            await send_po_command("", wait_response=False)

        return build_status_response()except Exception as e:
        return JSONResponse(
            status_code=500,
            content={"detail": f"Erreur interne : {str(e)}", "trace": traceback.format_exc()}
        )
