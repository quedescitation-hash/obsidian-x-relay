"""OBSIDIAN X - Etape 1 : lecture des soldes DEMO et REEL. Aucun ordre n'est envoye."""
import asyncio
import hmac
import json
import os
import time

import websockets
from fastapi import FastAPI, Header, HTTPException

app = FastAPI()

KEY = os.environ.get("BOT_API_KEY", "")
# Trames completes 42["auth",{...}], une par compte.
# Adresses issues de bibliotheques non officielles : a verifier.
ACCOUNTS = {
    "demo": (1, os.environ.get("PO_SSID_DEMO", "").strip(),
             "wss://demo-api-eu.po.market/socket.io/?EIO=4&transport=websocket"),
    "real": (0, os.environ.get("PO_SSID_REAL", "").strip(),
             "wss://api-eu.po.market/socket.io/?EIO=4&transport=websocket"),
}


def check(auth):
    if not KEY or not hmac.compare_digest((auth or "").encode(), f"Bearer {KEY}".encode()):
        raise HTTPException(401, "Non autorise")


def auth_matches(frame, demo):
    if not frame.startswith('42["auth",'):
        return False
    try:
        return json.loads(frame[2:])[1].get("isDemo") == demo
    except (ValueError, IndexError, AttributeError):
        return False


async def fetch_balance(demo, ssid, url):
    async with websockets.connect(
        url, additional_headers={"Origin": "https://pocketoption.com"}
    ) as ws:
        await ws.recv()
        await ws.send("40")
        await ws.recv()
        await ws.send(ssid)
        while True:
            msg = await ws.recv()
            if isinstance(msg, bytes):
                msg = msg.decode("utf-8", errors="ignore")
            if msg == "2":
                await ws.send("3")
                continue
            if msg.startswith("{") and '"balance"' in msg:
                data = json.loads(msg)
                if data.get("isDemo") == demo:
                    return float(data["balance"])


async def read_account(demo, ssid, url):
    result = {"connected": False, "balance": None, "error": None}
    if not auth_matches(ssid, demo):
        result["error"] = "Session absente ou mauvais type de compte"
        return result
    try:
        result["balance"] = await asyncio.wait_for(fetch_balance(demo, ssid, url), timeout=15)
        result["connected"] = True
    except Exception as exc:  # seul le type est renvoye, jamais le secret
        result["error"] = f"Connexion non confirmee ({type(exc).__name__})"
    return result


async def read_state():
    demo, real = await asyncio.gather(*(read_account(*ACCOUNTS[n]) for n in ("demo", "real")))
    return {"demo": demo, "real": real, "running": False, "trades": [],
            "checked_at": time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime())}


@app.get("/health")
def health():
    return {"ok": True}


@app.get("/status")
async def status(authorization: str = Header(None)):
    check(authorization)
    return await read_state()


@app.post("/start")
def start(authorization: str = Header(None)):
    check(authorization)
    raise HTTPException(503, "Trading automatique pas encore active")


@app.post("/stop")
def stop(authorization: str = Header(None)):
    check(authorization)
    return {"running": False}
