import os
import secrets
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

BASE_DIR = Path(__file__).resolve().parent.parent
WEBHOOK_TOKEN = os.getenv("ABUTRADE_WEBHOOK_TOKEN", "")
latest_state: dict[str, Any] = {}

app = FastAPI(title="ABUTRADE FX API", version="1.0.0")

@app.get("/api/health")
def health():
    return {"status": "ok", "project": "ABUTRADE FX"}

@app.get("/api/market-state")
def market_state():
    return latest_state if latest_state else {"status": "waiting", "received_at": None}

@app.post("/webhook/{token}")
async def receive_webhook(token: str, request: Request):
    if not WEBHOOK_TOKEN:
        raise HTTPException(status_code=503, detail="Webhook token is not configured")
    if not secrets.compare_digest(token, WEBHOOK_TOKEN):
        raise HTTPException(status_code=403, detail="Invalid webhook token")

    try:
        payload = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Expected valid JSON")

    if not isinstance(payload, dict):
        raise HTTPException(status_code=400, detail="JSON body must be an object")

    # Store only known display fields. No order execution or broker connection exists here.
    allowed = {
        "symbol", "timeframe", "structure", "liquidity",
        "williams_r", "delta_estimate", "mtf"
    }
    cleaned = {key: payload[key] for key in allowed if key in payload}
    cleaned["received_at"] = datetime.now(timezone.utc).isoformat()
    latest_state.clear()
    latest_state.update(cleaned)
    return {"status": "received", "received_at": cleaned["received_at"]}

@app.get("/")
def home():
    return FileResponse(BASE_DIR / "index.html")

app.mount("/", StaticFiles(directory=BASE_DIR, html=True), name="site")
