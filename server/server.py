import os
import secrets
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

BASE_DIR = Path(__file__).resolve().parent.parent
WEBHOOK_TOKEN = os.getenv("ABUTRADE_WEBHOOK_TOKEN", "")
ALLOWED_ORIGINS = os.getenv("ABUTRADE_ALLOWED_ORIGINS", "*")
latest_state: dict[str, Any] = {}

app = FastAPI(title="ABUTRADE FX API", version="1.0.0")
origins = ["*"] if ALLOWED_ORIGINS == "*" else [x.strip() for x in ALLOWED_ORIGINS.split(",") if x.strip()]
app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials=False,
    allow_methods=["GET", "POST"],
    allow_headers=["Content-Type"],
)

@app.get("/api/health")
def health():
    return {"status": "ok", "project": "ABUTRADE FX"}

@app.get("/api/market-state")
def market_state():
    if not latest_state:
        return {"status": "waiting", "received_at": None}
    return latest_state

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

    allowed = {
        "symbol", "timeframe", "structure", "liquidity",
        "williams_r", "delta_estimate", "mtf"
    }
    cleaned = {key: payload[key] for key in allowed if key in payload}

    if "mtf" in cleaned and not isinstance(cleaned["mtf"], dict):
        raise HTTPException(status_code=400, detail="'mtf' must be a JSON object")

    cleaned["received_at"] = datetime.now(timezone.utc).isoformat()
    latest_state.clear()
    latest_state.update(cleaned)
    return {"status": "received", "received_at": cleaned["received_at"]}

@app.get("/")
def home():
    return FileResponse(BASE_DIR / "index.html")

app.mount("/", StaticFiles(directory=BASE_DIR, html=True), name="site")
