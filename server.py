
import os
import secrets
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

BASE_DIR = Path(__file__).resolve().parent
WEBHOOK_TOKEN = os.getenv("ABUTRADE_WEBHOOK_TOKEN", "")

latest_state: dict[str, Any] = {}
market_candles: dict[str, list[dict[str, float]]] = {}

app = FastAPI(title="ABUTRADE FX API", version="2.0.0")


def check_token(token: str):
    if not WEBHOOK_TOKEN:
        raise HTTPException(
            status_code=503,
            detail="Webhook token is not configured"
        )
    if not secrets.compare_digest(token, WEBHOOK_TOKEN):
        raise HTTPException(status_code=403, detail="Invalid token")


@app.get("/api/health")
def health():
    return {
        "status": "ok",
        "project": "ABUTRADE FX",
        "version": "2.0.0"
    }


@app.get("/api/market-state")
def market_state():
    if not latest_state:
        return {"status": "waiting", "received_at": None}
    return latest_state


@app.get("/api/candles")
def get_candles(symbol: str = "XAUUSD", timeframe: str = "15"):
    key = f"{symbol}:{timeframe}"
    candles = market_candles.get(key, [])

    return {
        "symbol": symbol,
        "timeframe": timeframe,
        "count": len(candles),
        "candles": candles
    }


@app.post("/webhook/{token}")
async def receive_webhook(token: str, request: Request):
    check_token(token)

    try:
        payload = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON")

    if not isinstance(payload, dict):
        raise HTTPException(status_code=400, detail="JSON object required")

    allowed = {
        "symbol", "timeframe", "structure", "liquidity",
        "williams_r", "delta_estimate", "mtf"
    }

    cleaned = {
        key: payload[key]
        for key in allowed
        if key in payload
    }

    cleaned["received_at"] = datetime.now(timezone.utc).isoformat()

    latest_state.clear()
    latest_state.update(cleaned)

    return {
        "status": "received",
        "received_at": cleaned["received_at"]
    }


@app.post("/api/candles/{token}")
async def receive_candles(token: str, request: Request):
    check_token(token)

    try:
        payload = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON")

    if not isinstance(payload, dict):
        raise HTTPException(status_code=400, detail="JSON object required")

    symbol = payload.get("symbol")
    timeframe = payload.get("timeframe")
    candles = payload.get("candles")

    if not isinstance(symbol, str) or not symbol.strip():
        raise HTTPException(status_code=400, detail="Invalid symbol")

    if not isinstance(timeframe, str) or not timeframe.strip():
        raise HTTPException(status_code=400, detail="Invalid timeframe")

    if not isinstance(candles, list) or not candles:
        raise HTTPException(status_code=400, detail="Candles list required")

    if len(candles) > 1000:
        raise HTTPException(status_code=400, detail="Maximum 1000 candles")

    cleaned_candles = []

    for candle in candles:
        if not isinstance(candle, dict):
            raise HTTPException(status_code=400, detail="Invalid candle")

        try:
            item = {
                "time": float(candle["time"]),
                "open": float(candle["open"]),
                "high": float(candle["high"]),
                "low": float(candle["low"]),
                "close": float(candle["close"]),
                "volume": float(candle.get("volume", 0))
            }
        except (KeyError, TypeError, ValueError):
            raise HTTPException(status_code=400, detail="Invalid OHLCV fields")

        values = [
            item["time"], item["open"], item["high"],
            item["low"], item["close"], item["volume"]
        ]

        if not all(map(lambda x: abs(x) != float("inf") and x == x, values)):
            raise HTTPException(status_code=400, detail="Non-finite candle value")

        if (
            item["high"] < max(item["open"], item["close"], item["low"])
            or item["low"] > min(item["open"], item["close"], item["high"])
            or item["volume"] < 0
        ):
            raise HTTPException(status_code=400, detail="Invalid OHLCV range")

        cleaned_candles.append(item)

    key = f"{symbol.strip()}:{timeframe.strip()}"
    market_candles[key] = cleaned_candles

    return {
        "status": "received",
        "symbol": symbol,
        "timeframe": timeframe,
        "candles_received": len(cleaned_candles)
    }


@app.get("/api/forecast")
def forecast(symbol: str = "XAUUSD", timeframe: str = "15"):
    key = f"{symbol}:{timeframe}"
    candles = market_candles.get(key, [])

    if len(candles) < 100:
        return {
            "status": "waiting",
            "reason": "At least 100 candles are required for initial analysis",
            "symbol": symbol,
            "timeframe": timeframe,
            "candles_available": len(candles),
            "horizon": 10,
            "models": {
                "structure": "waiting",
                "liquidity": "waiting",
                "momentum": "waiting",
                "volatility": "waiting",
                "machine_learning": "not_trained"
            },
            "scenarios": None
        }

    return {
        "status": "data_ready",
        "message": "Historical data received. Forecast models are not yet validated.",
        "symbol": symbol,
        "timeframe": timeframe,
        "candles_available": len(candles),
        "horizon": 10,
        "models": {
            "structure": "ready_for_analysis",
            "liquidity": "ready_for_analysis",
            "momentum": "ready_for_analysis",
            "volatility": "ready_for_analysis",
            "machine_learning": "requires_training_and_validation"
        },
        "scenarios": None
    }


@app.get("/")
def home():
    return FileResponse(BASE_DIR / "index.html")


app.mount("/", StaticFiles(directory=BASE_DIR, html=True), name="site")
