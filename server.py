
import asyncio
import logging
import math
import os
import secrets

from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict

from database import check_database
from data_sources import fetch_ohlc, DataSourceError
from data_health import build_data_health
from goldprice_source import fetch_gold_price, GoldPriceError

from historical_data_lab import (
    validate_csv,
    HistoricalDataError,
)

from historical_storage import (
    save_historical_import,
    get_historical_candles,
    get_historical_statistics,
    get_historical_quality,
)

from indicator_engine import analyze_market

from signalr_client import (
    start_signalr,
    signalr_state,
    latest_tick,
    latest_candles,
)


# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent

logger = logging.getLogger(__name__)

API_VERSION = "3.6.0"

WEBHOOK_TOKEN = os.getenv("ABUTRADE_WEBHOOK_TOKEN", "")

MAX_CANDLES = 2000
MAX_CSV_CHARS = 5_000_000

ALLOWED_TIMEFRAMES = {
    "1m", "5m", "15m", "30m", "1h", "4h"
}

latest_state: dict[str, Any] = {}
market_candles: dict[str, list[dict[str, float]]] = {}


# --------------------------------------------------
# RESPONSE MODELS
# --------------------------------------------------

class HistoricalCandleResponse(BaseModel):
    model_config = ConfigDict(extra="ignore")

    id: int
    symbol: str
    timeframe: str
    time: float

    open: float
    high: float
    low: float
    close: float

    volume: float | None = None
    tick_volume: int | None = None

    source: str
    import_id: int | None = None


class HistoricalDataResponse(BaseModel):
    status: str
    symbol: str
    timeframe: str
    count: int

    candles: list[HistoricalCandleResponse]

    source: str
    note: str


# --------------------------------------------------
# APPLICATION LIFESPAN
# --------------------------------------------------

@asynccontextmanager
async def lifespan(app: FastAPI):
    signalr_task = asyncio.create_task(start_signalr())

    logger.info("ABUTRADE FX %s started", API_VERSION)

    try:
        yield

    finally:
        signalr_task.cancel()

        try:
            await signalr_task

        except asyncio.CancelledError:
            pass

        logger.info("ABUTRADE FX stopped")


app = FastAPI(
    title="ABUTRADE FX API",
    description=(
        "Historical market data storage, "
        "validation and educational diagnostics."
    ),
    version=API_VERSION,
    lifespan=lifespan,
)


# --------------------------------------------------
# HELPERS
# --------------------------------------------------

def check_token(token: str):

    if not WEBHOOK_TOKEN:
        raise HTTPException(
            status_code=503,
            detail="Webhook token is not configured",
        )

    if not secrets.compare_digest(token, WEBHOOK_TOKEN):
        raise HTTPException(
            status_code=403,
            detail="Invalid token",
        )


def validate_symbol(symbol: str):

    if (
        not isinstance(symbol, str)
        or not symbol.strip()
        or len(symbol.strip()) > 32
    ):
        raise HTTPException(
            status_code=400,
            detail="Invalid symbol",
        )

    return symbol.strip().upper()


def validate_timeframe(timeframe: str):

    if timeframe not in ALLOWED_TIMEFRAMES:
        raise HTTPException(
            status_code=400,
            detail="Unsupported timeframe",
        )

    return timeframe


def clean_candle(data: dict):

    if not isinstance(data, dict):
        raise HTTPException(
            status_code=400,
            detail="Candle object required",
        )

    try:
        item = {
            "time": float(data["time"]),
            "open": float(data["open"]),
            "high": float(data["high"]),
            "low": float(data["low"]),
            "close": float(data["close"]),
            "volume": float(data.get("volume", 0)),
        }

    except (KeyError, TypeError, ValueError):
        raise HTTPException(
            status_code=400,
            detail="Invalid OHLCV fields",
        )

    if not all(math.isfinite(value) for value in item.values()):
        raise HTTPException(
            status_code=400,
            detail="Non-finite candle value",
        )

    if (
        item["high"] < max(
            item["open"],
            item["close"],
            item["low"],
        )
        or item["low"] > min(
            item["open"],
            item["close"],
        )
        or item["volume"] < 0
        or item["time"] <= 0
    ):
        raise HTTPException(
            status_code=400,
            detail="Invalid OHLCV range",
        )

    return item


def store_candle(
    symbol: str,
    timeframe: str,
    candle: dict,
):

    key = f"{symbol}:{timeframe}"

    candles = market_candles.setdefault(key, [])

    existing_index = next(
        (
            index
            for index, item in enumerate(candles)
            if item["time"] == candle["time"]
        ),
        None,
    )

    if existing_index is not None:
        candles[existing_index] = candle

    else:
        candles.append(candle)

    candles.sort(key=lambda item: item["time"])

    market_candles[key] = candles[-MAX_CANDLES:]

    return len(market_candles[key])


def validate_csv_payload(payload: dict):

    if not isinstance(payload, dict):
        raise HTTPException(
            status_code=400,
            detail="JSON object required",
        )

    csv_content = payload.get("csv")

    if not isinstance(csv_content, str):
        raise HTTPException(
            status_code=400,
            detail="CSV text required",
        )

    if len(csv_content) > MAX_CSV_CHARS:
        raise HTTPException(
            status_code=413,
            detail="CSV file too large",
        )

    return csv_content


# --------------------------------------------------
# GENERAL HEALTH
# --------------------------------------------------

@app.get("/api/health")
def health():

    return {
        "status": "ok",
        "project": "ABUTRADE FX",
        "version": API_VERSION,
        "timestamp": datetime.now(
            timezone.utc
        ).isoformat(),
    }


# --------------------------------------------------
# DATABASE HEALTH
# --------------------------------------------------

@app.get("/api/database/health")
def database_health():

    try:
        return check_database()

    except Exception:
        logger.exception("Database health check failed")

        raise HTTPException(
            status_code=503,
            detail="Database health check failed",
        )


# --------------------------------------------------
# DATA SOURCE
# --------------------------------------------------

@app.get("/api/data-source")
async def data_source(
    symbol: str = "XAUUSD",
    interval: str = "15m",
    limit: int = Query(default=200, ge=1, le=MAX_CANDLES),
):

    try:
        return await fetch_ohlc(
            symbol=symbol,
            interval=interval,
            limit=limit,
        )

    except DataSourceError:
        raise HTTPException(
            status_code=502,
            detail="Market data source unavailable",
        )


# --------------------------------------------------
# SIGNALR STATUS
# --------------------------------------------------

@app.get("/api/signalr")
def signalr_status():

    return {
        "connection": signalr_state,
        "symbol": "XAUUSD",
        "latest_tick": latest_tick,
        "latest_candles": latest_candles,
        "timeframes": sorted(ALLOWED_TIMEFRAMES),
        "note": "Educational market data diagnostics only.",
    }


# --------------------------------------------------
# MARKET STATE
# --------------------------------------------------

@app.get("/api/market-state")
def market_state():

    if not latest_state:
        return {
            "status": "waiting",
            "received_at": None,
        }

    return latest_state


# --------------------------------------------------
# STORED CANDLES
# --------------------------------------------------

@app.get("/api/candles")
def get_candles(
    symbol: str = "XAUUSD",
    timeframe: str = "15",
):

    symbol = validate_symbol(symbol)

    candles = market_candles.get(
        f"{symbol}:{timeframe}",
        [],
    )

    return {
        "symbol": symbol,
        "timeframe": timeframe,
        "count": len(candles),
        "candles": candles,
    }


# --------------------------------------------------
# WEBHOOK
# --------------------------------------------------

@app.post("/webhook/{token}")
async def receive_webhook(
    token: str,
    request: Request,
):

    check_token(token)

    try:
        payload = await request.json()

    except Exception:
        raise HTTPException(
            status_code=400,
            detail="Invalid JSON",
        )

    if not isinstance(payload, dict):
        raise HTTPException(
            status_code=400,
            detail="JSON object required",
        )

    symbol = validate_symbol(payload.get("symbol"))

    timeframe = payload.get("timeframe")

    if (
        not isinstance(timeframe, str)
        or not timeframe.strip()
        or len(timeframe.strip()) > 16
    ):
        raise HTTPException(
            status_code=400,
            detail="Invalid timeframe",
        )

    timeframe = timeframe.strip()

    allowed = {
        "symbol",
        "timeframe",
        "trend_h1",
        "trend_m15",
        "structure",
        "liquidity",
    }

    cleaned = {
        key: payload[key]
        for key in allowed
        if key in payload
    }

    cleaned["received_at"] = datetime.now(
        timezone.utc
    ).isoformat()

    candle_count = None

    if all(
        key in payload
        for key in (
            "time",
            "open",
            "high",
            "low",
            "close",
        )
    ):

        candle = clean_candle(payload)

        candle_count = store_candle(
            symbol,
            timeframe,
            candle,
        )

    latest_state.clear()
    latest_state.update(cleaned)

    return {
        "status": "received",
        "symbol": symbol,
        "timeframe": timeframe,
        "candles_stored": candle_count,
        "received_at": cleaned["received_at"],
    }


# --------------------------------------------------
# INDICATORS
# --------------------------------------------------

@app.get("/api/indicators")
async def indicators(
    symbol: str = "XAUUSD",
    interval: str = "15m",
):

    try:
        data = await fetch_ohlc(
            symbol=symbol,
            interval=interval,
            limit=200,
        )

        return analyze_market(data)

    except DataSourceError:
        raise HTTPException(
            status_code=502,
            detail="Market data source unavailable",
        )


# --------------------------------------------------
# EDUCATIONAL DATA STATUS
# --------------------------------------------------

@app.get("/api/forecast")
async def forecast(
    symbol: str = "XAUUSD",
    timeframe: str = "15",
):

    interval_map = {
        "1": "1m",
        "5": "5m",
        "15": "15m",
        "30": "30m",
        "60": "1h",
        "240": "4h",
    }

    interval = interval_map.get(timeframe)

    if interval is None:
        raise HTTPException(
            status_code=400,
            detail="Unsupported timeframe",
        )

    try:
        data = await fetch_ohlc(
            symbol=symbol,
            interval=interval,
            limit=200,
        )

    except DataSourceError:
        raise HTTPException(
            status_code=502,
            detail="Market data source unavailable",
        )

    candles_count = data["count"]

    fresh = data["fresh"]

    enough_data = candles_count >= 100

    analysis_allowed = (
        fresh
        and enough_data
        and data["analysis_allowed"]
    )

    if not candles_count:
        status = "waiting"

    elif not fresh:
        status = "stale"

    elif not enough_data:
        status = "insufficient_data"

    else:
        status = "data_ready"

    return {
        "status": status,
        "symbol": symbol,
        "timeframe": timeframe,
        "source": data["source"],
        "candles_available": candles_count,
        "minimum_candles": 100,
        "latest_closed_candle": data["latest_closed_candle"],
        "age_seconds": data["age_seconds"],
        "fresh": fresh,
        "analysis_allowed": analysis_allowed,
        "volume_type": data["volume_type"],
        "models": {
            "market_structure": "awaiting_validation",
            "liquidity": "awaiting_validation",
            "momentum": "awaiting_validation",
            "volatility": "awaiting_validation",
            "machine_learning": "not_trained",
        },
        "scenarios": None,
        "note": (
            "Educational data status only. "
            "No validated forecast or trading signal."
        ),
    }


# --------------------------------------------------
# GOLDPRICE
# --------------------------------------------------

@app.get("/api/goldprice-test")
async def goldprice_test():

    try:
        return await fetch_gold_price()

    except GoldPriceError:
        raise HTTPException(
            status_code=502,
            detail="GoldPrice source unavailable",
        )


# --------------------------------------------------
# DATA HEALTH
# --------------------------------------------------

@app.get("/api/data-health")
async def data_health():

    biquote_result, goldprice_result = await asyncio.gather(
        fetch_ohlc(
            symbol="XAUUSD",
            interval="15m",
            limit=200,
        ),
        fetch_gold_price(),
        return_exceptions=True,
    )

    if isinstance(biquote_result, Exception):

        logger.warning(
            "BiQuote health request failed: %s",
            type(biquote_result).__name__,
        )

        biquote_result = {
            "status": "error",
            "count": 0,
            "analysis_allowed": False,
            "latest_closed_candle": None,
            "error": type(biquote_result).__name__,
        }

    if isinstance(goldprice_result, Exception):

        logger.warning(
            "GoldPrice health request failed: %s",
            type(goldprice_result).__name__,
        )

        goldprice_result = {
            "status": "error",
            "computed_at": None,
            "price": None,
            "error": type(goldprice_result).__name__,
        }

    result = build_data_health(
        biquote=biquote_result,
        goldprice=goldprice_result,
    )

    result["sources"]["BiQuote"]["request_status"] = (
        biquote_result.get("status", "unknown")
    )

    result["sources"]["GoldPrice.dev"]["request_status"] = (
        goldprice_result.get("status", "unknown")
    )

    return result


# --------------------------------------------------
# HISTORICAL DATA VALIDATION
# --------------------------------------------------

@app.post("/api/historical-data/validate")
async def historical_data_validate(payload: dict):

    csv_content = validate_csv_payload(payload)

    try:
        result = validate_csv(csv_content)

        result.pop("candles", None)

        return result

    except HistoricalDataError as exc:
        raise HTTPException(
            status_code=400,
            detail=str(exc),
        )


# --------------------------------------------------
# HISTORICAL DATA IMPORT
# --------------------------------------------------

@app.post("/api/historical-data/import")
async def historical_data_import(payload: dict):

    csv_content = validate_csv_payload(payload)

    symbol = payload.get("symbol", "XAUUSD")
    timeframe = payload.get("timeframe", "15m")
    file_name = payload.get("file_name")

    try:
        result = validate_csv(csv_content)

        saved = save_historical_import(
            symbol=symbol,
            timeframe=timeframe,
            candles=result["candles"],
            rows_invalid=result["rows_invalid"],
            duplicates=result["duplicates"],
            possible_gaps=result["possible_gaps"],
            file_name=file_name,
        )

        return saved

    except HistoricalDataError as exc:
        raise HTTPException(
            status_code=400,
            detail=str(exc),
        )

    except ValueError as exc:
        raise HTTPException(
            status_code=400,
            detail=str(exc),
        )

    except Exception:
        logger.exception("Historical data import failed")

        raise HTTPException(
            status_code=500,
            detail="Historical data import failed. Check Render logs.",
        )


# --------------------------------------------------
# HISTORICAL DATA READ FROM NEON
# --------------------------------------------------

@app.get(
    "/api/historical-data",
    response_model=HistoricalDataResponse,
    summary="Read historical data",
    description="Reads historical candles from Neon PostgreSQL.",
)
def historical_data_read(
    symbol: str = "XAUUSD",
    timeframe: str = "15m",
    limit: int = Query(default=500, ge=1, le=10000),
    start: datetime | None = None,
    end: datetime | None = None,
):

    symbol = validate_symbol(symbol)

    timeframe = validate_timeframe(timeframe)

    if start and end and start > end:
        raise HTTPException(
            status_code=400,
            detail="Start must be earlier than end",
        )

    try:
        candles = get_historical_candles(
            symbol=symbol,
            timeframe=timeframe,
            limit=limit,
            start=start,
            end=end,
        )

        return {
            "status": "ok",
            "symbol": symbol,
            "timeframe": timeframe,
            "count": len(candles),
            "candles": candles,
            "source": "Neon PostgreSQL",
            "note": "Historical educational data.",
        }

    except ValueError as exc:
        raise HTTPException(
            status_code=400,
            detail=str(exc),
        )

    except Exception:
        logger.exception("Historical data read failed")

        raise HTTPException(
            status_code=500,
            detail="Historical data read failed. Check Render logs.",
        )


# --------------------------------------------------
# HISTORICAL DATA STATISTICS
# --------------------------------------------------

@app.get(
    "/api/historical-data/statistics",
    summary="Historical data statistics",
)
def historical_data_statistics():

    try:
        return get_historical_statistics()

    except Exception:
        logger.exception(
            "Historical statistics endpoint failed"
        )

        raise HTTPException(
            status_code=500,
            detail="Historical statistics query failed",
        )


# --------------------------------------------------
# HISTORICAL DATA QUALITY
# --------------------------------------------------

@app.get(
    "/api/historical-data/quality",
    summary="Historical data quality diagnostics",
)
def historical_data_quality(
    symbol: str | None = None,
    timeframe: str | None = None,
):

    if symbol is not None:
        symbol = validate_symbol(symbol)

    if timeframe is not None:
        timeframe = validate_timeframe(timeframe)

    try:
        return get_historical_quality(
            symbol=symbol,
            timeframe=timeframe,
        )

    except ValueError as exc:
        raise HTTPException(
            status_code=400,
            detail=str(exc),
        )

    except Exception:
        logger.exception(
            "Historical quality endpoint failed"
        )

        raise HTTPException(
            status_code=500,
            detail="Historical quality diagnostics failed",
        )


# --------------------------------------------------
# STATIC WEBSITE
# MUST BE LAST
# --------------------------------------------------

app.mount(
    "/",
    StaticFiles(
        directory=BASE_DIR,
        html=True,
    ),
    name="site",
)
