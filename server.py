
import asyncio
import logging
import math
import os
import secrets

from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Request
from fastapi.staticfiles import StaticFiles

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

WEBHOOK_TOKEN = os.getenv(
    "ABUTRADE_WEBHOOK_TOKEN",
    "",
)

MAX_CANDLES = 2000
MAX_CSV_CHARS = 5_000_000

ALLOWED_TIMEFRAMES = {
    "1m",
    "5m",
    "15m",
    "30m",
    "1h",
    "4h",
}

latest_state: dict[str, Any] = {}
market_candles: dict[str, list[dict[str, float]]] = {}


# --------------------------------------------------
# APPLICATION LIFESPAN
# --------------------------------------------------

@asynccontextmanager
async def lifespan(app: FastAPI):

    signalr_task = asyncio.create_task(
        start_signalr()
    )

    logger.info("ABUTRADE FX started")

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
    version="3.5.0",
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

    if not secrets.compare_digest(
        token,
        WEBHOOK_TOKEN,
    ):
        raise HTTPException(
            status_code=403,
            detail="Invalid token",
        )


def clean_candle(data: dict):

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

    if not all(
        math.isfinite(value)
        for value in item.values()
    ):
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
            item["high"],
        )
        or item["volume"] < 0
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

    candles = market_candles.setdefault(
        key,
        [],
    )

    if (
        candles
        and candles[-1]["time"] == candle["time"]
    ):
        candles[-1] = candle

    else:
        candles.append(candle)

    market_candles[key] = (
        candles[-MAX_CANDLES:]
    )

    return len(market_candles[key])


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


# --------------------------------------------------
# GENERAL HEALTH
# --------------------------------------------------

@app.get("/api/health")
def health():

    return {
        "status": "ok",
        "project": "ABUTRADE FX",
        "version": "3.5.0",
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
        result = check_database()

        return result

    except Exception:

        logger.exception(
            "Database health check failed"
        )

        return {
            "status": "error",
            "message": "Database health check failed",
        }


# --------------------------------------------------
# DATA SOURCE
# --------------------------------------------------

@app.get("/api/data-source")
async def data_source(
    symbol: str = "XAUUSD",
    interval: str = "15m",
    limit: int = 200,
):

    if limit < 1 or limit > MAX_CANDLES:
        raise HTTPException(
            status_code=400,
            detail="Invalid candle limit",
        )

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
        "timeframes": [
            "1m",
            "5m",
            "15m",
            "30m",
            "1h",
            "4h",
        ],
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

    symbol = validate_symbol(
        payload.get("symbol")
    )

    timeframe = payload.get("timeframe")

    if (
        not isinstance(timeframe, str)
        or not timeframe.strip()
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

    cleaned["received_at"] = (
        datetime.now(
            timezone.utc
        ).isoformat()
    )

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

    biquote_result, goldprice_result = (
        await asyncio.gather(
            fetch_ohlc(
                symbol="XAUUSD",
                interval="15m",
                limit=200,
            ),
            fetch_gold_price(),
            return_exceptions=True,
        )
    )

    if isinstance(
        biquote_result,
        Exception,
    ):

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

    if isinstance(
        goldprice_result,
        Exception,
    ):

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
        biquote_result.get(
            "status",
            "unknown",
        )
    )

    result["sources"]["GoldPrice.dev"]["request_status"] = (
        goldprice_result.get(
            "status",
            "unknown",
        )
    )

    return result


# --------------------------------------------------
# HISTORICAL DATA VALIDATION
# --------------------------------------------------

@app.post("/api/historical-data/validate")
async def historical_data_validate(
    payload: dict,
):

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

    try:

        result = validate_csv(
            csv_content
        )

        result.pop(
            "candles",
            None,
        )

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
async def historical_data_import(
    payload: dict,
):

    csv_content = payload.get("csv")

    symbol = payload.get(
        "symbol",
        "XAUUSD",
    )

    timeframe = payload.get(
        "timeframe",
        "15m",
    )

    file_name = payload.get(
        "file_name"
    )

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

    try:

        result = validate_csv(
            csv_content
        )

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

        logger.exception(
            "Historical data import failed"
        )

        raise HTTPException(
            status_code=500,
            detail="Historical data import failed. Check Render logs.",
        )


# --------------------------------------------------
# HISTORICAL DATA READ FROM NEON
# --------------------------------------------------

@app.get("/api/historical-data")
def historical_data_read(
    symbol: str = "XAUUSD",
    timeframe: str = "15m",
    limit: int = 500,
    start: datetime | None = None,
    end: datetime | None = None,
):

    symbol = validate_symbol(symbol)
    timeframe = validate_timeframe(timeframe)

    if limit < 1 or limit > 10000:
        raise HTTPException(
            status_code=400,
            detail="Limit must be between 1 and 10000",
        )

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

        logger.exception(
            "Historical data read failed"
        )

        raise HTTPException(
            status_code=500,
            detail="Historical data read failed. Check Render logs.",
        )

@app.get("/api/historical-data/statistics")
def historical_data_statistics():
    try:
        statistics = get_historical_statistics()
        return statistics

    except Exception as error:
        raise HTTPException(
            status_code=500,
            detail=f"Historical statistics error: {str(error)}"
        )

# --------------------------------------------------
# HISTORICAL DATA QUALITY
# --------------------------------------------------

@app.get("/api/historical-data/quality")
def historical_data_quality(
    symbol: str = "XAUUSD",
    timeframe: str = "15m",
    limit: int = 10000,
):

    symbol = validate_symbol(symbol)
    timeframe = validate_timeframe(timeframe)

    if limit < 1 or limit > 10000:
        raise HTTPException(
            status_code=400,
            detail="Limit must be between 1 and 10000",
        )

    timeframe_seconds = {
        "1m": 60,
        "5m": 300,
        "15m": 900,
        "30m": 1800,
        "1h": 3600,
        "4h": 14400,
    }

    try:
        candles = get_historical_candles(
            symbol=symbol,
            timeframe=timeframe,
            limit=limit,
        )

        candles = sorted(
            candles,
            key=lambda item: item["time"],
        )

        count = len(candles)
        duplicates = 0
        invalid_ohlc = 0
        missing_volume = 0
        possible_gaps = 0

        interval = timeframe_seconds[timeframe]

        timestamps = [
            candle["time"]
            for candle in candles
        ]

        for candle in candles:

            open_price = float(candle["open"])
            high_price = float(candle["high"])
            low_price = float(candle["low"])
            close_price = float(candle["close"])

            if (
                not all(
                    math.isfinite(value)
                    for value in (
                        open_price,
                        high_price,
                        low_price,
                        close_price,
                    )
                )
                or high_price < max(
                    open_price,
                    close_price,
                    low_price,
                )
                or low_price > min(
                    open_price,
                    close_price,
                    high_price,
                )
            ):
                invalid_ohlc += 1

            if candle.get("volume") is None:
                missing_volume += 1

        for index in range(1, len(timestamps)):

            difference = (
                timestamps[index]
                - timestamps[index - 1]
            )

            if difference == 0:
                duplicates += 1

            elif difference > interval:
                missing_intervals = (
                    difference // interval
                ) - 1

                possible_gaps += max(
                    0,
                    missing_intervals,
                )

        valid_rows = (
            count
            - invalid_ohlc
        )

        quality_status = "good"

        if count == 0:
            quality_status = "empty"

        elif invalid_ohlc > 0 or duplicates > 0:
            quality_status = "warning"

        elif possible_gaps > 0 or missing_volume > 0:
            quality_status = "incomplete"

        return {
            "status": "ok",
            "quality_status": quality_status,
            "symbol": symbol,
            "timeframe": timeframe,
            "source": "Neon PostgreSQL",
            "statistics": {
                "candles_total": count,
                "candles_valid": valid_rows,
                "invalid_ohlc": invalid_ohlc,
                "duplicates": duplicates,
                "possible_gaps": possible_gaps,
                "missing_volume": missing_volume,
            },
            "period": {
                "first_candle": (
                    candles[0]["time"]
                    if candles else None
                ),
                "last_candle": (
                    candles[-1]["time"]
                    if candles else None
                ),
            },
            "note": (
                "Historical data quality diagnostics only."
            ),
        }

    except ValueError as exc:
        raise HTTPException(
            status_code=400,
            detail=str(exc),
        )

    except Exception:
        logger.exception(
            "Historical data quality check failed"
        )

        raise HTTPException(
            status_code=500,
            detail="Historical data quality check failed. Check Render logs.",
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
