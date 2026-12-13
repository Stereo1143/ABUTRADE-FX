
from datetime import datetime, timezone
from typing import Any
import math
import httpx

BASE_URL = "https://biquote.io"
TIMEOUT = 15.0
MAX_CANDLE_AGE_SECONDS = 60 * 60


class DataSourceError(Exception):
    pass


def parse_time(value: str) -> datetime:
    try:
        result = datetime.fromisoformat(
            value.replace("Z", "+00:00")
        )
        if result.tzinfo is None:
            result = result.replace(tzinfo=timezone.utc)
        return result.astimezone(timezone.utc)
    except (TypeError, ValueError) as exc:
        raise DataSourceError("Invalid candle timestamp") from exc


async def fetch_ohlc(
    symbol: str = "XAUUSD",
    interval: str = "15m",
    limit: int = 200,
) -> dict[str, Any]:

    if not isinstance(symbol, str) or not symbol:
        raise DataSourceError("Invalid symbol")

    allowed_intervals = {
        "1m", "5m", "15m", "30m", "1h", "4h"
    }

    if interval not in allowed_intervals:
        raise DataSourceError("Unsupported interval")

    if not 1 <= limit <= 500:
        raise DataSourceError("Limit must be between 1 and 500")

    url = f"{BASE_URL}/api/{symbol}/ohlc"

    try:
        async with httpx.AsyncClient(timeout=TIMEOUT) as client:
            response = await client.get(
                url,
                params={"interval": interval, "limit": limit},
            )
            response.raise_for_status()
            payload = response.json()

    except (httpx.HTTPError, ValueError) as exc:
        raise DataSourceError("BiQuote request failed") from exc

    bars = payload.get("bars") if isinstance(payload, dict) else None

    if not isinstance(bars, list):
        raise DataSourceError("Unexpected BiQuote response")

    candles = []

    for bar in bars:
        if not isinstance(bar, dict):
            continue

        if bar.get("isOpen") is not False:
            continue

        try:
            candle_time = parse_time(bar["openTime"])
            o = float(bar["open"])
            h = float(bar["high"])
            l = float(bar["low"])
            c = float(bar["close"])
            volume = float(bar.get("volume", 0))
            tick_volume = float(bar.get("tickVolume", 0))
        except (KeyError, TypeError, ValueError):
            continue

        values = [o, h, l, c, volume, tick_volume]

        if not all(math.isfinite(v) for v in values):
            continue

        if (
            h < max(o, c, l)
            or l > min(o, c, h)
            or volume < 0
            or tick_volume < 0
        ):
            continue

        candles.append({
            "time": candle_time.timestamp(),
            "open": o,
            "high": h,
            "low": l,
            "close": c,
            "volume": volume,
            "tick_volume": tick_volume,
            "source": "BiQuote",
        })

    candles.sort(key=lambda item: item["time"])

    now = datetime.now(timezone.utc).timestamp()
    latest_time = candles[-1]["time"] if candles else None

    age_seconds = (
        now - latest_time if latest_time is not None else None
    )

    fresh = (
        age_seconds is not None
        and 0 <= age_seconds <= MAX_CANDLE_AGE_SECONDS
    )

    return {
        "symbol": symbol,
        "interval": interval,
        "source": "BiQuote",
        "count": len(candles),
        "candles": candles,
        "latest_closed_candle": latest_time,
        "age_seconds": age_seconds,
        "fresh": fresh,
        "analysis_allowed": fresh and len(candles) >= 100,
        "volume_type": "tick_volume_proxy",
        "status": (
            "ok" if fresh else
            "stale" if candles else
            "waiting"
        ),
    }
