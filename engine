
from datetime import datetime, timezone
from typing import Any

import httpx


BASE_URL = "https://biquote.io"
TIMEOUT = 15.0


class DataSourceError(Exception):
    """Raised when market data cannot be fetched or validated."""


def parse_time(value: str) -> datetime:
    try:
        result = datetime.fromisoformat(value.replace("Z", "+00:00"))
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
    if not symbol or not isinstance(symbol, str):
        raise DataSourceError("Invalid symbol")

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
        raise DataSourceError(f"BiQuote request failed: {exc}") from exc

    bars = payload.get("bars") if isinstance(payload, dict) else None

    if not isinstance(bars, list):
        raise DataSourceError("Unexpected BiQuote response format")

    candles = []

    for bar in bars:
        if not isinstance(bar, dict):
            continue

        # Незакрытые свечи не используем.
        if bar.get("isOpen") is not False:
            continue

        try:
            candle_time = parse_time(bar["openTime"])
            open_price = float(bar["open"])
            high_price = float(bar["high"])
            low_price = float(bar["low"])
            close_price = float(bar["close"])
            volume = float(bar.get("volume", 0))
            tick_volume = float(bar.get("tickVolume", 0))
        except (KeyError, TypeError, ValueError):
            continue

        values = [
            open_price, high_price, low_price,
            close_price, volume, tick_volume,
        ]

        if not all(__import__("math").isfinite(v) for v in values):
            continue

        if (
            high_price < max(open_price, close_price, low_price)
            or low_price > min(open_price, close_price, low_price)
            or volume < 0
            or tick_volume < 0
        ):
            continue

        candles.append({
            "time": candle_time.timestamp(),
            "open": open_price,
            "high": high_price,
            "low": low_price,
            "close": close_price,
            "volume": volume,
            "tick_volume": tick_volume,
            "source": "BiQuote",
        })

    candles.sort(key=lambda item: item["time"])

    latest_time = candles[-1]["time"] if candles else None

    return {
        "symbol": symbol,
        "interval": interval,
        "source": "BiQuote",
        "count": len(candles),
        "candles": candles,
        "latest_closed_candle": latest_time,
        "status": "ok" if candles else "waiting",
    }
