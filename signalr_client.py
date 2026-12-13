
import asyncio
import logging
import os
from datetime import datetime, timezone
from typing import Any

from pysignalr.client import SignalRClient

logger = logging.getLogger("ABUTRADE_SIGNALR")

URL = "https://biquote.io/hubs/tick"
SYMBOL = "XAUUSD"

INTERVALS = ["1m", "5m", "15m", "30m", "1h", "4h"]

signalr_state: dict[str, Any] = {
    "status": "waiting",
    "connected": False,
    "last_tick_at": None,
    "last_candle_at": None,
    "error": None,
}

latest_tick: dict[str, Any] = {}
latest_candles: dict[str, dict[str, Any]] = {}

client = None


def normalize_message(message):
    if isinstance(message, list) and len(message) == 1:
        return message[0]
    return message


async def start_signalr():
    global client

    client = SignalRClient(
        URL,
        retry_count=10,
        retry_sleep=5,
        retry_multiplier=2,
    )

    async def on_open():
        signalr_state.update({
            "status": "connected",
            "connected": True,
            "error": None,
        })

        logger.info("BiQuote SignalR connected")

        await client.send("Subscribe", [[SYMBOL]])

        for interval in INTERVALS:
            await client.send(
                "SubscribeCandles",
                [[SYMBOL], interval]
            )

        logger.info("BiQuote subscriptions requested")

    async def on_close():
        signalr_state.update({
            "status": "disconnected",
            "connected": False,
        })
        logger.warning("BiQuote SignalR disconnected")

    async def on_error(error):
        signalr_state["error"] = str(error)
        logger.error("BiQuote SignalR error: %s", error)

    async def on_tick(message):
        data = normalize_message(message)

        if not isinstance(data, dict):
            return

        if data.get("symbol") != SYMBOL:
            return

        latest_tick.clear()
        latest_tick.update(data)

        signalr_state["last_tick_at"] = (
            datetime.now(timezone.utc).isoformat()
        )

  async def on_candle(message):
    logger.info(
        "RAW CANDLE EVENT: %r",
        message
    )

    data = normalize_message(message)

    if not isinstance(data, dict):
        logger.warning("Unexpected candle format")
        return

    logger.info(
        "CANDLE FIELDS: %s",
        list(data.keys())
    )

    if data.get("symbol") != SYMBOL:
        logger.warning("Unexpected candle symbol")
        return

    latest_candles[str(data.get("interval", "unknown"))] = data

    signalr_state["last_candle_at"] = (
        datetime.now(timezone.utc).isoformat()
    )
