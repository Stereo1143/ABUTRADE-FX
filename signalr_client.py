
import asyncio
import json
import logging
import os
from datetime import datetime, timezone

from pysignalr.client import SignalRClient

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("ABUTRADE_SIGNALR")

SIGNALR_URL = os.getenv(
    "BIQUOTE_SIGNALR_URL",
    "https://biquote.io/hubs/tick"
)

async def on_open():
    logger.info("SignalR connected")

async def on_close():
    logger.warning("SignalR disconnected")

async def on_error(error):
    logger.error("SignalR error: %s", error)

async def on_tick(message):
    logger.info("ReceiveTick: %s", json.dumps(message))

async def on_candle(message):
    logger.info("ReceiveCandle: %s", json.dumps(message))

async def run_client():
    client = SignalRClient(
        SIGNALR_URL,
        retry_count=10,
        retry_sleep=5,
    )

    client.on_open(on_open)
    client.on_close(on_close)
    client.on_error(on_error)
    client.on("ReceiveTick", on_tick)
    client.on("ReceiveCandle", on_candle)

    await client.run()

if __name__ == "__main__":
    asyncio.run(run_client())
