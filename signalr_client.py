import asyncio
import json
import logging
from typing import Any

from pysignalr.client import SignalRClient

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

logger = logging.getLogger("ABUTRADE_SIGNALR")

URL = "https://biquote.io/hubs/tick"
SYMBOLS = ["XAUUSD"]

INTERVALS = [
    "1m", "5m", "15m",
    "30m", "1h", "4h"
]


def log_message(event: str, message: Any):
    logger.info(
        "%s: %s",
        event,
        json.dumps(message, ensure_ascii=False, default=str)
    )


async def main():
    client = SignalRClient(
        URL,
        retry_count=10,
        retry_sleep=5,
        retry_multiplier=2,
    )

    async def on_open():
        logger.info("Connected to BiQuote SignalR")

        await client.send("Subscribe", [SYMBOLS])

        for interval in INTERVALS:
            await client.send(
                "SubscribeCandles",
                [SYMBOLS, interval]
            )

        logger.info("Subscriptions requested")

    async def on_close():
        logger.warning("SignalR disconnected")

    async def on_error(error):
        logger.error("SignalR error: %s", error)

    async def on_tick(message):
        log_message("ReceiveTick", message)

    async def on_candle(message):
        log_message("ReceiveCandle", message)

    client.on_open(on_open)
    client.on_close(on_close)
    client.on_error(on_error)

    client.on("ReceiveTick", on_tick)
    client.on("ReceiveCandle", on_candle)

    logger.info("Starting ABUTRADE SignalR client")

    await client.run()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Client stopped")
