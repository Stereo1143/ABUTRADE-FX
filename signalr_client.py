
import logging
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

    try:
        logger.info("Starting BiQuote SignalR client")

        client = SignalRClient(
            URL,
            retry_count=10,
            retry_sleep=5,
            retry_multiplier=2,
        )

        async def on_open():
            logger.info("ABUTRADE DEBUG: on_open called")

            signalr_state.update({
                "status": "connected",
                "connected": True,
                "error": None,
            })

            logger.info("BiQuote SignalR connected")

            # Subscription method signatures need confirmation
            # from BiQuote documentation before sending requests.

        async def on_close():
            signalr_state.update({
                "status": "disconnected",
                "connected": False,
            })
            logger.warning("SignalR disconnected")

        async def on_error(error):
            signalr_state.update({
                "status": "error",
                "connected": False,
                "error": str(error),
            })
            logger.error("SignalR error: %s", error)

        async def on_tick(message):
            data = normalize_message(message)

            if not isinstance(data, dict):
                logger.warning("Unexpected tick format: %r", message)
                return

            if data.get("symbol") != SYMBOL:
                return

            latest_tick.clear()
            latest_tick.update(data)

            signalr_state["last_tick_at"] = (
                datetime.now(timezone.utc).isoformat()
            )

            logger.info("XAUUSD tick received")

        async def on_candle(message):
            logger.info("RAW CANDLE EVENT: %r", message)

            data = normalize_message(message)

            if not isinstance(data, dict):
                logger.warning("Unexpected candle format: %r", message)
                return

            if data.get("symbol") != SYMBOL:
                return

            interval = data.get("interval")

            if interval not in INTERVALS:
                logger.warning("Unknown candle interval: %s", interval)
                return

            latest_candles[interval] = data

            signalr_state["last_candle_at"] = (
                datetime.now(timezone.utc).isoformat()
            )

        async def on_subscription_state(message):
            logger.info("BIQUOTE SUBSCRIPTION STATE: %r", message)

        client.on_open(on_open)
        client.on_close(on_close)
        client.on_error(on_error)

        client.on("ReceiveTick", on_tick)
        client.on("ReceiveCandle", on_candle)
        client.on("ReceiveSubscriptionState", on_subscription_state)

        signalr_state["status"] = "connecting"

        logger.info("Starting SignalR connection")
        await client.run()

    except Exception as error:
        signalr_state.update({
            "status": "error",
            "connected": False,
            "error": str(error),
        })
        logger.exception("SignalR startup failed")
