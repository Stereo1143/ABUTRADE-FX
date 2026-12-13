
import logging
from datetime import datetime, timezone
from typing import Any

from pysignalr.client import SignalRClient

logger = logging.getLogger("ABUTRADE_SIGNALR")

URL = "https://biquote.io/hubs/tick"
SYMBOL = "XAUUSD"
TEST_INTERVAL = "15m"

signalr_state: dict[str, Any] = {
    "status": "waiting",
    "connected": False,
    "subscribed": False,
    "last_tick_at": None,
    "last_candle_at": None,
    "tick_count": 0,
    "candle_count": 0,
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
        logger.info("Starting BiQuote SignalR")

        client = SignalRClient(
            URL,
            retry_count=10,
            retry_sleep=5,
            retry_multiplier=2,
        )

        async def on_open():
            logger.info("SignalR connected")

            signalr_state.update({
                "status": "connected",
                "connected": True,
                "subscribed": False,
                "error": None,
            })

            try:
                await client.send("Subscribe", [[SYMBOL]])
                logger.info("XAUUSD tick subscription sent")

                await client.send(
                    "SubscribeCandles",
                    [[SYMBOL], TEST_INTERVAL],
                )
                logger.info("XAUUSD M15 candle subscription sent")

                signalr_state["subscribed"] = True

            except Exception as error:
                signalr_state.update({
                    "status": "subscription_error",
                    "subscribed": False,
                    "error": str(error),
                })
                logger.exception("Subscription failed")

        async def on_close():
            signalr_state.update({
                "status": "disconnected",
                "connected": False,
                "subscribed": False,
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
                logger.warning("Unexpected tick: %r", message)
                return

            if data.get("symbol") != SYMBOL:
                return

            latest_tick.clear()
            latest_tick.update(data)

            signalr_state["last_tick_at"] = (
                datetime.now(timezone.utc).isoformat()
            )
            signalr_state["tick_count"] += 1

            logger.info(
                "XAUUSD TICK received: bid=%s ask=%s",
                data.get("bid"),
                data.get("ask"),
            )

        async def on_candle(message):
            data = normalize_message(message)

            if not isinstance(data, dict):
                logger.warning("Unexpected candle: %r", message)
                return

            if data.get("symbol") != SYMBOL:
                return

            if data.get("interval") != TEST_INTERVAL:
                return

            latest_candles[TEST_INTERVAL] = data

            signalr_state["last_candle_at"] = (
                datetime.now(timezone.utc).isoformat()
            )
            signalr_state["candle_count"] += 1

            logger.info(
                "XAUUSD M15 CANDLE received: close=%s",
                data.get("close"),
            )

        client.on_open(on_open)
        client.on_close(on_close)
        client.on_error(on_error)

        client.on("ReceiveTick", on_tick)
        client.on("ReceiveCandle", on_candle)

        signalr_state["status"] = "connecting"

        await client.run()

    except Exception as error:
        signalr_state.update({
            "status": "error",
            "connected": False,
            "subscribed": False,
            "error": str(error),
        })
        logger.exception("SignalR startup failed")
