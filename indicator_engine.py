
import math
from typing import Any


def ema(values: list[float], period: int) -> float | None:
    if len(values) < period:
        return None

    multiplier = 2 / (period + 1)
    result = sum(values[:period]) / period

    for value in values[period:]:
        result = value * multiplier + result * (1 - multiplier)

    return result


def calculate_rsi(closes: list[float], period: int = 14):
    if len(closes) <= period:
        return None

    changes = [
        closes[i] - closes[i - 1]
        for i in range(1, len(closes))
    ]

    gains = [max(change, 0) for change in changes]
    losses = [max(-change, 0) for change in changes]

    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period

    for i in range(period, len(gains)):
        avg_gain = (
            avg_gain * (period - 1) + gains[i]
        ) / period

        avg_loss = (
            avg_loss * (period - 1) + losses[i]
        ) / period

    if avg_loss == 0:
        return 100.0 if avg_gain > 0 else 50.0

    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))


def calculate_williams(
    candles: list[dict[str, Any]],
    period: int = 14,
):
    if len(candles) < period:
        return None

    window = candles[-period:]

    highest = max(c["high"] for c in window)
    lowest = min(c["low"] for c in window)
    close = candles[-1]["close"]

    if highest == lowest:
        return None

    return -100 * (highest - close) / (highest - lowest)


def calculate_atr(
    candles: list[dict[str, Any]],
    period: int = 14,
):
    if len(candles) <= period:
        return None

    true_ranges = []

    for i in range(1, len(candles)):
        current = candles[i]
        previous = candles[i - 1]

        tr = max(
            current["high"] - current["low"],
            abs(current["high"] - previous["close"]),
            abs(current["low"] - previous["close"]),
        )

        true_ranges.append(tr)

    atr = sum(true_ranges[:period]) / period

    for value in true_ranges[period:]:
        atr = (atr * (period - 1) + value) / period

    return atr


def calculate_adx(
    candles: list[dict[str, Any]],
    period: int = 14,
):
    if len(candles) < period * 2 + 1:
        return None

    plus_dm = []
    minus_dm = []
    true_ranges = []

    for i in range(1, len(candles)):
        current = candles[i]
        previous = candles[i - 1]

        up_move = current["high"] - previous["high"]
        down_move = previous["low"] - current["low"]

        plus_dm.append(
            up_move if up_move > down_move and up_move > 0 else 0
        )

        minus_dm.append(
            down_move if down_move > up_move and down_move > 0 else 0
        )

        true_ranges.append(max(
            current["high"] - current["low"],
            abs(current["high"] - previous["close"]),
            abs(current["low"] - previous["close"]),
        ))

    smoothed_tr = sum(true_ranges[:period])
    smoothed_plus = sum(plus_dm[:period])
    smoothed_minus = sum(minus_dm[:period])

    dx_values = []

    for i in range(period, len(true_ranges)):
        if i > period:
            smoothed_tr = (
                smoothed_tr
                - smoothed_tr / period
                + true_ranges[i]
            )
            smoothed_plus = (
                smoothed_plus
                - smoothed_plus / period
                + plus_dm[i]
            )
            smoothed_minus = (
                smoothed_minus
                - smoothed_minus / period
                + minus_dm[i]
            )

        if smoothed_tr == 0:
            continue

        plus_di = 100 * smoothed_plus / smoothed_tr
        minus_di = 100 * smoothed_minus / smoothed_tr

        denominator = plus_di + minus_di

        if denominator == 0:
            dx_values.append(0.0)
        else:
            dx_values.append(
                100 * abs(plus_di - minus_di) / denominator
            )

    if len(dx_values) < period:
        return None

    adx = sum(dx_values[:period]) / period

    for value in dx_values[period:]:
        adx = (adx * (period - 1) + value) / period

    return adx


def calculate_macd(closes: list[float]):
    if len(closes) < 35:
        return None

    fast = []
    slow = []

    for i in range(len(closes)):
        fast_value = ema(closes[:i + 1], 12)
        slow_value = ema(closes[:i + 1], 26)

        if fast_value is not None and slow_value is not None:
            fast.append(fast_value - slow_value)

    if not fast:
        return None

    signal = ema(fast, 9)

    if signal is None:
        return None

    return {
        "macd": fast[-1],
        "signal": signal,
        "histogram": fast[-1] - signal,
    }


def calculate_bollinger(
    closes: list[float],
    period: int = 20,
):
    if len(closes) < period:
        return None

    window = closes[-period:]
    middle = sum(window) / period

    variance = sum(
        (value - middle) ** 2 for value in window
    ) / period

    deviation = math.sqrt(variance)

    return {
        "upper": middle + 2 * deviation,
        "middle": middle,
        "lower": middle - 2 * deviation,
    }


def analyze_market(data: dict[str, Any]):
    candles = data.get("candles", [])

    result = {
        "status": "waiting",
        "symbol": data.get("symbol"),
        "interval": data.get("interval"),
        "source": data.get("source"),
        "candles_count": len(candles),
        "fresh": data.get("fresh", False),
        "analysis_allowed": False,
        "indicators": None,
        "note": "Educational indicator calculations only.",
    }

    if not data.get("fresh", False):
        result["status"] = "stale"
        result["note"] = "Market data is stale. Indicators are withheld."
        return result

    if len(candles) < 100:
        result["status"] = "insufficient_data"
        return result

    closes = [float(c["close"]) for c in candles]

    indicators = {
        "rsi_14": calculate_rsi(closes),
        "williams_r_14": calculate_williams(candles),
        "atr_14": calculate_atr(candles),
        "adx_14": calculate_adx(candles),
        "macd_12_26_9": calculate_macd(closes),
        "bollinger_20": calculate_bollinger(closes),
    }

    result.update({
        "status": "data_ready",
        "analysis_allowed": True,
        "indicators": indicators,
    })

    return result
