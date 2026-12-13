
import csv
import io
import math
from datetime import datetime, timezone
from typing import Any


REQUIRED_COLUMNS = [
    "time",
    "open",
    "high",
    "low",
    "close",
]

MAX_ROWS = 100000


class HistoricalDataError(Exception):
    pass


def parse_timestamp(value: str) -> float:
    value = value.strip()

    try:
        if value.isdigit():
            return float(value)

        parsed = datetime.fromisoformat(
            value.replace("Z", "+00:00")
        )

        if parsed.tzinfo is None:
            parsed = parsed.replace(
                tzinfo=timezone.utc
            )

        return parsed.timestamp()

    except (ValueError, TypeError, OverflowError) as exc:
        raise ValueError("Invalid timestamp") from exc


def validate_csv(content: str) -> dict[str, Any]:
    if not isinstance(content, str) or not content.strip():
        raise HistoricalDataError("CSV file is empty")

    try:
        reader = csv.DictReader(io.StringIO(content))

        if not reader.fieldnames:
            raise HistoricalDataError("CSV header missing")

        columns = {
            name.strip().lower()
            for name in reader.fieldnames
            if name
        }

        missing = [
            name for name in REQUIRED_COLUMNS
            if name not in columns
        ]

        if missing:
            raise HistoricalDataError(
                f"Missing columns: {', '.join(missing)}"
            )

        rows = []
        invalid_rows = 0
        duplicates = 0
        seen_times = set()

        for row_number, raw in enumerate(reader, start=2):
            if row_number > MAX_ROWS + 1:
                raise HistoricalDataError("CSV row limit exceeded")

            try:
                normalized = {
                    key.strip().lower(): value
                    for key, value in raw.items()
                    if key
                }

                timestamp = parse_timestamp(
                    normalized["time"]
                )

                candle = {
                    "time": timestamp,
                    "open": float(normalized["open"]),
                    "high": float(normalized["high"]),
                    "low": float(normalized["low"]),
                    "close": float(normalized["close"]),
                }

                if not all(
                    math.isfinite(value)
                    for value in candle.values()
                ):
                    raise ValueError("Non-finite value")

                if (
                    candle["high"] < max(
                        candle["open"],
                        candle["close"],
                        candle["low"],
                    )
                    or candle["low"] > min(
                        candle["open"],
                        candle["close"],
                        candle["high"],
                    )
                ):
                    raise ValueError("Invalid OHLC range")

                if timestamp in seen_times:
                    duplicates += 1
                    continue

                seen_times.add(timestamp)
                rows.append(candle)

            except (ValueError, KeyError, TypeError):
                invalid_rows += 1

        rows.sort(key=lambda item: item["time"])

        gaps = 0

        if len(rows) > 1:
            intervals = [
                rows[i]["time"] - rows[i - 1]["time"]
                for i in range(1, len(rows))
            ]

            typical_interval = sorted(intervals)[
                len(intervals) // 2
            ]

            if typical_interval > 0:
                gaps = sum(
                    1
                    for interval in intervals
                    if interval > typical_interval * 1.5
                )

        return {
            "status": "validated" if rows else "empty",
            "rows_valid": len(rows),
            "rows_invalid": invalid_rows,
            "duplicates": duplicates,
            "possible_gaps": gaps,
            "first_timestamp": rows[0]["time"] if rows else None,
            "last_timestamp": rows[-1]["time"] if rows else None,
            "source": "user_uploaded_csv",
            "candles": rows,
            "note": "Historical educational data validation only.",
        }

    except csv.Error as exc:
        raise HistoricalDataError("CSV parsing failed") from exc
