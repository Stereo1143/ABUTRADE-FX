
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

OPTIONAL_COLUMNS = [
    "volume",
    "tick_volume",
]

MAX_ROWS = 100000
MAX_FIELD_SIZE = 1024 * 1024


class HistoricalDataError(Exception):
    pass


def normalize_header(value: str) -> str:
    return (
        str(value or "")
        .replace("\ufeff", "")
        .strip()
        .lower()
        .replace(" ", "_")
        .replace("-", "_")
    )


def parse_timestamp(value: str) -> float:
    value = str(value).strip()

    if not value:
        raise ValueError("Timestamp is empty")

    try:
        if value.isdigit():
            timestamp = float(value)

            # Поддержка Unix timestamp в миллисекундах
            if timestamp > 100000000000:
                timestamp /= 1000

            if not math.isfinite(timestamp):
                raise ValueError("Invalid timestamp")

            return timestamp

        parsed = datetime.fromisoformat(
            value.replace("Z", "+00:00")
        )

        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)

        timestamp = parsed.timestamp()

        if not math.isfinite(timestamp):
            raise ValueError("Invalid timestamp")

        return timestamp

    except (ValueError, TypeError, OverflowError, OSError) as exc:
        raise ValueError("Invalid timestamp") from exc


def parse_number(value: Any, field_name: str) -> float:
    if value is None or str(value).strip() == "":
        raise ValueError(f"{field_name} is empty")

    try:
        number = float(str(value).strip().replace(",", "."))
    except (ValueError, TypeError) as exc:
        raise ValueError(f"Invalid {field_name}") from exc

    if not math.isfinite(number):
        raise ValueError(f"Invalid {field_name}")

    return number


def parse_volume(value: Any, field_name: str) -> float | None:
    if value is None or str(value).strip() == "":
        return None

    number = parse_number(value, field_name)

    if number < 0:
        raise ValueError(f"{field_name} cannot be negative")

    return number


def parse_tick_volume(value: Any) -> int | None:
    if value is None or str(value).strip() == "":
        return None

    number = parse_number(value, "tick_volume")

    if number < 0 or not number.is_integer():
        raise ValueError("Invalid tick_volume")

    return int(number)


def validate_ohlc(candle: dict[str, Any]) -> None:
    open_price = candle["open"]
    high_price = candle["high"]
    low_price = candle["low"]
    close_price = candle["close"]

    if low_price <= 0 or open_price <= 0:
        raise ValueError("OHLC prices must be positive")

    if close_price <= 0 or high_price <= 0:
        raise ValueError("OHLC prices must be positive")

    if high_price < max(open_price, close_price, low_price):
        raise ValueError("Invalid high price")

    if low_price > min(open_price, close_price, high_price):
        raise ValueError("Invalid low price")


def detect_possible_gaps(rows: list[dict[str, Any]]) -> int:
    if len(rows) < 3:
        return 0

    intervals = [
        rows[index]["time"] - rows[index - 1]["time"]
        for index in range(1, len(rows))
    ]

    positive_intervals = sorted(
        interval for interval in intervals
        if interval > 0
    )

    if not positive_intervals:
        return 0

    median_interval = positive_intervals[
        len(positive_intervals) // 2
    ]

    if median_interval <= 0:
        return 0

    return sum(
        1
        for interval in intervals
        if interval > median_interval * 1.5
    )


def validate_csv(content: str) -> dict[str, Any]:
    if not isinstance(content, str) or not content.strip():
        raise HistoricalDataError("CSV file is empty")

    if len(content) > 5_000_000:
        raise HistoricalDataError("CSV file is too large")

    csv.field_size_limit(MAX_FIELD_SIZE)

    try:
        sample = content[:8192]

        try:
            dialect = csv.Sniffer().sniff(
                sample,
                delimiters=",;\t|"
            )
        except csv.Error:
            dialect = csv.excel

        reader = csv.DictReader(
            io.StringIO(content),
            dialect=dialect,
        )

        if not reader.fieldnames:
            raise HistoricalDataError("CSV header missing")

        headers = [
            normalize_header(name)
            for name in reader.fieldnames
        ]

        if len(headers) != len(set(headers)):
            raise HistoricalDataError(
                "CSV contains duplicate column names"
            )

        missing = [
            name for name in REQUIRED_COLUMNS
            if name not in headers
        ]

        if missing:
            raise HistoricalDataError(
                f"Missing columns: {', '.join(missing)}"
            )

        reader.fieldnames = headers

        has_volume = "volume" in headers
        has_tick_volume = "tick_volume" in headers

        rows = []
        invalid_rows = 0
        duplicates = 0
        seen_times = set()
        rows_total = 0

        for row_number, raw in enumerate(reader, start=2):
            if row_number > MAX_ROWS + 1:
                raise HistoricalDataError(
                    "CSV row limit exceeded"
                )

            if raw is None:
                invalid_rows += 1
                rows_total += 1
                continue

            if not any(
                str(value or "").strip()
                for value in raw.values()
            ):
                continue

            rows_total += 1

            try:
                if None in raw:
                    raise ValueError("Unexpected extra CSV fields")

                timestamp = parse_timestamp(raw.get("time"))

                candle = {
                    "time": timestamp,
                    "open": parse_number(raw.get("open"), "open"),
                    "high": parse_number(raw.get("high"), "high"),
                    "low": parse_number(raw.get("low"), "low"),
                    "close": parse_number(raw.get("close"), "close"),
                    "volume": (
                        parse_volume(raw.get("volume"), "volume")
                        if has_volume else None
                    ),
                    "tick_volume": (
                        parse_tick_volume(raw.get("tick_volume"))
                        if has_tick_volume else None
                    ),
                }

                validate_ohlc(candle)

                if timestamp in seen_times:
                    duplicates += 1
                    continue

                seen_times.add(timestamp)
                rows.append(candle)

            except (ValueError, KeyError, TypeError, OverflowError):
                invalid_rows += 1

        rows.sort(key=lambda item: item["time"])

        possible_gaps = detect_possible_gaps(rows)

        return {
            "status": "validated" if rows else "empty",
            "rows_total": rows_total,
            "rows_valid": len(rows),
            "rows_invalid": invalid_rows,
            "duplicates": duplicates,
            "possible_gaps": possible_gaps,
            "first_timestamp": (
                rows[0]["time"] if rows else None
            ),
            "last_timestamp": (
                rows[-1]["time"] if rows else None
            ),
            "has_volume": has_volume,
            "has_tick_volume": has_tick_volume,
            "source": "user_uploaded_csv",
            "candles": rows,
            "note": (
                "Historical data validation only. "
                "Possible gaps are estimated from timestamp intervals "
                "and may include legitimate market closures."
            ),
        }

    except csv.Error as exc:
        raise HistoricalDataError(
            "CSV parsing failed"
        ) from exc
