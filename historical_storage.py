
import logging
import math
import os
from datetime import datetime, timezone

import psycopg

logger = logging.getLogger(__name__)

ALLOWED_TIMEFRAMES = {
    "1m", "5m", "15m", "30m", "1h", "4h"
}

SOURCE = "user_uploaded_csv"
BATCH_SIZE = 500


def get_connection():
    database_url = os.getenv("DATABASE_URL")

    if not database_url:
        raise RuntimeError("DATABASE_URL is not configured")

    return psycopg.connect(database_url)


def validate_symbol_timeframe(symbol, timeframe):
    if symbol is None or timeframe is None:
        raise ValueError("Symbol and timeframe are required")

    symbol = str(symbol).strip().upper()
    timeframe = str(timeframe).strip().lower()

    if not symbol:
        raise ValueError("Symbol is required")

    if timeframe not in ALLOWED_TIMEFRAMES:
        raise ValueError(
            f"Unsupported timeframe: {timeframe}"
        )

    return symbol, timeframe


def validate_nonnegative_integer(value, field_name):
    if isinstance(value, bool):
        raise ValueError(f"Invalid {field_name}")

    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        raise ValueError(f"Invalid {field_name}")

    if (
        not math.isfinite(number)
        or number < 0
        or not number.is_integer()
    ):
        raise ValueError(f"Invalid {field_name}")

    return int(number)


def to_utc_datetime(value):
    if isinstance(value, bool) or value is None:
        raise ValueError("Invalid candle timestamp")

    try:
        timestamp = float(value)

        if not math.isfinite(timestamp) or timestamp <= 0:
            raise ValueError("Invalid candle timestamp")

        return datetime.fromtimestamp(
            timestamp,
            tz=timezone.utc
        )

    except (TypeError, ValueError, OverflowError, OSError):
        raise ValueError("Invalid candle timestamp")


def to_number(value, field_name):
    if value is None:
        return None

    if isinstance(value, bool):
        raise ValueError(f"Invalid {field_name}")

    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        raise ValueError(f"Invalid {field_name}")

    if not math.isfinite(number):
        raise ValueError(f"Invalid {field_name}")

    return number


def candle_to_database_row(
    symbol,
    timeframe,
    candle,
    import_id
):
    if not isinstance(candle, dict):
        raise ValueError("Invalid candle format")

    candle_time = to_utc_datetime(
        candle.get("time")
    )

    open_price = to_number(
        candle.get("open"), "open"
    )
    high_price = to_number(
        candle.get("high"), "high"
    )
    low_price = to_number(
        candle.get("low"), "low"
    )
    close_price = to_number(
        candle.get("close"), "close"
    )

    prices = (
        open_price,
        high_price,
        low_price,
        close_price
    )

    if any(value is None for value in prices):
        raise ValueError("OHLC values are required")

    if min(prices) <= 0:
        raise ValueError("OHLC values must be positive")

    if high_price < max(
        open_price,
        close_price,
        low_price
    ):
        raise ValueError("Invalid candle high")

    if low_price > min(
        open_price,
        close_price,
        high_price
    ):
        raise ValueError("Invalid candle low")

    volume = to_number(
        candle.get("volume"),
        "volume"
    )

    if volume is not None and volume < 0:
        raise ValueError("Volume cannot be negative")

    tick_volume = candle.get("tick_volume")

    if tick_volume is not None:
        tick_volume = validate_nonnegative_integer(
            tick_volume,
            "tick_volume"
        )

    return (
        symbol,
        timeframe,
        candle_time,
        open_price,
        high_price,
        low_price,
        close_price,
        volume,
        tick_volume,
        SOURCE,
        import_id
    )


def insert_candles(cur, rows):
    inserted = 0

    columns = """
        symbol,
        timeframe,
        candle_time,
        open,
        high,
        low,
        close,
        volume,
        tick_volume,
        source,
        import_id
    """

    placeholders = "(" + ",".join(["%s"] * 11) + ")"

    for start in range(0, len(rows), BATCH_SIZE):
        batch = rows[start:start + BATCH_SIZE]

        values_sql = ",".join(
            [placeholders] * len(batch)
        )

        params = []

        for row in batch:
            params.extend(row)

        query = f"""
            INSERT INTO historical_candles ({columns})
            VALUES {values_sql}
            ON CONFLICT (
                symbol,
                timeframe,
                candle_time,
                source
            ) DO NOTHING
            RETURNING id
        """

        cur.execute(query, params)

        inserted += len(cur.fetchall())

    return inserted


def save_historical_import(
    symbol,
    timeframe,
    candles,
    rows_invalid=0,
    duplicates=0,
    possible_gaps=0,
    file_name=None
):
    symbol, timeframe = validate_symbol_timeframe(
        symbol,
        timeframe
    )

    if not isinstance(candles, list):
        raise ValueError("Candles must be a list")

    rows_invalid = validate_nonnegative_integer(
        rows_invalid,
        "rows_invalid"
    )

    duplicates = validate_nonnegative_integer(
        duplicates,
        "duplicates"
    )

    possible_gaps = validate_nonnegative_integer(
        possible_gaps,
        "possible_gaps"
    )

    if file_name is not None:
        file_name = str(file_name).strip() or None

    prepared_rows = [
        candle_to_database_row(
            symbol,
            timeframe,
            candle,
            None
        )
        for candle in candles
    ]

    candle_times = [
        row[2] for row in prepared_rows
    ]

    first_candle_at = (
        min(candle_times)
        if candle_times else None
    )

    last_candle_at = (
        max(candle_times)
        if candle_times else None
    )

    rows_valid = len(prepared_rows)

    rows_total = (
        rows_valid
        + rows_invalid
        + duplicates
    )

    with get_connection() as conn:
        with conn.cursor() as cur:

            cur.execute(
                """
                INSERT INTO historical_imports (
                    symbol,
                    timeframe,
                    source,
                    file_name,
                    status,
                    rows_total,
                    rows_valid,
                    rows_invalid,
                    duplicates,
                    possible_gaps,
                    first_candle_at,
                    last_candle_at,
                    notes
                )
                VALUES (
                    %s, %s, %s, %s, 'received',
                    %s, %s, %s, %s, %s,
                    %s, %s, %s
                )
                RETURNING id
                """,
                (
                    symbol,
                    timeframe,
                    SOURCE,
                    file_name,
                    rows_total,
                    rows_valid,
                    rows_invalid,
                    duplicates,
                    possible_gaps,
                    first_candle_at,
                    last_candle_at,
                    "Historical CSV import started"
                )
            )

            import_id = cur.fetchone()[0]

            rows_with_import_id = [
                row[:-1] + (import_id,)
                for row in prepared_rows
            ]

            inserted = insert_candles(
                cur,
                rows_with_import_id
            )

            database_duplicates = (
                rows_valid - inserted
            )

            total_duplicates = (
                duplicates + database_duplicates
            )

            if rows_valid == 0:
                final_status = "failed"

            elif rows_invalid > 0 or total_duplicates > 0:
                final_status = "partial"

            else:
                final_status = "imported"

            notes = (
                f"CSV rows: {rows_total}. "
                f"Valid rows: {rows_valid}. "
                f"Invalid rows: {rows_invalid}. "
                f"Inserted rows: {inserted}. "
                f"Existing database duplicates: "
                f"{database_duplicates}. "
                f"Total duplicates: {total_duplicates}. "
                f"Possible gaps: {possible_gaps}."
            )

            cur.execute(
                """
                UPDATE historical_imports
                SET
                    status = %s,
                    duplicates = %s,
                    completed_at = NOW(),
                    notes = %s
                WHERE id = %s
                """,
                (
                    final_status,
                    total_duplicates,
                    notes,
                    import_id
                )
            )

    result = {
        "status": final_status,
        "import_id": import_id,
        "symbol": symbol,
        "timeframe": timeframe,
        "rows_total": rows_total,
        "rows_valid": rows_valid,
        "rows_invalid": rows_invalid,
        "inserted": inserted,
        "duplicates": total_duplicates,
        "possible_gaps": possible_gaps,
        "first_candle_at": (
            first_candle_at.isoformat()
            if first_candle_at else None
        ),
        "last_candle_at": (
            last_candle_at.isoformat()
            if last_candle_at else None
        )
    }

    logger.info(
        "Historical import completed: %s",
        result
    )

    return result
