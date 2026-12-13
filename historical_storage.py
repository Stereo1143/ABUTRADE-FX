
import logging
import math
import os
from datetime import datetime, timezone

import psycopg

logger = logging.getLogger(__name__)

ALLOWED_TIMEFRAMES = {
    "1m", "5m", "15m", "30m", "1h", "4h"
}

TIMEFRAME_SECONDS = {
    "1m": 60,
    "5m": 300,
    "15m": 900,
    "30m": 1800,
    "1h": 3600,
    "4h": 14400,
}

SOURCE = "user_uploaded_csv"
BATCH_SIZE = 500


# --------------------------------------------------
# DATABASE CONNECTION
# --------------------------------------------------

def get_connection():
    database_url = os.getenv("DATABASE_URL")

    if not database_url:
        raise RuntimeError("DATABASE_URL is not configured")

    return psycopg.connect(database_url)


# --------------------------------------------------
# VALIDATION HELPERS
# --------------------------------------------------

def validate_symbol_timeframe(symbol, timeframe):
    if symbol is None or timeframe is None:
        raise ValueError("Symbol and timeframe are required")

    symbol = str(symbol).strip().upper()
    timeframe = str(timeframe).strip().lower()

    if not symbol:
        raise ValueError("Symbol is required")

    if len(symbol) > 32:
        raise ValueError("Symbol is too long")

    if timeframe not in ALLOWED_TIMEFRAMES:
        raise ValueError(f"Unsupported timeframe: {timeframe}")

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
            tz=timezone.utc,
        )

    except (TypeError, ValueError, OverflowError, OSError):
        raise ValueError("Invalid candle timestamp")


def normalize_datetime(value):
    if value is None:
        return None

    if not isinstance(value, datetime):
        raise ValueError("Invalid date filter")

    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)

    return value.astimezone(timezone.utc)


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


# --------------------------------------------------
# CANDLE PREPARATION
# --------------------------------------------------

def candle_to_database_row(
    symbol,
    timeframe,
    candle,
    import_id,
):
    if not isinstance(candle, dict):
        raise ValueError("Invalid candle format")

    candle_time = to_utc_datetime(candle.get("time"))

    open_price = to_number(candle.get("open"), "open")
    high_price = to_number(candle.get("high"), "high")
    low_price = to_number(candle.get("low"), "low")
    close_price = to_number(candle.get("close"), "close")

    prices = (
        open_price,
        high_price,
        low_price,
        close_price,
    )

    if any(value is None for value in prices):
        raise ValueError("OHLC values are required")

    if min(prices) <= 0:
        raise ValueError("OHLC values must be positive")

    if high_price < max(open_price, close_price, low_price):
        raise ValueError("Invalid candle high")

    if low_price > min(open_price, close_price, high_price):
        raise ValueError("Invalid candle low")

    volume = to_number(candle.get("volume"), "volume")

    if volume is not None and volume < 0:
        raise ValueError("Volume cannot be negative")

    tick_volume = candle.get("tick_volume")

    if tick_volume is not None:
        tick_volume = validate_nonnegative_integer(
            tick_volume,
            "tick_volume",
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
        import_id,
    )


# --------------------------------------------------
# INSERT CANDLES
# --------------------------------------------------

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


# --------------------------------------------------
# SAVE HISTORICAL IMPORT
# --------------------------------------------------

def save_historical_import(
    symbol,
    timeframe,
    candles,
    rows_invalid=0,
    duplicates=0,
    possible_gaps=0,
    file_name=None,
):
    symbol, timeframe = validate_symbol_timeframe(
        symbol,
        timeframe,
    )

    if not isinstance(candles, list):
        raise ValueError("Candles must be a list")

    rows_invalid = validate_nonnegative_integer(
        rows_invalid,
        "rows_invalid",
    )

    duplicates = validate_nonnegative_integer(
        duplicates,
        "duplicates",
    )

    possible_gaps = validate_nonnegative_integer(
        possible_gaps,
        "possible_gaps",
    )

    if file_name is not None:
        file_name = str(file_name).strip() or None

    prepared_rows = [
        candle_to_database_row(
            symbol,
            timeframe,
            candle,
            None,
        )
        for candle in candles
    ]

    candle_times = [row[2] for row in prepared_rows]

    first_candle_at = min(candle_times) if candle_times else None
    last_candle_at = max(candle_times) if candle_times else None

    rows_valid = len(prepared_rows)
    rows_total = rows_valid + rows_invalid + duplicates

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
                    "Historical CSV import started",
                ),
            )

            import_id = cur.fetchone()[0]

            rows_with_import_id = [
                row[:-1] + (import_id,)
                for row in prepared_rows
            ]

            inserted = insert_candles(
                cur,
                rows_with_import_id,
            )

            database_duplicates = rows_valid - inserted
            total_duplicates = duplicates + database_duplicates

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
                f"Existing database duplicates: {database_duplicates}. "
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
                    import_id,
                ),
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
        ),
    }

    logger.info("Historical import completed: %s", result)

    return result


# --------------------------------------------------
# READ HISTORICAL CANDLES
# --------------------------------------------------

def get_historical_candles(
    symbol,
    timeframe,
    limit=500,
    start=None,
    end=None,
):
    symbol, timeframe = validate_symbol_timeframe(
        symbol,
        timeframe,
    )

    if isinstance(limit, bool) or not isinstance(limit, int):
        raise ValueError("Invalid limit")

    if not 1 <= limit <= 10000:
        raise ValueError("Limit must be between 1 and 10000")

    start = normalize_datetime(start)
    end = normalize_datetime(end)

    if start and end and start > end:
        raise ValueError("Start must be earlier than end")

    query = """
        SELECT
            id,
            symbol,
            timeframe,
            EXTRACT(EPOCH FROM candle_time) AS time,
            open,
            high,
            low,
            close,
            volume,
            tick_volume,
            source,
            import_id
        FROM historical_candles
        WHERE symbol = %s
          AND timeframe = %s
          AND (%s IS NULL OR candle_time >= %s)
          AND (%s IS NULL OR candle_time <= %s)
        ORDER BY candle_time DESC
        LIMIT %s
    """

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                query,
                (
                    symbol,
                    timeframe,
                    start,
                    start,
                    end,
                    end,
                    limit,
                ),
            )

            rows = cur.fetchall()

    columns = [
        "id",
        "symbol",
        "timeframe",
        "time",
        "open",
        "high",
        "low",
        "close",
        "volume",
        "tick_volume",
        "source",
        "import_id",
    ]

    candles = [
        dict(zip(columns, row))
        for row in rows
    ]

    candles.reverse()

    return candles


# --------------------------------------------------
# HISTORICAL DATA STATISTICS
# --------------------------------------------------

def get_historical_statistics():
    with get_connection() as conn:
        with conn.cursor() as cur:

            cur.execute(
                """
                SELECT
                    COUNT(*),
                    COUNT(DISTINCT symbol),
                    COUNT(DISTINCT timeframe),
                    COUNT(DISTINCT source),
                    COUNT(*) FILTER (WHERE volume IS NOT NULL),
                    COUNT(*) FILTER (WHERE tick_volume IS NOT NULL),
                    MIN(candle_time),
                    MAX(candle_time)
                FROM historical_candles
                """
            )

            totals = cur.fetchone()

            cur.execute(
                """
                SELECT
                    symbol,
                    timeframe,
                    source,
                    COUNT(*) AS candles_count,
                    MIN(candle_time) AS first_candle_at,
                    MAX(candle_time) AS last_candle_at
                FROM historical_candles
                GROUP BY symbol, timeframe, source
                ORDER BY symbol, timeframe, source
                """
            )

            groups = cur.fetchall()

            cur.execute(
                """
                SELECT
                    COUNT(*),
                    COALESCE(SUM(rows_total), 0),
                    COALESCE(SUM(rows_valid), 0),
                    COALESCE(SUM(rows_invalid), 0),
                    COALESCE(SUM(duplicates), 0),
                    COALESCE(SUM(possible_gaps), 0),
                    COUNT(*) FILTER (WHERE status = 'imported'),
                    COUNT(*) FILTER (WHERE status = 'partial'),
                    COUNT(*) FILTER (WHERE status = 'failed')
                FROM historical_imports
                """
            )

            imports = cur.fetchone()

    group_columns = [
        "symbol",
        "timeframe",
        "source",
        "candles_count",
        "first_candle_at",
        "last_candle_at",
    ]

    grouped_data = [
        dict(zip(group_columns, row))
        for row in groups
    ]

    return {
        "status": "ok",
        "candles_total": totals[0],
        "symbols_total": totals[1],
        "timeframes_total": totals[2],
        "sources_total": totals[3],
        "candles_with_volume": totals[4],
        "candles_with_tick_volume": totals[5],
        "first_candle_at": (
            totals[6].isoformat() if totals[6] else None
        ),
        "last_candle_at": (
            totals[7].isoformat() if totals[7] else None
        ),
        "groups": grouped_data,
        "imports": {
            "imports_total": imports[0],
            "rows_total": imports[1],
            "rows_valid": imports[2],
            "rows_invalid": imports[3],
            "duplicates": imports[4],
            "possible_gaps": imports[5],
            "imported": imports[6],
            "partial": imports[7],
            "failed": imports[8],
        },
        "note": "Historical data statistics only.",
    }


# --------------------------------------------------
# HISTORICAL DATA QUALITY
# --------------------------------------------------

def get_historical_quality(
    symbol=None,
    timeframe=None,
):
    if symbol is not None:
        symbol = str(symbol).strip().upper()

        if not symbol or len(symbol) > 32:
            raise ValueError("Invalid symbol")

    if timeframe is not None:
        timeframe = str(timeframe).strip().lower()

        if timeframe not in ALLOWED_TIMEFRAMES:
            raise ValueError(
                f"Unsupported timeframe: {timeframe}"
            )

    conditions = []
    params = []

    if symbol is not None:
        conditions.append("symbol = %s")
        params.append(symbol)

    if timeframe is not None:
        conditions.append("timeframe = %s")
        params.append(timeframe)

    where_clause = (
        "WHERE " + " AND ".join(conditions)
        if conditions else ""
    )

    with get_connection() as conn:
        with conn.cursor() as cur:

            cur.execute(
                f"""
                SELECT
                    COUNT(*),
                    COUNT(*) FILTER (
                        WHERE volume IS NULL
                    ),
                    COUNT(*) FILTER (
                        WHERE tick_volume IS NULL
                    ),
                    MIN(candle_time),
                    MAX(candle_time)
                FROM historical_candles
                {where_clause}
                """,
                params,
            )

            totals = cur.fetchone()

            cur.execute(
                f"""
                SELECT COUNT(*), COALESCE(SUM(record_count - 1), 0)
                FROM (
                    SELECT COUNT(*) AS record_count
                    FROM historical_candles
                    {where_clause}
                    GROUP BY symbol, timeframe, candle_time
                    HAVING COUNT(*) > 1
                ) duplicate_groups
                """,
                params,
            )

            duplicates = cur.fetchone()

            cur.execute(
                f"""
                WITH ordered AS (
                    SELECT
                        symbol,
                        timeframe,
                        source,
                        candle_time,
                        LAG(candle_time) OVER (
                            PARTITION BY symbol, timeframe, source
                            ORDER BY candle_time
                        ) AS previous_time
                    FROM historical_candles
                    {where_clause}
                ),
                gaps AS (
                    SELECT
                        timeframe,
                        EXTRACT(
                            EPOCH FROM (candle_time - previous_time)
                        ) AS difference_seconds
                    FROM ordered
                    WHERE previous_time IS NOT NULL
                )
                SELECT
                    COUNT(*) FILTER (
                        WHERE difference_seconds >
                            CASE timeframe
                                WHEN '1m' THEN 90
                                WHEN '5m' THEN 450
                                WHEN '15m' THEN 1350
                                WHEN '30m' THEN 2700
                                WHEN '1h' THEN 5400
                                WHEN '4h' THEN 21600
                                ELSE 999999999
                            END
                    ),
                    COALESCE(
                        SUM(
                            GREATEST(
                                FLOOR(
                                    difference_seconds /
                                    CASE timeframe
                                        WHEN '1m' THEN 60
                                        WHEN '5m' THEN 300
                                        WHEN '15m' THEN 900
                                        WHEN '30m' THEN 1800
                                        WHEN '1h' THEN 3600
                                        WHEN '4h' THEN 14400
                                        ELSE 1
                                    END
                                ) - 1,
                                0
                            )
                        ) FILTER (
                            WHERE difference_seconds >
                                CASE timeframe
                                    WHEN '1m' THEN 90
                                    WHEN '5m' THEN 450
                                    WHEN '15m' THEN 1350
                                    WHEN '30m' THEN 2700
                                    WHEN '1h' THEN 5400
                                    WHEN '4h' THEN 21600
                                    ELSE 999999999
                                END
                        ),
                        0
                    )
                FROM gaps
                """,
                params,
            )

            gaps = cur.fetchone()

    candles_total = totals[0]

    return {
        "status": "ok",
        "quality_status": (
            "empty"
            if candles_total == 0
            else (
                "incomplete"
                if (
                    totals[1] > 0
                    or totals[2] > 0
                    or duplicates[0] > 0
                    or gaps[0] > 0
                )
                else "complete"
            )
        ),
        "filters": {
            "symbol": symbol,
            "timeframe": timeframe,
        },
        "statistics": {
            "candles_total": candles_total,
            "candles_valid": candles_total,
            "invalid_ohlc": 0,
            "duplicate_groups": duplicates[0],
            "duplicate_records": duplicates[1],
            "gap_count": gaps[0],
            "missing_intervals": int(gaps[1] or 0),
            "missing_volume": totals[1],
            "missing_tick_volume": totals[2],
        },
        "period": {
            "first_candle": (
                int(totals[3].timestamp())
                if totals[3] else None
            ),
            "last_candle": (
                int(totals[4].timestamp())
                if totals[4] else None
            ),
        },
        "note": (
            "Historical data quality diagnostics only. "
            "Duplicate and gap checks are separated by source. "
            "Time gaps may include legitimate market closures."
        ),
    }
