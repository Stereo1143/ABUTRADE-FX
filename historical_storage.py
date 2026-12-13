
import logging
import math
import os
from datetime import datetime, timezone
from typing import Any

import psycopg
from psycopg.rows import dict_row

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


# --------------------------------------------------
# DATABASE CONNECTION
# --------------------------------------------------

def get_connection():
    database_url = os.getenv("DATABASE_URL")

    if not database_url:
        raise RuntimeError("DATABASE_URL is not configured")

    return psycopg.connect(
        database_url,
        connect_timeout=10,
        row_factory=dict_row,
    )


# --------------------------------------------------
# VALIDATION HELPERS
# --------------------------------------------------

def validate_symbol_timeframe(symbol, timeframe):
    if not isinstance(symbol, str):
        raise ValueError("Invalid symbol")

    if not isinstance(timeframe, str):
        raise ValueError("Invalid timeframe")

    symbol = symbol.strip().upper()
    timeframe = timeframe.strip()

    if not symbol or len(symbol) > 32:
        raise ValueError("Invalid symbol")

    if timeframe not in ALLOWED_TIMEFRAMES:
        raise ValueError("Unsupported timeframe")

    return symbol, timeframe


def validate_non_negative_integer(name, value):
    if (
        isinstance(value, bool)
        or not isinstance(value, int)
        or value < 0
    ):
        raise ValueError(
            f"{name} must be a non-negative integer"
        )


def candle_to_database_row(symbol, timeframe, candle, source, import_id):
    if not isinstance(candle, dict):
        raise ValueError("Invalid candle")

    try:
        timestamp = float(candle["time"])
        open_price = float(candle["open"])
        high_price = float(candle["high"])
        low_price = float(candle["low"])
        close_price = float(candle["close"])
    except (KeyError, TypeError, ValueError, OverflowError):
        raise ValueError("Invalid candle OHLC fields")

    values = [
        timestamp,
        open_price,
        high_price,
        low_price,
        close_price,
    ]

    if not all(math.isfinite(value) for value in values):
        raise ValueError("Candle contains non-finite values")

    if timestamp <= 0:
        raise ValueError("Invalid candle timestamp")

    if (
        high_price < max(open_price, close_price, low_price)
        or low_price > min(open_price, close_price, high_price)
    ):
        raise ValueError("Invalid candle OHLC range")

    volume = candle.get("volume")
    tick_volume = candle.get("tick_volume")

    if volume is not None:
        try:
            volume = float(volume)
        except (TypeError, ValueError, OverflowError):
            raise ValueError("Invalid candle volume")

        if not math.isfinite(volume) or volume < 0:
            raise ValueError("Invalid candle volume")

    if tick_volume is not None:
        if (
            isinstance(tick_volume, bool)
            or not isinstance(tick_volume, int)
            or tick_volume < 0
        ):
            raise ValueError("Invalid tick_volume")

    candle_time = datetime.fromtimestamp(
        timestamp,
        tz=timezone.utc,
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
        source,
        import_id,
    )


def serialize_datetime(value):
    if value is None:
        return None

    return value.isoformat()


def serialize_row(row):
    result = {}

    for key, value in row.items():
        if isinstance(value, datetime):
            result[key] = serialize_datetime(value)
        elif hasattr(value, "item"):
            result[key] = value.item()
        else:
            result[key] = value

    return result


def build_filter_clause(symbol=None, timeframe=None):
    conditions = []
    params = []

    if symbol is not None:
        conditions.append("symbol = %s")
        params.append(symbol)

    if timeframe is not None:
        conditions.append("timeframe = %s")
        params.append(timeframe)

    if not conditions:
        return "", []

    return "WHERE " + " AND ".join(conditions), params


# --------------------------------------------------
# SAVE HISTORICAL IMPORT
# --------------------------------------------------

def save_historical_import(
    symbol: str,
    timeframe: str,
    candles: list,
    rows_invalid: int = 0,
    duplicates: int = 0,
    possible_gaps: int = 0,
    file_name: str | None = None,
):
    symbol, timeframe = validate_symbol_timeframe(
        symbol,
        timeframe,
    )

    if not isinstance(candles, list):
        raise ValueError("Candles must be a list")

    validate_non_negative_integer("rows_invalid", rows_invalid)
    validate_non_negative_integer("duplicates", duplicates)
    validate_non_negative_integer("possible_gaps", possible_gaps)

    if file_name is not None and not isinstance(file_name, str):
        raise ValueError("Invalid file_name")

    source = "user_uploaded_csv"

    # Validate every row before opening the transaction.
    prepared_rows = [
        candle_to_database_row(
            symbol=symbol,
            timeframe=timeframe,
            candle=candle,
            source=source,
            import_id=None,
        )
        for candle in candles
    ]

    timestamps = [
        row[2]
        for row in prepared_rows
    ]

    first_time = min(timestamps) if timestamps else None
    last_time = max(timestamps) if timestamps else None

    rows_valid = len(prepared_rows)
    rows_total = rows_valid + rows_invalid + duplicates

    try:
        with get_connection() as conn:
            with conn.cursor() as cur:

                # Serialize imports to keep import metadata consistent.
                cur.execute(
                    "SELECT pg_advisory_xact_lock(73421901)"
                )

                cur.execute(
                    """
                    INSERT INTO public.historical_imports (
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
                        %s, %s, %s, %s, %s, %s, %s, %s
                    )
                    RETURNING id
                    """,
                    (
                        symbol,
                        timeframe,
                        source,
                        file_name,
                        rows_total,
                        rows_valid,
                        rows_invalid,
                        duplicates,
                        possible_gaps,
                        first_time,
                        last_time,
                        "CSV historical data import",
                    ),
                )

                import_id = cur.fetchone()["id"]

                insert_query = """
                    INSERT INTO public.historical_candles (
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
                    )
                    VALUES (
                        %s, %s, %s, %s, %s, %s, %s,
                        %s, %s, %s, %s
                    )
                    ON CONFLICT (
                        symbol,
                        timeframe,
                        candle_time,
                        source
                    )
                    DO NOTHING
                """

                rows_to_insert = [
                    row[:9] + (source, import_id)
                    for row in prepared_rows
                ]

                if rows_to_insert:
                    cur.executemany(
                        insert_query,
                        rows_to_insert,
                    )

                inserted = max(cur.rowcount, 0)
                actual_duplicates = rows_valid - inserted

                if rows_valid == 0:
                    status = "failed"
                elif inserted == rows_valid and rows_invalid == 0:
                    status = "imported"
                else:
                    status = "partial"

                cur.execute(
                    """
                    UPDATE public.historical_imports
                    SET
                        status = %s,
                        duplicates = duplicates + %s,
                        completed_at = NOW(),
                        notes = %s
                    WHERE id = %s
                    """,
                    (
                        status,
                        actual_duplicates,
                        (
                            f"Inserted {inserted} of "
                            f"{rows_valid} validated rows"
                        ),
                        import_id,
                    ),
                )

        return {
            "status": status,
            "import_id": import_id,
            "symbol": symbol,
            "timeframe": timeframe,
            "rows_total": rows_total,
            "rows_valid": rows_valid,
            "rows_inserted": inserted,
            "rows_invalid": rows_invalid,
            "duplicates": duplicates + actual_duplicates,
            "possible_gaps": possible_gaps,
            "first_candle_at": (
                first_time.isoformat() if first_time else None
            ),
            "last_candle_at": (
                last_time.isoformat() if last_time else None
            ),
        }

    except Exception:
        logger.exception("Historical storage import failed")
        raise


# --------------------------------------------------
# READ HISTORICAL CANDLES
# --------------------------------------------------

def get_historical_candles(
    symbol: str,
    timeframe: str,
    limit: int = 500,
    start: datetime | None = None,
    end: datetime | None = None,
):
    symbol, timeframe = validate_symbol_timeframe(
        symbol,
        timeframe,
    )

    if (
        isinstance(limit, bool)
        or not isinstance(limit, int)
        or not 1 <= limit <= 10000
    ):
        raise ValueError("Limit must be between 1 and 10000")

    if start and end and start > end:
        raise ValueError("Start must be earlier than end")

    conditions = [
        "symbol = %s",
        "timeframe = %s",
    ]

    params = [symbol, timeframe]

    if start:
        conditions.append("candle_time >= %s")
        params.append(start)

    if end:
        conditions.append("candle_time <= %s")
        params.append(end)

    params.append(limit)

    query = f"""
        SELECT
            id,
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
        FROM public.historical_candles
        WHERE {" AND ".join(conditions)}
        ORDER BY candle_time DESC, id DESC
        LIMIT %s
    """

    try:
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(query, params)
                rows = cur.fetchall()

        rows.reverse()

        return [
            {
                "id": row["id"],
                "symbol": row["symbol"],
                "timeframe": row["timeframe"],
                "time": int(row["candle_time"].timestamp()),
                "open": float(row["open"]),
                "high": float(row["high"]),
                "low": float(row["low"]),
                "close": float(row["close"]),
                "volume": (
                    float(row["volume"])
                    if row["volume"] is not None
                    else None
                ),
                "tick_volume": row["tick_volume"],
                "source": row["source"],
                "import_id": row["import_id"],
            }
            for row in rows
        ]

    except Exception:
        logger.exception("Historical candle read failed")
        raise


# --------------------------------------------------
# HISTORICAL DATABASE STATISTICS
# --------------------------------------------------

def get_historical_statistics():
    try:
        with get_connection() as conn:
            with conn.cursor() as cur:

                cur.execute(
                    """
                    SELECT
                        COUNT(*) AS candles_total,
                        COUNT(DISTINCT symbol) AS symbols_count,
                        COUNT(DISTINCT timeframe) AS timeframes_count,
                        COUNT(DISTINCT source) AS sources_count,
                        COUNT(volume) AS candles_with_volume,
                        COUNT(tick_volume) AS candles_with_tick_volume,
                        MIN(candle_time) AS first_candle,
                        MAX(candle_time) AS last_candle
                    FROM public.historical_candles
                    """
                )
                overall = cur.fetchone()

                cur.execute(
                    """
                    SELECT
                        timeframe,
                        COUNT(*) AS candles_total,
                        COUNT(DISTINCT symbol) AS symbols_count,
                        COUNT(DISTINCT source) AS sources_count,
                        COUNT(volume) AS candles_with_volume,
                        COUNT(tick_volume) AS candles_with_tick_volume,
                        MIN(candle_time) AS first_candle,
                        MAX(candle_time) AS last_candle
                    FROM public.historical_candles
                    GROUP BY timeframe
                    ORDER BY timeframe
                    """
                )
                timeframe_rows = cur.fetchall()

                cur.execute(
                    """
                    SELECT
                        symbol,
                        COUNT(*) AS candles_total,
                        COUNT(DISTINCT timeframe) AS timeframes_count,
                        COUNT(DISTINCT source) AS sources_count,
                        MIN(candle_time) AS first_candle,
                        MAX(candle_time) AS last_candle
                    FROM public.historical_candles
                    GROUP BY symbol
                    ORDER BY symbol
                    """
                )
                symbol_rows = cur.fetchall()

                cur.execute(
                    """
                    SELECT
                        COUNT(*) AS imports_total,
                        COALESCE(SUM(rows_total), 0) AS rows_total,
                        COALESCE(SUM(rows_valid), 0) AS rows_valid,
                        COALESCE(SUM(rows_invalid), 0) AS rows_invalid,
                        COALESCE(SUM(duplicates), 0) AS duplicates,
                        COALESCE(SUM(possible_gaps), 0) AS possible_gaps
                    FROM public.historical_imports
                    """
                )
                imports_overall = cur.fetchone()

                cur.execute(
                    """
                    SELECT
                        status,
                        COUNT(*) AS imports_total,
                        COALESCE(SUM(rows_total), 0) AS rows_total,
                        COALESCE(SUM(rows_valid), 0) AS rows_valid,
                        COALESCE(SUM(rows_invalid), 0) AS rows_invalid,
                        COALESCE(SUM(duplicates), 0) AS duplicates
                    FROM public.historical_imports
                    GROUP BY status
                    ORDER BY status
                    """
                )
                import_status_rows = cur.fetchall()

        return {
            "status": "ok",
            "source": "Neon PostgreSQL",
            "database": serialize_row(overall),
            "timeframes": [
                serialize_row(row)
                for row in timeframe_rows
            ],
            "symbols": [
                serialize_row(row)
                for row in symbol_rows
            ],
            "imports": {
                **serialize_row(imports_overall),
                "by_status": [
                    serialize_row(row)
                    for row in import_status_rows
                ],
            },
            "note": (
                "Historical database statistics. "
                "Counts describe stored records and import records."
            ),
        }

    except Exception:
        logger.exception("Historical statistics query failed")
        raise


# --------------------------------------------------
# HISTORICAL DATA QUALITY DIAGNOSTICS
# --------------------------------------------------

def get_historical_quality(
    symbol: str | None = None,
    timeframe: str | None = None,
):
    if symbol is not None:
        if not isinstance(symbol, str):
            raise ValueError("Invalid symbol")

        symbol = symbol.strip().upper()

        if not symbol or len(symbol) > 32:
            raise ValueError("Invalid symbol")

    if timeframe is not None:
        if timeframe not in ALLOWED_TIMEFRAMES:
            raise ValueError("Unsupported timeframe")

    where_clause, params = build_filter_clause(
        symbol=symbol,
        timeframe=timeframe,
    )

    try:
        with get_connection() as conn:
            with conn.cursor() as cur:

                # General statistics and OHLC validation.
                cur.execute(
                    f"""
                    SELECT
                        COUNT(*) AS candles_total,

                        COUNT(*) FILTER (
                            WHERE
                                high < GREATEST(open, close, low)
                                OR low > LEAST(open, close, high)
                                OR high < low
                                OR open < low
                                OR open > high
                                OR close < low
                                OR close > high
                        ) AS invalid_ohlc,

                        COUNT(*) FILTER (
                            WHERE volume IS NULL
                        ) AS missing_volume,

                        COUNT(*) FILTER (
                            WHERE tick_volume IS NULL
                        ) AS missing_tick_volume,

                        MIN(candle_time) AS first_candle,
                        MAX(candle_time) AS last_candle

                    FROM public.historical_candles
                    {where_clause}
                    """,
                    params,
                )
                stats = cur.fetchone()

                # Duplicate records are checked within the same source.
                cur.execute(
                    f"""
                    SELECT
                        COUNT(*) AS duplicate_groups,
                        COALESCE(SUM(record_count - 1), 0)
                            AS duplicate_records
                    FROM (
                        SELECT
                            symbol,
                            timeframe,
                            source,
                            candle_time,
                            COUNT(*) AS record_count
                        FROM public.historical_candles
                        {where_clause}
                        GROUP BY
                            symbol,
                            timeframe,
                            source,
                            candle_time
                        HAVING COUNT(*) > 1
                    ) duplicates
                    """,
                    params,
                )
                duplicate_stats = cur.fetchone()

                # Gaps are calculated separately for every source.
                cur.execute(
                    f"""
                    WITH ordered AS (
                        SELECT
                            symbol,
                            timeframe,
                            source,
                            candle_time,

                            LAG(candle_time) OVER (
                                PARTITION BY
                                    symbol,
                                    timeframe,
                                    source
                                ORDER BY candle_time
                            ) AS previous_time

                        FROM public.historical_candles
                        {where_clause}
                    ),

                    gaps AS (
                        SELECT
                            timeframe,
                            EXTRACT(
                                EPOCH FROM (
                                    candle_time - previous_time
                                )
                            ) AS gap_seconds

                        FROM ordered
                        WHERE previous_time IS NOT NULL
                    ),

                    calculated AS (
                        SELECT
                            gap_seconds,
                            CASE timeframe
                                WHEN '1m' THEN 60
                                WHEN '5m' THEN 300
                                WHEN '15m' THEN 900
                                WHEN '30m' THEN 1800
                                WHEN '1h' THEN 3600
                                WHEN '4h' THEN 14400
                            END AS interval_seconds
                        FROM gaps
                    )

                    SELECT
                        COUNT(*) FILTER (
                            WHERE gap_seconds > interval_seconds
                        ) AS gap_count,

                        COALESCE(
                            SUM(
                                GREATEST(
                                    FLOOR(
                                        gap_seconds / interval_seconds
                                    ) - 1,
                                    1
                                )
                            ) FILTER (
                                WHERE gap_seconds > interval_seconds
                            ),
                            0
                        ) AS missing_intervals

                    FROM calculated
                    """,
                    params,
                )
                gap_stats = cur.fetchone()

        candles_total = int(stats["candles_total"])
        invalid_ohlc = int(stats["invalid_ohlc"])
        duplicate_groups = int(duplicate_stats["duplicate_groups"])
        duplicate_records = int(duplicate_stats["duplicate_records"])
        gap_count = int(gap_stats["gap_count"])
        missing_intervals = int(gap_stats["missing_intervals"])
        missing_volume = int(stats["missing_volume"])
        missing_tick_volume = int(stats["missing_tick_volume"])

        if candles_total == 0:
            quality_status = "empty"
        elif invalid_ohlc > 0 or duplicate_records > 0:
            quality_status = "warning"
        elif (
            gap_count > 0
            or missing_volume > 0
            or missing_tick_volume > 0
        ):
            quality_status = "incomplete"
        else:
            quality_status = "good"

        return {
            "status": "ok",
            "quality_status": quality_status,
            "filters": {
                "symbol": symbol,
                "timeframe": timeframe,
            },
            "statistics": {
                "candles_total": candles_total,
                "candles_valid": candles_total - invalid_ohlc,
                "invalid_ohlc": invalid_ohlc,
                "duplicate_groups": duplicate_groups,
                "duplicate_records": duplicate_records,
                "gap_count": gap_count,
                "missing_intervals": missing_intervals,
                "missing_volume": missing_volume,
                "missing_tick_volume": missing_tick_volume,
            },
            "period": {
                "first_candle": (
                    int(stats["first_candle"].timestamp())
                    if stats["first_candle"] else None
                ),
                "last_candle": (
                    int(stats["last_candle"].timestamp())
                    if stats["last_candle"] else None
                ),
            },
            "note": (
                "Historical data quality diagnostics only. "
                "Duplicate and gap checks are separated by source. "
                "Time gaps may include legitimate market closures."
            ),
        }

    except Exception:
        logger.exception("Historical quality diagnostics failed")
        raise
