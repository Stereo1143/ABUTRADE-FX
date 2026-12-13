
import logging
import os
from datetime import datetime, timezone
from typing import Any

import psycopg
from psycopg.rows import dict_row

logger = logging.getLogger(__name__)

ALLOWED_TIMEFRAMES = {
    "1m", "5m", "15m", "30m", "1h", "4h"
}


# --------------------------------------------------
# DATABASE CONNECTION
# --------------------------------------------------

def get_connection():
    database_url = os.getenv("DATABASE_URL")

    if not database_url:
        raise RuntimeError(
            "DATABASE_URL is not configured"
        )

    return psycopg.connect(
        database_url,
        connect_timeout=10,
        row_factory=dict_row,
    )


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

    if not isinstance(symbol, str):
        raise ValueError("Invalid symbol")

    if not isinstance(timeframe, str):
        raise ValueError("Invalid timeframe")

    symbol = symbol.strip().upper()
    timeframe = timeframe.strip()

    if not symbol:
        raise ValueError("Symbol is required")

    if timeframe not in ALLOWED_TIMEFRAMES:
        raise ValueError("Unsupported timeframe")

    if not isinstance(candles, list):
        raise ValueError("Candles must be a list")

    source = "user_uploaded_csv"

    try:
        timestamps = [
            datetime.fromtimestamp(
                float(candle["time"]),
                tz=timezone.utc,
            )
            for candle in candles
        ]

        first_time = (
            min(timestamps)
            if timestamps else None
        )

        last_time = (
            max(timestamps)
            if timestamps else None
        )

        rows_valid = len(candles)

        rows_total = (
            rows_valid
            + rows_invalid
            + duplicates
        )

        with get_connection() as conn:
            with conn.cursor() as cur:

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

                inserted = 0

                for candle in candles:

                    candle_time = datetime.fromtimestamp(
                        float(candle["time"]),
                        tz=timezone.utc,
                    )

                    cur.execute(
                        """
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
                            NULL, NULL, %s, %s
                        )
                        ON CONFLICT (
                            symbol,
                            timeframe,
                            candle_time,
                            source
                        )
                        DO NOTHING
                        """,
                        (
                            symbol,
                            timeframe,
                            candle_time,
                            candle["open"],
                            candle["high"],
                            candle["low"],
                            candle["close"],
                            source,
                            import_id,
                        ),
                    )

                    inserted += cur.rowcount

                if rows_valid == 0:
                    status = "failed"

                elif inserted == rows_valid:
                    status = "imported"

                else:
                    status = "partial"

                cur.execute(
                    """
                    UPDATE public.historical_imports
                    SET
                        status = %s,
                        completed_at = NOW(),
                        notes = %s
                    WHERE id = %s
                    """,
                    (
                        status,
                        (
                            f"Inserted {inserted} "
                            f"of {rows_valid} validated rows"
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
            "duplicates": duplicates,
            "possible_gaps": possible_gaps,
            "first_candle_at": (
                first_time.isoformat()
                if first_time else None
            ),
            "last_candle_at": (
                last_time.isoformat()
                if last_time else None
            ),
        }

    except Exception as exc:

        logger.exception(
            "Historical storage error: type=%s sqlstate=%s",
            type(exc).__name__,
            getattr(exc, "sqlstate", None),
        )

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

    symbol = symbol.strip().upper()
    timeframe = timeframe.strip()

    if not symbol:
        raise ValueError("Symbol is required")

    if timeframe not in ALLOWED_TIMEFRAMES:
        raise ValueError("Unsupported timeframe")

    if not 1 <= limit <= 10000:
        raise ValueError(
            "Limit must be between 1 and 10000"
        )

    if start and end and start > end:
        raise ValueError(
            "Start must be earlier than end"
        )

    conditions = [
        "symbol = %s",
        "timeframe = %s",
    ]

    params = [
        symbol,
        timeframe,
    ]

    if start:
        conditions.append(
            "candle_time >= %s"
        )
        params.append(start)

    if end:
        conditions.append(
            "candle_time <= %s"
        )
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
        ORDER BY candle_time DESC
        LIMIT %s
    """

    try:

        with get_connection() as conn:
            with conn.cursor() as cur:

                cur.execute(
                    query,
                    params,
                )

                rows = cur.fetchall()

        rows.reverse()

        return [
            {
                "id": row["id"],
                "symbol": row["symbol"],
                "timeframe": row["timeframe"],
                "time": int(
                    row["candle_time"].timestamp()
                ),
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

        logger.exception(
            "Historical candle read failed"
        )

        raise


# --------------------------------------------------
# HISTORICAL DATABASE STATISTICS
# --------------------------------------------------

def get_historical_statistics():

    try:

        with get_connection() as conn:
            with conn.cursor() as cur:

                # Overall candle statistics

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

                # Statistics by timeframe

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

                # Statistics by symbol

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

                # Import statistics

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

                # Import statistics by status

                cur.execute(
                    """
                    SELECT
                        status,
                        COUNT(*) AS imports_total,
                        COALESCE(SUM(rows_total), 0) AS rows_total,
                        COALESCE(SUM(rows_valid), 0) AS rows_valid,
                        COALESCE(SUM(rows_invalid), 0) AS rows_invalid
                    FROM public.historical_imports
                    GROUP BY status
                    ORDER BY status
                    """
                )

                import_status_rows = cur.fetchall()

        def serialize_datetime(value):
            if value is None:
                return None

            return value.isoformat()

        def serialize_row(row):
            return {
                key: serialize_datetime(value)
                if isinstance(value, datetime)
                else value
                for key, value in row.items()
            }

        return {
            "status": "ok",
            "source": "Neon PostgreSQL",
            "database": {
                "candles_total": overall["candles_total"],
                "symbols_count": overall["symbols_count"],
                "timeframes_count": overall["timeframes_count"],
                "sources_count": overall["sources_count"],
                "candles_with_volume": overall["candles_with_volume"],
                "candles_with_tick_volume": overall["candles_with_tick_volume"],
                "first_candle": serialize_datetime(
                    overall["first_candle"]
                ),
                "last_candle": serialize_datetime(
                    overall["last_candle"]
                ),
            },
            "timeframes": [
                serialize_row(row)
                for row in timeframe_rows
            ],
            "symbols": [
                serialize_row(row)
                for row in symbol_rows
            ],
            "imports": {
                "imports_total": imports_overall["imports_total"],
                "rows_total": imports_overall["rows_total"],
                "rows_valid": imports_overall["rows_valid"],
                "rows_invalid": imports_overall["rows_invalid"],
                "duplicates": imports_overall["duplicates"],
                "possible_gaps": imports_overall["possible_gaps"],
                "by_status": [
                    dict(row)
                    for row in import_status_rows
                ],
            },
            "note": (
                "Historical database statistics. "
                "Counts describe stored records and import records."
            ),
        }

    except Exception:

        logger.exception(
            "Historical statistics query failed"
        )

        raise
