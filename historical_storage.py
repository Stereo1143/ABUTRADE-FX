
import logging
import os

from datetime import datetime, timezone

import psycopg


logger = logging.getLogger(__name__)


ALLOWED_TIMEFRAMES = {
    "1m",
    "5m",
    "15m",
    "30m",
    "1h",
    "4h",
}


def save_historical_import(
    symbol: str,
    timeframe: str,
    candles: list,
    rows_invalid: int = 0,
    duplicates: int = 0,
    possible_gaps: int = 0,
    file_name: str | None = None,
):
    database_url = os.getenv("DATABASE_URL")

    if not database_url:
        raise RuntimeError(
            "DATABASE_URL is not configured"
        )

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

        first_time = min(timestamps) if timestamps else None
        last_time = max(timestamps) if timestamps else None

        rows_valid = len(candles)

        rows_total = (
            rows_valid
            + rows_invalid
            + duplicates
        )

        with psycopg.connect(
            database_url,
            connect_timeout=10,
        ) as conn:

            with conn.cursor() as cur:

                cur.execute(
                    "SELECT pg_advisory_xact_lock(73421901)"
                )

                cur.execute(
                    """
                    SELECT COALESCE(MAX(id), 0) + 1
                    FROM public.historical_imports
                    """
                )

                import_id = cur.fetchone()[0]

                cur.execute(
                    """
                    SELECT COALESCE(MAX(id), 0) + 1
                    FROM public.historical_candles
                    """
                )

                next_candle_id = cur.fetchone()[0]

                cur.execute(
                    """
                    INSERT INTO public.historical_imports (
                        id,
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
                        %s, %s, %s, %s, %s,
                        'received',
                        %s, %s, %s, %s, %s,
                        %s, %s, %s
                    )
                    """,
                    (
                        import_id,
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

                inserted = 0

                for index, candle in enumerate(candles):

                    candle_time = datetime.fromtimestamp(
                        float(candle["time"]),
                        tz=timezone.utc,
                    )

                    cur.execute(
                        """
                        INSERT INTO public.historical_candles (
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
                        )
                        VALUES (
                            %s, %s, %s, %s,
                            %s, %s, %s, %s,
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
                            next_candle_id + index,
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
