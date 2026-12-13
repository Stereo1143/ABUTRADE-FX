
from datetime import datetime, timezone
from typing import Any


def check_timestamp(value: Any) -> dict:
    if not value:
        return {
            "status": "unknown",
            "age_seconds": None,
        }

    try:
        timestamp = datetime.fromisoformat(
            str(value).replace("Z", "+00:00")
        )

        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(
                tzinfo=timezone.utc
            )

        age = (
            datetime.now(timezone.utc) - timestamp
        ).total_seconds()

        if age < 0:
            status = "invalid"
        elif age <= 900:
            status = "fresh"
        else:
            status = "stale"

        return {
            "status": status,
            "age_seconds": round(age),
        }

    except (ValueError, TypeError):
        return {
            "status": "invalid",
            "age_seconds": None,
        }


def build_data_health(
    biquote: dict,
    goldprice: dict,
) -> dict:

    biquote_time = check_timestamp(
        biquote.get("latest_closed_candle")
    )

    goldprice_time = check_timestamp(
        goldprice.get("computed_at")
    )

    return {
        "project": "ABUTRADE FX",
        "module": "DATA HEALTH",
        "checked_at": datetime.now(
            timezone.utc
        ).isoformat(),

        "sources": {
            "BiQuote": {
                "status": biquote_time["status"],
                "age_seconds": biquote_time["age_seconds"],
                "candles": biquote.get("count", 0),
            },

            "GoldPrice.dev": {
                "status": goldprice_time["status"],
                "age_seconds": goldprice_time["age_seconds"],
                "price": goldprice.get("price"),
            },
        },

        "analysis_allowed": (
            biquote_time["status"] == "fresh"
            and biquote.get("analysis_allowed") is True
        ),

        "note": (
            "Educational data quality monitoring. "
            "No trading signals."
        ),
    }
