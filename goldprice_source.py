
import os
from typing import Any

import httpx


API_URL = "https://api.goldprice.dev/v1/prices"
TIMEOUT = 15.0


class GoldPriceError(Exception):
    pass


async def fetch_gold_price() -> dict[str, Any]:
    api_key = os.getenv("GOLDPRICE_API_KEY")

    if not api_key:
        raise GoldPriceError(
            "GOLDPRICE_API_KEY is not configured"
        )

    headers = {
        "Authorization": f"Bearer {api_key}",
        "Accept": "application/json",
    }

    try:
        async with httpx.AsyncClient(
            timeout=TIMEOUT
        ) as client:
            response = await client.get(
                API_URL,
                params={"symbol": "XAU-USD-SPOT"},
                headers=headers,
            )

            response.raise_for_status()
            payload = response.json()

    except httpx.HTTPStatusError as exc:
        raise GoldPriceError(
            f"GoldPrice API HTTP {exc.response.status_code}"
        ) from exc

    except (httpx.HTTPError, ValueError) as exc:
        raise GoldPriceError(
            "GoldPrice API request failed"
        ) from exc

    if not isinstance(payload, dict):
        raise GoldPriceError("Invalid API response")

    symbols = payload.get("symbols")

    if not isinstance(symbols, list) or not symbols:
        raise GoldPriceError("XAU price not found")

    gold = next(
        (
            item for item in symbols
            if isinstance(item, dict)
            and item.get("symbol") == "XAU"
        ),
        None,
    )

    if gold is None:
        raise GoldPriceError("XAU data missing")

    return {
        "status": "ok",
        "source": "GoldPrice.dev",
        "symbol": gold.get("symbol"),
        "price": gold.get("price"),
        "computed_at": gold.get("computed_at"),
        "is_stale": gold.get("is_stale"),
        "delayed_minutes": payload.get("delayed_minutes"),
        "note": "Educational price data only.",
    }
