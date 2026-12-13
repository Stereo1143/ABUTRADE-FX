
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
                headers=headers,
            )

            response.raise_for_status()
            payload = response.json()

    except httpx.HTTPStatusError as exc:
        raise GoldPriceError(
            f"GoldPrice API returned HTTP {exc.response.status_code}"
        ) from exc

    except (httpx.HTTPError, ValueError) as exc:
        raise GoldPriceError(
            "GoldPrice API request failed"
        ) from exc

    if not isinstance(payload, dict):
        raise GoldPriceError(
            "Unexpected GoldPrice API response"
        )

    return {
        "status": "connected",
        "source": "GoldPrice.dev",
        "response": payload,
        "note": "Price data only. Not a trading signal.",
    }
