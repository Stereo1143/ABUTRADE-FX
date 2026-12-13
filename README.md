# ABUTRADE FX

Dark market analytics dashboard for educational/demo use.

## Files
- `index.html` — page structure and TradingView embed.
- `style.css` — dashboard styling.
- `app.js` — RU/UZ toggle and API polling.
- `server/server.py` — FastAPI health, webhook receiver and latest-state API.
- `indicator/` — location for the reviewed Pine Script v6 source.

## Run locally
1. Install Python 3.10+.
2. Install dependencies: `pip install -r requirements.txt`
3. Set `ABUTRADE_WEBHOOK_TOKEN` to a long random secret.
4. Start from the project root: `uvicorn server.server:app --host 127.0.0.1 --port 8000`
5. Open `http://127.0.0.1:8000`.

The webhook endpoint is `/webhook/YOUR_TOKEN`. It accepts JSON fields:
`symbol`, `timeframe`, `structure`, `liquidity`, `williams_r`, `delta_estimate`, `mtf`.

The site will remain in its waiting state until real indicator alerts are connected.
This starter backend does not execute trades and does not connect to a broker.
