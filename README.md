# ABUTRADE FX

Educational market analytics dashboard. No broker connection and no trade execution.

## Repository layout
- `index.html`, `style.css`, `app.js`: website.
- `server/server.py`: FastAPI receiver and read API.
- `indicator/ABUTRADE_FX.pine`: adapted Pine Script v6 with confirmed-bar JSON analytics feed.
- `requirements.txt`: Python dependencies.

## Run the server
Python 3.10+:
```bash
pip install -r requirements.txt
```
Set environment variable `ABUTRADE_WEBHOOK_TOKEN` to a long random secret, then:
```bash
uvicorn server.server:app --host 0.0.0.0 --port 8000
```
Health endpoint: `/api/health`
Latest panel data: `/api/market-state`
Webhook receiver: `/webhook/ABUTRADE_WEBHOOK_TOKEN`

## Connect the website to a hosted API
In `app.js`, set `window.ABUTRADE_API_BASE` before the application code runs, or replace the empty `API_BASE` with the deployed server origin, e.g. `https://your-api-service.example`.

## Connect TradingView alerts
1. Add `indicator/ABUTRADE_FX.pine` to a TradingView chart and save it.
2. Create an alert and select **Any alert() function call**.
3. Use your server webhook URL: `https://YOUR-SERVER/webhook/YOUR_TOKEN`.
4. Set the server's `ABUTRADE_WEBHOOK_TOKEN` to the same token.
5. The website polls `/api/market-state` and displays received values.

The JSON feed reports market structure events, liquidity sweeps, Williams %R, estimated candle-volume delta and MTF direction labels. Delta is a candle-volume estimate, not exchange Bid/Ask or Level 2 order-book data. The site is for education/demo analytics only.
