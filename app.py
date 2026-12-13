import os
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from google import genai

app = FastAPI(title="LEGION_FX AI Advisor")

API_KEY = os.getenv("GEMINI_API_KEY")
MODEL = os.getenv("GEMINI_MODEL", "gemini-2.5-flash")

class MarketData(BaseModel):
    symbol: str = "XAUUSD"
    timeframe: str = "M5"
    price: float
    trend_h1: str = "unknown"
    trend_m15: str = "unknown"
    structure: str = "unknown"
    liquidity: str = "unknown"
    extra: str = ""

@app.get("/")
def home():
    return {"status": "online", "project": "LEGION_FX"}

@app.get("/health")
def health():
    return {"status": "ok", "project": "LEGION_FX"}

@app.post("/analyze")
def analyze(data: MarketData):
    if not API_KEY:
        raise HTTPException(status_code=503, detail="GEMINI_API_KEY is not configured")

    prompt = f"""
Ты аналитический помощник LEGION_FX. Анализируй только предоставленные данные.
Не выдумывай подтверждения или котировки. Если данных недостаточно, ответь WAIT.
Язык ответа: русский. При необходимости используй узбекские термины в скобках.

Инструмент: {data.symbol}
Таймфрейм: {data.timeframe}
Цена: {data.price}
Тренд H1: {data.trend_h1}
Тренд M15: {data.trend_m15}
Структура: {data.structure}
Ликвидность: {data.liquidity}
Дополнительно: {data.extra}

Учитывай Smart Money Concepts, BOS, MSS, CHoCH, liquidity sweep,
FVG, Order Blocks и Premium/Discount только если данные это подтверждают.

Формат:
РЕШЕНИЕ: BUY / SELL / WAIT
НАПРАВЛЕНИЕ:
ВХОД:
STOP LOSS:
TAKE PROFIT 1:
TAKE PROFIT 2:
ОБОСНОВАНИЕ:
РИСКИ:

Это аналитическая оценка, не гарантия результата. Не создавай уровни,
если предоставленных данных недостаточно.
"""
    try:
        client = genai.Client(api_key=API_KEY)
        response = client.models.generate_content(model=MODEL, contents=prompt)
        return {"project": "LEGION_FX", "analysis": response.text or "WAIT"}
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Gemini request failed: {exc}")
