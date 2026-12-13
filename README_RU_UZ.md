# LEGION_FX AI Advisor

Новый отдельный проект LEGION_FX. Это стартовый сервер аналитического советника на Google Gemini.

## Файлы
- `app.py` — API сервера: `/`, `/health`, `/analyze`
- `requirements.txt` — зависимости Python
- `render.yaml` — настройки развёртывания Render
- `.env.example` — пример локальных переменных
- `.gitignore` — исключает секретный `.env`
- `pine_connector.pine` — базовый отправитель данных из TradingView
- `README_RU_UZ.md` — эта инструкция

## GitHub и Render
1. Загрузи содержимое архива в корень нового репозитория `LEGION_FX`.
2. В Render создай Web Service и подключи репозиторий.
3. Build Command: `pip install -r requirements.txt`
4. Start Command: `uvicorn app:app --host 0.0.0.0 --port $PORT`
5. В Render → Environment добавь:
   - `GEMINI_API_KEY` = твой секретный ключ
   - `GEMINI_MODEL` = `gemini-2.5-flash`
6. Не загружай настоящий `.env` и API-ключ в GitHub.

## Проверка
Открой `https://ТВОЙ-СЕРВИС.onrender.com/health`.
Ожидается JSON со статусом `ok`.

## Важное ограничение
Pine-коннектор является начальным примером отправки alert payload. Он не передаёт автоматически ответ Gemini обратно в таблицу Pine Script. Для полноценного веб-панеля LEGION_FX потребуется отдельный интерфейс и защищённый приём данных. Проверяй анализ на истории и демо; сигналы не гарантируют результат.
