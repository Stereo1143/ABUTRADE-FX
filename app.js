const translations={
  ru:{
    waiting:"ОЖИДАНИЕ ПОТОКА",title:"Панель рыночной аналитики",
    subtitle:"График TradingView и данные нашего индикатора в одном интерфейсе.",
    instrument:"Инструмент",timeframe:"Рабочий таймфрейм",tfNote:"Основной обзор",
    feed:"Поток индикатора",notConnected:"Не подключён",feedNote:"Ожидает TradingView Alert",
    mode:"Режим панели",modeNote:"Без исполнения сделок",chart:"ГРАФИК РЫНКА",
    assistant:"ABUTRADE ANALYST",ruleEngine:"Pine Script · логика по правилам",
    marketState:"СОСТОЯНИЕ РЫНКА",awaiting:"Ожидание данных",
    awaitingDesc:"Подключите серверный приёмник TradingView Alerts, чтобы здесь отображались подтверждённые показания вашего Pine-индикатора.",
    estimateNote:"Объёмный поток и delta в Pine являются расчётными оценками, а не биржевым Bid/Ask или реальным Level 2.",
    mtf:"МУЛЬТИТАЙМФРЕЙМ",structureDirection:"Направление структуры",
    mtfNote:"Значения появятся после подключения передачи данных с индикатора.",
    modules:"МОДУЛИ ИНДИКАТОРА",modulesSub:"Состав аналитической панели",
    disclaimer:"Учебная аналитическая панель. Не является торговой рекомендацией."
  },
  uz:{
    waiting:"MA'LUMOT KUTILMOQDA",title:"Bozor tahlili paneli",
    subtitle:"TradingView grafigi va indikatorimiz ma'lumotlari yagona interfeysda.",
    instrument:"Instrument",timeframe:"Asosiy timeframe",tfNote:"Asosiy tahlil",
    feed:"Indikator oqimi",notConnected:"Ulanmagan",feedNote:"TradingView Alert kutilmoqda",
    mode:"Panel rejimi",modeNote:"Savdolar bajarilmaydi",chart:"BOZOR GRAFIGI",
    assistant:"ABUTRADE ANALYST",ruleEngine:"Pine Script · qoidalar asosidagi tizim",
    marketState:"BOZOR HOLATI",awaiting:"Ma'lumot kutilmoqda",
    awaitingDesc:"Pine indikatoringiz tasdiqlangan ko'rsatkichlarini chiqarish uchun TradingView Alerts server qabul qiluvchisini ulang.",
    estimateNote:"Pine ichidagi hajm oqimi va delta hisobiy bahodir. Bu haqiqiy birja Bid/Ask yoki Level 2 emas.",
    mtf:"KO'P TIMEFRAME",structureDirection:"Struktura yo'nalishi",
    mtfNote:"Indikatordan ma'lumot uzatish ulangandan so'ng qiymatlar ko'rinadi.",
    modules:"INDIKATOR MODULLARI",modulesSub:"Tahlil paneli tarkibi",
    disclaimer:"O'quv tahlil paneli. Savdo tavsiyasi emas."
  }
};
let lang="ru";
document.getElementById("langBtn").addEventListener("click",()=>{
  lang=lang==="ru"?"uz":"ru";
  document.documentElement.lang=lang;
  document.querySelectorAll("[data-i18n]").forEach(el=>{
    const key=el.getAttribute("data-i18n");
    if(translations[lang][key]) el.textContent=translations[lang][key];
  });
});


// Set this to your deployed API origin after publishing the server, e.g. https://your-service.onrender.com
const API_BASE = window.ABUTRADE_API_BASE || "https://abutrade-fx.onrender.com";

// ABUTRADE FX data bridge. The panel stays in WAITING state until real webhook data arrives.
async function refreshMarketState() {
  try {
    const response = await fetch(`${API_BASE}/api/market-state`, { cache: "no-store" });
    if (!response.ok) return;
    const data = await response.json();
    if (!data || !data.received_at) return;

    const setText = (id, value) => {
      const el = document.getElementById(id);
      if (el && value !== undefined && value !== null) el.textContent = String(value);
    };

    setText("structure", data.structure);
    setText("liquidity", data.liquidity);
    setText("williams", data.williams_r);
    setText("delta", data.delta_estimate);

    if (data.mtf && typeof data.mtf === "object") {
      for (const tf of ["M1", "M5", "M15", "M30", "H1"]) {
        const el = document.getElementById(`tf${tf}`);
        const value = data.mtf[tf];
        if (el && value !== undefined && value !== null) {
          el.textContent = String(value);
          el.classList.remove("neutral", "positive", "negative");
          el.classList.add(value === "UP" ? "positive" : value === "DOWN" ? "negative" : "neutral");
        }
      }
    }

    const feed = document.getElementById("feedStatus");
    if (feed) {
      feed.textContent = lang === "ru" ? "Подключён" : "Ulangan";
      feed.classList.remove("neutral");
      feed.classList.add("positive");
    }
  } catch (error) {
    // Network/API unavailable: retain the honest waiting state.
  }
}

refreshMarketState();
window.setInterval(refreshMarketState, 5000);
