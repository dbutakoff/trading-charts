import os
import time
import requests
from flask import Flask, request, jsonify

app = Flask(__name__)

TOKEN_ALOR = os.getenv("TOKEN_ALOR", "74085c60-d875-405f-a0cd-dd8c8961337a")
BASE_URL = "https://api.alor.ru/md/history"
HEADERS = {"Authorization": f"Bearer {TOKEN_ALOR}"}

APP_HTML = """<!DOCTYPE html>
<html lang="ru">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>MOEX Charts | AI Trading Agent</title>
<script src="https://cdn.plot.ly/plotly-2.35.2.min.js"></script>
<style>
  body { margin:0; background:#0d1117; color:#e5e7eb; font-family:Arial, sans-serif; }
  header { display:flex; flex-wrap:wrap; gap:8px; align-items:center; padding:10px 14px; background:#161b22; border-bottom:1px solid #21262d; }
  select, button { background:#21262d; color:#e5e7eb; border:1px solid #30363d; border-radius:6px; padding:7px 11px; font-size:14px; cursor:pointer; }
  button.active { background:#238636; border-color:#2ea043; }
  label { font-size:13px; color:#9aa4b2; }
  #info { margin-left:auto; font-size:14px; color:#9aa4b2; }
  #chart { width:100%; height:calc(100vh - 62px); }
</style>
</head>
<body>
<header>
  <select id="symbol"></select>
  <span id="tfs">
    <button data-tf="60">1м</button>
    <button data-tf="300" class="active">5м</button>
    <button data-tf="3600">1ч</button>
    <button data-tf="14400">4ч</button>
    <button data-tf="86400">1д</button>
  </span>
  <span>
    <button id="typeBar" class="active">Бары</button>
    <button id="typeCandle">Свечи</button>
  </span>
  <label><input type="checkbox" id="auto" checked> авто</label>
  <span id="info"></span>
</header>
<div id="chart"></div>
<script>
const SYMBOLS = ["SBER","GAZP","VTBR","BRF7","RTSZ6","GDZ6","MXZ6","NGZ6"];
let curSymbol = "SBER", curTf = 300, curType = "ohlc";

const sel = document.getElementById("symbol");
SYMBOLS.forEach(s => { const o = document.createElement("option"); o.value = s; o.textContent = s; sel.appendChild(o); });
sel.onchange = () => { curSymbol = sel.value; load(); };

document.querySelectorAll("#tfs button").forEach(b => b.onclick = () => {
  document.querySelectorAll("#tfs button").forEach(x => x.classList.remove("active"));
  b.classList.add("active");
  curTf = parseInt(b.dataset.tf);
  load();
});

document.getElementById("typeBar").onclick = () => setType("ohlc");
document.getElementById("typeCandle").onclick = () => setType("candlestick");
function setType(t) {
  curType = t;
  document.getElementById("typeBar").classList.toggle("active", t === "ohlc");
  document.getElementById("typeCandle").classList.toggle("active", t === "candlestick");
  load();
}

async function load() {
  const info = document.getElementById("info");
  info.textContent = "Загрузка...";
  try {
    const res = await fetch("/api/candles?symbol=" + curSymbol + "&tf=" + curTf);
    if (!res.ok) { info.textContent = "Ошибка загрузки: " + res.status; return; }
    const data = await res.json();
    if (!Array.isArray(data) || data.length === 0) { info.textContent = "Нет данных по " + curSymbol; return; }

    const x = data.map(c => new Date(c.time * 1000));
    const up = "#26a69a", dn = "#ef5350";

    const price = {
      x: x,
      open: data.map(c => c.open),
      high: data.map(c => c.high),
      low: data.map(c => c.low),
      close: data.map(c => c.close),
      type: curType,
      increasing: { line: { color: up, width: 1.5 }, fillcolor: up },
      decreasing: { line: { color: dn, width: 1.5 }, fillcolor: dn },
      name: curSymbol
    };

    const maxVol = Math.max.apply(null, data.map(c => c.volume));
    const vol = {
      x: x,
      y: data.map(c => c.volume),
      type: "bar",
      marker: { color: data.map(c => c.close >= c.open ? "rgba(38,166,154,0.45)" : "rgba(239,83,80,0.45)") },
      yaxis: "y2",
      hoverinfo: "y",
      name: "Объем"
    };

    const layout = {
      paper_bgcolor: "#0d1117",
      plot_bgcolor: "#0d1117",
      font: { color: "#9aa4b2" },
      margin: { l: 60, r: 20, t: 15, b: 35 },
      showlegend: false,
      hovermode: "x unified",
      xaxis: { gridcolor: "#1f2937", rangeslider: { visible: false }, type: "date" },
      yaxis: { gridcolor: "#1f2937", side: "left" },
      yaxis2: { overlaying: "y", side: "right", range: [0, maxVol * 4], showgrid: false, showticklabels: false }
    };

    Plotly.react("chart", [price, vol], layout, { responsive: true, displayModeBar: false });

    const last = data[data.length - 1];
    const prev = data[data.length - 2] || last;
    const chg = ((last.close - prev.close) / prev.close * 100).toFixed(2);
    info.textContent = curSymbol + ": " + last.close + " (" + chg + "%)";
  } catch (e) {
    info.textContent = "Ошибка: " + e;
  }
}

load();
setInterval(() => { if (document.getElementById("auto").checked) load(); }, 30000);
</script>
</body>
</html>"""


@app.route("/")
def index():
    return APP_HTML


@app.route("/api/candles")
def api_candles():
    symbol = request.args.get("symbol", "SBER")
    try:
        tf = int(request.args.get("tf", 300))
    except ValueError:
        tf = 300
    now = int(time.time())
    params = {
        "symbol": symbol,
        "exchange": "MOEX",
        "from": now - tf * 500,
        "to": now,
        "tf": tf,
    }
    try:
        r = requests.get(BASE_URL, headers=HEADERS, params=params, timeout=10)
        if r.status_code != 200:
            return jsonify({"error": r.status_code}), 502
        history = r.json().get("history", [])
        return jsonify(history)
    except Exception as e:
        return jsonify({"error": str(e)}), 500


if __name__ == "__main__":
    port = int(os.getenv("PORT", 8080))
    app.run(host="0.0.0.0", port=port)