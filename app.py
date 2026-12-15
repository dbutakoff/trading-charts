import os
import time
import sqlite3
import threading
import requests
from flask import Flask, request, jsonify

app = Flask(__name__)

TOKEN_ALOR = os.getenv("TOKEN_ALOR", "74085c60-d875-405f-a0cd-dd8c8961337a")
BASE_URL = "https://api.alor.ru/md/history"
HEADERS = {"Authorization": f"Bearer {TOKEN_ALOR}"}
TFS = [60, 300, 3600, 14400, 86400]
TF_NAMES = {60: "1м", 300: "5м", 3600: "1ч", 14400: "4ч", 86400: "1д"}
SYMBOLS = ["SBER", "GAZP", "VTBR", "BRF7", "RIZ6", "GDZ6", "MXZ6", "NGZ6"]
STRATEGIES = ["breakout_volume"]  # список стратегий; №1 — перебой объема

DB_DIR = "/data" if os.path.isdir("/data") else "."
DB_PATH = os.path.join(DB_DIR, "trades.db")

def get_db():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.execute("""CREATE TABLE IF NOT EXISTS trades (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ts TEXT, symbol TEXT, direction TEXT,
        entry REAL, stop REAL, target REAL,
        lots REAL, point_value REAL, note TEXT,
        status TEXT DEFAULT 'open', exit_price REAL)""")
    conn.execute("""CREATE TABLE IF NOT EXISTS backtest_trades (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        run_id TEXT, strategy TEXT, symbol TEXT, tf INTEGER,
        direction TEXT, entry_time INTEGER, entry REAL,
        stop REAL, target REAL, exit_time INTEGER,
        exit_price REAL, result_r REAL, result_rub REAL, note TEXT)""")
    conn.execute("""CREATE TABLE IF NOT EXISTS backtest_runs (
        id TEXT PRIMARY KEY, strategy TEXT, symbol TEXT, tf INTEGER,
        period TEXT, started TEXT, total_trades INTEGER,
        wins INTEGER, losses INTEGER, total_pnl REAL, pf REAL, winrate REAL)""")
    conn.commit()
    return conn

# ===== ЖУРНАЛ РУЧНЫХ СДЕЛОК =====
@app.route("/api/trades", methods=["GET"])
def trades_get():
    conn = get_db()
    rows = conn.execute("SELECT * FROM trades ORDER BY id DESC").fetchall()
    conn.close()
    return jsonify([dict(r) for r in rows])

@app.route("/api/trades", methods=["POST"])
def trades_add():
    d = request.get_json(force=True)
    conn = get_db()
    conn.execute(
        "INSERT INTO trades (ts, symbol, direction, entry, stop, target, lots, point_value, note, status) VALUES (?,?,?,?,?,?,?,?,?,'open')",
        (time.strftime("%Y-%m-%d %H:%M"), d.get("symbol"), d.get("direction"),
         float(d.get("entry")), float(d.get("stop")), float(d.get("target")),
         float(d.get("lots")), float(d.get("point_value", 10)), d.get("note", "")))
    conn.commit()
    conn.close()
    return jsonify({"ok": True})

@app.route("/api/trades/<int:tid>/close", methods=["POST"])
def trades_close(tid):
    d = request.get_json(force=True)
    conn = get_db()
    conn.execute("UPDATE trades SET status='closed', exit_price=? WHERE id=?",
                 (float(d.get("exit_price")), tid))
    conn.commit()
    conn.close()
    return jsonify({"ok": True})

@app.route("/api/trades/<int:tid>", methods=["DELETE"])
def trades_delete(tid):
    conn = get_db()
    conn.execute("DELETE FROM trades WHERE id=?", (tid,))
    conn.commit()
    conn.close()
    return jsonify({"ok": True})

# ===== СВЕЧИ =====
def fetch_candles(symbol, tf, days_back):
    """Загружает свечи с биржи. Для больших периодов делает несколько запросов."""
    now = int(time.time())
    need_from = now - days_back * 86400
    max_chunk = tf * 500  # максимум 500 баров за запрос
    chunks = []
    cur_from = need_from
    while cur_from < now:
        cur_to = min(cur_from + max_chunk, now)
        params = {"symbol": symbol, "exchange": "MOEX",
                  "from": cur_from, "to": cur_to, "tf": tf}
        try:
            r = requests.get(BASE_URL, headers=HEADERS, params=params, timeout=15)
            if r.status_code != 200:
                time.sleep(1)
                r = requests.get(BASE_URL, headers=HEADERS, params=params, timeout=15)
            if r.status_code == 200:
                h = r.json().get("history", [])
                if h:
                    chunks.extend(h)
        except Exception as e:
            print(f"fetch_candles err: {e}")
        cur_from = cur_to
        time.sleep(0.1)
    return chunks

@app.route("/api/candles")
def api_candles():
    symbol = request.args.get("symbol", "SBER")
    try:
        tf = int(request.args.get("tf", 300))
    except ValueError:
        tf = 300
    days = 15 if tf <= 3600 else 180
    candles = fetch_candles(symbol, tf, days)
    return jsonify(candles)

@app.route("/api/candles/range")
def api_candles_range():
    symbol = request.args.get("symbol", "SBER")
    try:
        tf = int(request.args.get("tf", 300))
        days = int(request.args.get("days", 180))
    except ValueError:
        return jsonify({"error": "bad params"}), 400
    candles = fetch_candles(symbol, tf, days)
    return jsonify(candles)

# ===== БЭКТЕСТ =====
def strategy_breakout_volume(candles):
    """Стратегия №1: перебой объема.
    - Сигнал: объем свечи > 2× среднего за предыдущие 20 свечей
    - Вход: открытие следующей свечи
    - Направление: бычья (close>open) → лонг, медвежья → шорт
    - Стоп: low для лонга / high для шорта
    - Тейк: R:R = 2
    - Выход: по достижению стопа или тейка первым
    """
    trades = []
    for i in range(21, len(candles) - 1):
        window = candles[i-20:i]
        avg_vol = sum(c["volume"] for c in window) / len(window)
        c = candles[i]
        if c["volume"] < avg_vol * 2:
            continue
        direction = "long" if c["close"] > c["open"] else "short"
        nxt = candles[i+1]
        entry = nxt["open"]
        if direction == "long":
            stop = c["low"]
            risk = entry - stop
            if risk <= 0:
                continue
            target = entry + risk * 2
        else:
            stop = c["high"]
            risk = stop - entry
            if risk <= 0:
                continue
            target = entry - risk * 2
        # ищем выход в последующих свечах
        exit_price = None
        exit_time = None
        for j in range(i+1, min(i+120, len(candles))):
            bar = candles[j]
            if direction == "long":
                if bar["low"] <= stop:
                    exit_price, exit_time = stop, bar["time"]
                    break
                if bar["high"] >= target:
                    exit_price, exit_time = target, bar["time"]
                    break
            else:
                if bar["high"] >= stop:
                    exit_price, exit_time = stop, bar["time"]
                    break
                if bar["low"] <= target:
                    exit_price, exit_time = target, bar["time"]
                    break
        if exit_price is None:
            continue
        r_mult = (exit_price - entry) / risk if direction == "long" else (entry - exit_price) / risk
        trades.append({
            "entry_time": nxt["time"], "entry": entry,
            "stop": stop, "target": target, "direction": direction,
            "exit_time": exit_time, "exit_price": exit_price,
            "result_r": round(r_mult, 2),
            "note": f"сигнал на свече {time.strftime('%d.%m %H:%M', time.localtime(c['time']))}"
        })
    return trades

STRATEGY_FN = {"breakout_volume": strategy_breakout_volume}

@app.route("/api/backtest", methods=["POST"])
def run_backtest():
    d = request.get_json(force=True)
    symbol = d.get("symbol", "SBER")
    strategy = d.get("strategy", "breakout_volume")
    tf = int(d.get("tf", 300))
    period = d.get("period", "180d")
    if strategy not in STRATEGY_FN:
        return jsonify({"error": "unknown strategy"}), 400
    days = 180 if period == "180d" else 7 if period == "7d" else 30
    candles = fetch_candles(symbol, tf, days)
    if len(candles) < 30:
        return jsonify({"error": "недостаточно данных", "got": len(candles)}), 400
    trades = STRATEGY_FN[strategy](candles)
    run_id = f"bt_{int(time.time())}_{symbol}_{tf}"
    wins = [t for t in trades if t["result_r"] > 0]
    losses = [t for t in trades if t["result_r"] <= 0]
    total = sum(t["result_r"] for t in trades)
    pw = sum(t["result_r"] for t in wins)
    pl = abs(sum(t["result_r"] for t in losses))
    pf = pw / pl if pl > 0 else None
    wr = len(wins) / len(trades) * 100 if trades else 0
    conn = get_db()
    conn.execute("INSERT INTO backtest_runs VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                 (run_id, strategy, symbol, tf, period,
                  time.strftime("%Y-%m-%d %H:%M:%S"),
                  len(trades), len(wins), len(losses), total,
                  pf, wr))
    for t in trades:
        conn.execute(
            "INSERT INTO backtest_trades (run_id, strategy, symbol, tf, direction, entry_time, entry, stop, target, exit_time, exit_price, result_r, result_rub, note) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (run_id, strategy, symbol, tf, t["direction"],
             t["entry_time"], t["entry"], t["stop"], t["target"],
             t["exit_time"], t["exit_price"], t["result_r"],
             t["result_r"] * 1000, t["note"]))  # rub - условно
    conn.commit()
    conn.close()
    return jsonify({
        "run_id": run_id, "trades": trades,
        "stats": {"total": len(trades), "wins": len(wins),
                  "losses": len(losses), "winrate": round(wr, 1),
                  "pf": round(pf, 2) if pf is not None else None,
                  "total_r": round(total, 2)}
    })

@app.route("/api/backtest/history")
def backtest_history():
    conn = get_db()
    rows = conn.execute("SELECT * FROM backtest_runs ORDER BY started DESC LIMIT 20").fetchall()
    conn.close()
    return jsonify([dict(r) for r in rows])

@app.route("/api/meta")
def api_meta():
    return jsonify({"symbols": SYMBOLS, "strategies": STRATEGIES,
                    "tf_names": TF_NAMES})

APP_HTML = r"""<!DOCTYPE html>
<html lang="ru">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>MOEX Charts | AI Trading Agent</title>
<script src="https://cdn.plot.ly/plotly-2.35.2.min.js"></script>
<style>
  body { margin:0; background:#0d1117; color:#e5e7eb; font-family:Arial, sans-serif; }
  header { display:flex; flex-wrap:wrap; gap:8px; align-items:center; padding:10px 14px; background:#161b22; border-bottom:1px solid #21262d; }
  nav { display:flex; gap:6px; padding:8px 14px; background:#0d1117; }
  nav button { background:#21262d; color:#e5e7eb; border:1px solid #30363d; border-radius:6px; padding:8px 18px; font-size:15px; cursor:pointer; }
  nav button.active { background:#1f6feb; border-color:#388bfd; }
  select, button, input { background:#21262d; color:#e5e7eb; border:1px solid #30363d; border-radius:6px; padding:7px 10px; font-size:14px; }
  button.active2 { background:#238636; border-color:#2ea043; }
  button.danger { background:#da3633; border-color:#f85149; }
  button.run { background:#1f6feb; border-color:#388bfd; }
  label { font-size:13px; color:#9aa4b2; }
  #info { margin-left:auto; font-size:14px; color:#9aa4b2; }
  #chart { width:100%; height:calc(100vh - 115px); touch-action:none; }
  .wrap { padding:14px; max-width:1100px; margin:0 auto; }
  .card { background:#161b22; border:1px solid #21262d; border-radius:8px; padding:14px; margin-bottom:14px; }
  .card h3 { margin:0 0 10px 0; font-size:15px; color:#58a6ff; }
  form.row { display:flex; flex-wrap:wrap; gap:8px; align-items:end; }
  form.row div { display:flex; flex-direction:column; gap:3px; }
  table { width:100%; border-collapse:collapse; font-size:13px; }
  th, td { padding:7px 6px; border-bottom:1px solid #21262d; text-align:right; }
  th:first-child, td:first-child { text-align:left; }
  .win { color:#26a69a; } .loss { color:#ef5350; }
  .stats { display:flex; flex-wrap:wrap; gap:18px; font-size:14px; }
  .stats b { color:#58a6ff; }
  small { color:#8b949e; }
  .bt-stat { display:flex; flex-wrap:wrap; gap:20px; margin-top:10px; font-size:14px; }
  .bt-stat b { color:#58a6ff; font-size:16px; }
</style>
</head>
<body>
<nav>
  <button id="tabChart" class="active">📊 График</button>
  <button id="tabStrategy">🎯 Стратегия</button>
  <button id="tabTrades">💼 Сделки</button>
</nav>

<header id="chartControls">
  <select id="symbol"></select>
  <span id="tfs">
    <button data-tf="60">1м</button>
    <button data-tf="300" class="active2">5м</button>
    <button data-tf="3600">1ч</button>
    <button data-tf="14400">4ч</button>
    <button data-tf="86400">1д</button>
  </span>
  <span>
    <button id="typeBar" class="active2">Бары</button>
    <button id="typeCandle">Свечи</button>
  </span>
  <label><input type="checkbox" id="auto" checked> авто</label>
  <span id="info"></span>
</header>

<div id="chartWrap"><div id="chart"></div></div>

<!-- ========== СТРАТЕГИЯ ========== -->
<div id="strategyWrap" class="wrap" style="display:none">
  <div class="card">
    <h3>🧪 Запустить бэктест стратегии</h3>
    <form class="row" id="btForm">
      <div><small>Стратегия</small>
        <select id="b_strategy">
          <option value="breakout_volume">№1. Перебой объема (x2 за 20 баров)</option>
        </select>
      </div>
      <div><small>Инструмент</small><select id="b_symbol"></select></div>
      <div><small>Таймфрейм</small>
        <select id="b_tf">
          <option value="60">1 мин</option>
          <option value="300" selected>5 мин</option>
          <option value="3600">1 час</option>
          <option value="14400">4 часа</option>
          <option value="86400">1 день</option>
        </select>
      </div>
      <div><small>Период</small>
        <select id="b_period">
          <option value="7d">7 дней</option>
          <option value="30d">30 дней</option>
          <option value="180d" selected>180 дней</option>
        </select>
      </div>
      <button type="submit" class="run">▶ Запустить</button>
    </form>
    <small id="bt_status" style="display:block;margin-top:8px;"></small>
  </div>

  <div class="card" id="btResultCard" style="display:none">
    <h3>📈 Результаты бэктеста</h3>
    <div class="bt-stat" id="bt_stats"></div>
    <div style="margin-top:12px;">
      <table id="btTradesTable">
        <thead><tr><th>Вход</th><th>Напр.</th><th>Цена входа</th><th>Стоп</th><th>Цель</th><th>Выход</th><th>R</th></tr></thead>
        <tbody></tbody>
      </table>
    </div>
  </div>

  <div class="card">
    <h3>📚 История запусков</h3>
    <table id="btHistory">
      <thead><tr><th>Дата</th><th>Стратегия</th><th>Инстр.</th><th>ТФ</th><th>Период</th><th>Сделок</th><th>Winrate</th><th>PF</th><th>ΣR</th></tr></thead>
      <tbody></tbody>
    </table>
  </div>
</div>

<!-- ========== РУЧНЫЕ СДЕЛКИ ========== -->
<div id="tradesWrap" class="wrap" style="display:none">
  <div class="card">
    <h3>📊 Статистика (журнал)</h3>
    <div class="stats" id="stats"></div>
  </div>
  <div class="card">
    <h3>📒 Журнал сделок</h3>
    <table id="tradesTable">
      <thead><tr><th>Дата</th><th>Инстр.</th><th>Напр.</th><th>Вход</th><th>Стоп</th><th>Цель</th><th>Лоты</th><th>R:R</th><th>Риск ₽</th><th>Результат</th><th></th></tr></thead>
      <tbody></tbody>
    </table>
  </div>
</div>

<script>
const SYMBOLS = ["SBER","GAZP","VTBR","BRF7","RIZ6","GDZ6","MXZ6","NGZ6"];
const TF_NAMES = {60:"1м", 300:"5м", 3600:"1ч", 14400:"4ч", 86400:"1д"};
let curSymbol = "SBER", curTf = 300, curType = "ohlc", curTab = "chart";
let backtestTrades = []; // сделки последнего бэктеста для отрисовки на графике

// ===== ПОПУЛЯЦИЯ СПИСКОВ =====
const sel = document.getElementById("symbol");
const bsel = document.getElementById("b_symbol");
SYMBOLS.forEach(s => { sel.appendChild(new Option(s, s)); bsel.appendChild(new Option(s, s)); });
sel.onchange = () => { curSymbol = sel.value; loadChart(); };

document.querySelectorAll("#tfs button").forEach(b => b.onclick = () => {
  document.querySelectorAll("#tfs button").forEach(x => x.classList.remove("active2"));
  b.classList.add("active2");
  curTf = parseInt(b.dataset.tf);
  loadChart();
});

document.getElementById("typeBar").onclick = () => setType("ohlc");
document.getElementById("typeCandle").onclick = () => setType("candlestick");
function setType(t) {
  curType = t;
  document.getElementById("typeBar").classList.toggle("active2", t === "ohlc");
  document.getElementById("typeCandle").classList.toggle("active2", t === "candlestick");
  loadChart();
}

// ===== ПЕРЕКЛЮЧЕНИЕ ВКЛАДОК =====
function switchTab(tab) {
  curTab = tab;
  document.getElementById("tabChart").classList.toggle("active", tab === "chart");
  document.getElementById("tabStrategy").classList.toggle("active", tab === "strategy");
  document.getElementById("tabTrades").classList.toggle("active", tab === "trades");
  document.getElementById("chartWrap").style.display = tab === "chart" ? "" : "none";
  document.getElementById("chartControls").style.display = tab === "chart" ? "" : "none";
  document.getElementById("strategyWrap").style.display = tab === "strategy" ? "" : "none";
  document.getElementById("tradesWrap").style.display = tab === "trades" ? "" : "none";
  if (tab === "chart") loadChart();
  if (tab === "trades") loadTrades();
  if (tab === "strategy") loadBtHistory();
}
document.getElementById("tabChart").onclick = () => switchTab("chart");
document.getElementById("tabStrategy").onclick = () => switchTab("strategy");
document.getElementById("tabTrades").onclick = () => switchTab("trades");

// ===== ФОРМАТИРОВАНИЕ МЕТКИ ВРЕМЕНИ ПОД ТФ =====
function fmtTsForTf(ts, tf) {
  const d = new Date(ts * 1000), p = n => n < 10 ? "0" + n : n;
  const day = p(d.getDate()), mon = p(d.getMonth() + 1);
  const hh = p(d.getHours()), mm = p(d.getMinutes());
  const months = ["янв","фев","мар","апр","май","июн","июл","авг","сен","окт","ноя","дек"];
  if (tf === 86400) return day + " " + months[d.getMonth()];           // 1д: 15 дек
  if (tf === 14400 || tf === 3600) return day + " " + months[d.getMonth()] + " " + hh + ":00"; // 1ч/4ч: 15 дек 14:00
  return hh + ":" + mm;                                               // 1м/5м: 14:35
}

// ===== ГЛАВНАЯ ФУНКЦИЯ ОТРИСОВКИ =====
async function loadChart() {
  const info = document.getElementById("info");
  info.textContent = "Загрузка...";
  try {
    const resC = await fetch("/api/candles?symbol=" + curSymbol + "&tf=" + curTf);
    if (!resC.ok) { info.textContent = "Ошибка: " + resC.status; return; }
    const data = await resC.json();
    if (!Array.isArray(data) || data.length === 0) { info.textContent = "Нет данных"; return; }

    const labels = data.map(c => fmtTsForTf(c.time, curTf));
    const up = "#26a69a", dn = "#ef5350";

    const price = {
      x: labels,
      open: data.map(c => c.open), high: data.map(c => c.high),
      low: data.map(c => c.low), close: data.map(c => c.close),
      type: curType,
      increasing: { line: { color: up, width: 1.5 }, fillcolor: up },
      decreasing: { line: { color: dn, width: 1.5 }, fillcolor: dn },
      xaxis: "x", yaxis: "y", name: curSymbol
    };
    const vol = {
      x: labels, y: data.map(c => c.volume), type: "bar",
      marker: { color: data.map(c => c.close >= c.open ? "rgba(38,166,154,0.6)" : "rgba(239,83,80,0.6)") },
      xaxis: "x", yaxis: "y2", hoverinfo: "y", name: "Объем"
    };

    const traces = [price, vol];

    // ===== ОТРИСОВКА СДЕЛОК БЭКТЕСТА =====
    if (backtestTrades.length > 0) {
      // Индексы сделок на текущих данных графика
      const time2idx = {};
      data.forEach((c, i) => { time2idx[c.time] = i; });
      const longs = backtestTrades.filter(t => t.direction === "long" && time2idx[t.entry_time] !== undefined);
      const shorts = backtestTrades.filter(t => t.direction === "short" && time2idx[t.entry_time] !== undefined);
      if (longs.length > 0) {
        traces.push({
          type: "scatter", mode: "markers",
          x: longs.map(t => labels[time2idx[t.entry_time]]),
          y: longs.map(t => t.entry),
          marker: { symbol: "triangle-up", size: 14, color: up, line: { color: "#fff", width: 1 } },
          name: "Лонг вход", hoverinfo: "text",
          text: longs.map(t => "Лонг вход " + t.entry + " → цель " + t.target + "<br>" + t.note)
        });
      }
      if (shorts.length > 0) {
        traces.push({
          type: "scatter", mode: "markers",
          x: shorts.map(t => labels[time2idx[t.entry_time]]),
          y: shorts.map(t => t.entry),
          marker: { symbol: "triangle-down", size: 14, color: dn, line: { color: "#fff", width: 1 } },
          name: "Шорт вход", hoverinfo: "text",
          text: shorts.map(t => "Шорт вход " + t.entry + " → цель " + t.target + "<br>" + t.note)
        });
      }
      // крестики — выходы
      const exits = backtestTrades.filter(t => time2idx[t.exit_time] !== undefined);
      if (exits.length > 0) {
        traces.push({
          type: "scatter", mode: "markers",
          x: exits.map(t => labels[time2idx[t.exit_time]]),
          y: exits.map(t => t.exit_price),
          marker: { symbol: "x", size: 12,
                    color: exits.map(t => t.result_r > 0 ? up : dn),
                    line: { color: "#fff", width: 1 } },
          name: "Выход", hoverinfo: "text",
          text: exits.map(t => "Выход " + t.exit_price + " (" + (t.result_r > 0 ? "+" : "") + t.result_r + "R)")
        });
      }
    }

    const layout = {
      paper_bgcolor: "#0d1117", plot_bgcolor: "#0d1117",
      font: { color: "#9aa4b2" },
      margin: { l: 45, r: 60, t: 15, b: 30 },
      showlegend: backtestTrades.length > 0,
      legend: { orientation: "h", y: 1.02, x: 0 },
      hovermode: "x unified", dragmode: "pan",
      // ===== CROSSHAIR (пунктирные линии) =====
      xaxis: {
        type: "category", anchor: "y2", tickangle: 0,
        gridcolor: "#1f2937", tickfont: { size: 10 },
        rangeslider: { visible: false },
        showspikes: true, spikemode: "across", spikedash: "dot",
        spikecolor: "#58a6ff", spikethickness: 1
      },
      yaxis: {
        domain: [0.25, 1], anchor: "x",
        gridcolor: "#1f2937", side: "right", tickfont: { size: 11 },
        showspikes: true, spikemode: "across", spikedash: "dot",
        spikecolor: "#58a6ff", spikethickness: 1
      },
      yaxis3: { overlaying: "y", side: "left", showgrid: false, tickfont: { size: 11 },
                showspikes: false },
      yaxis2: {
        domain: [0, 0.2], anchor: "x",
        gridcolor: "#1f2937", tickfont: { size: 9 }, side: "left"
      }
    };

    Plotly.react("chart", traces, layout,
      { responsive: true, displayModeBar: false, scrollZoom: true, doubleClick: "reset" });

    const last = data[data.length - 1];
    const prev = data[data.length - 2] || last;
    const chg = ((last.close - prev.close) / prev.close * 100).toFixed(2);
    info.textContent = curSymbol + ": " + last.close + " (" + chg + "%)" +
      (backtestTrades.length > 0 ? " | Бэктест: " + backtestTrades.length + " сделок" : "");
  } catch (e) { info.textContent = "Ошибка: " + e; }
}

// ===== БЭКТЕСТ =====
document.getElementById("btForm").onsubmit = async (e) => {
  e.preventDefault();
  const st = document.getElementById("bt_status");
  st.style.display = "block";
  st.textContent = "⏳ Загружаем историю и считаем сделки... (может занять 30-60 сек для 180 дней)";
  try {
    const res = await fetch("/api/backtest", {
      method: "POST",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify({
        strategy: document.getElementById("b_strategy").value,
        symbol: document.getElementById("b_symbol").value,
        tf: parseInt(document.getElementById("b_tf").value),
        period: document.getElementById("b_period").value
      })
    });
    if (!res.ok) {
      const err = await res.json().catch(() => ({}));
      st.textContent = "❌ Ошибка: " + (err.error || res.status);
      return;
    }
    const data = await res.json();
    backtestTrades = data.trades;
    renderBtResult(data);
    st.textContent = "✅ Готово! Переключись на вкладку «График», чтобы увидеть сделки.";
    loadBtHistory();
  } catch (err) {
    st.textContent = "❌ " + err;
  }
};

function renderBtResult(data) {
  const card = document.getElementById("btResultCard");
  card.style.display = "";
  const s = data.stats;
  document.getElementById("bt_stats").innerHTML =
    "<span>Сделок: <b>" + s.total + "</b></span>" +
    "<span>Winrate: <b>" + s.winrate + "%</b></span>" +
    "<span>Profit Factor: <b>" + (s.pf !== null ? s.pf : "—") + "</b></span>" +
    "<span>ΣR: <b class='" + (s.total_r >= 0 ? "win" : "loss") + "'>" +
      (s.total_r >= 0 ? "+" : "") + s.total_r + "</b></span>";
  const tb = document.querySelector("#btTradesTable tbody");
  tb.innerHTML = "";
  data.trades.slice(-50).forEach(t => {
    const et = new Date(t.entry_time * 1000), xt = new Date(t.exit_time * 1000);
    const p = n => n < 10 ? "0" + n : n;
    const etS = p(et.getDate()) + "." + p(et.getMonth()+1) + " " + p(et.getHours()) + ":" + p(et.getMinutes());
    const xtS = p(xt.getDate()) + "." + p(xt.getMonth()+1) + " " + p(xt.getHours()) + ":" + p(xt.getMinutes());
    const cls = t.result_r >= 0 ? "win" : "loss";
    tb.innerHTML += "<tr><td>" + etS + "</td><td>" + (t.direction === "long" ? "🟢" : "🔴") + "</td>" +
      "<td>" + t.entry + "</td><td>" + t.stop + "</td><td>" + t.target + "</td>" +
      "<td>" + xtS + "</td><td class='" + cls + "'>" + (t.result_r >= 0 ? "+" : "") + t.result_r + "R</td></tr>";
  });
}

async function loadBtHistory() {
  const res = await fetch("/api/backtest/history");
  const rows = await res.json();
  const tb = document.querySelector("#btHistory tbody");
  tb.innerHTML = "";
  rows.forEach(r => {
    tb.innerHTML += "<tr><td>" + r.started + "</td><td>" + r.strategy + "</td><td>" + r.symbol + "</td>" +
      "<td>" + TF_NAMES[r.tf] + "</td><td>" + r.period + "</td>" +
      "<td>" + r.total_trades + "</td><td>" + (r.winrate || 0).toFixed(0) + "%</td>" +
      "<td>" + (r.pf ? r.pf.toFixed(2) : "—") + "</td>" +
      "<td class='" + (r.total_pnl >= 0 ? "win" : "loss") + "'>" +
      (r.total_pnl >= 0 ? "+" : "") + r.total_pnl.toFixed(1) + "R</td></tr>";
  });
}

// ===== ЖУРНАЛ РУЧНЫХ СДЕЛОК =====
function calc(t) {
  const dir = t.direction === "long" ? 1 : -1;
  const riskPts = Math.abs(t.entry - t.stop);
  const rewardPts = Math.abs(t.target - t.entry);
  const rr = riskPts > 0 ? rewardPts / riskPts : 0;
  const riskRub = riskPts * t.lots * t.point_value;
  let pnlRub = null, rMult = null;
  if (t.status === "closed" && t.exit_price != null) {
    pnlRub = (t.exit_price - t.entry) * dir * t.lots * t.point_value;
    rMult = riskPts > 0 ? (t.exit_price - t.entry) * dir / riskPts : 0;
  }
  return { rr, riskRub, pnlRub, rMult };
}

async function loadTrades() {
  const res = await fetch("/api/trades");
  const trades = await res.json();
  const tbody = document.querySelector("#tradesTable tbody");
  tbody.innerHTML = "";
  if (trades.length === 0) {
    tbody.innerHTML = '<tr><td colspan="11" style="text-align:center;color:#8b949e">Пока пусто.</td></tr>';
  }
  trades.forEach(t => {
    const c = calc(t);
    let result = t.status === "open" ? "🔵 открыта" :
      '<span class="' + (c.pnlRub >= 0 ? "win" : "loss") + '">' +
      c.pnlRub.toFixed(0) + " ₽ (" + c.rMult.toFixed(2) + "R)</span>";
    const tr = document.createElement("tr");
    tr.innerHTML = "<td>" + t.ts + "</td><td>" + t.symbol + "</td><td>" +
      (t.direction === "long" ? "🟢" : "🔴") + "</td><td>" + t.entry + "</td><td>" + t.stop +
      "</td><td>" + t.target + "</td><td>" + t.lots + "</td><td>1:" + c.rr.toFixed(1) +
      "</td><td>" + c.riskRub.toFixed(0) + "</td><td>" + result + "</td>" +
      '<td>' + (t.status === "open" ? '<button onclick="closeTrade(' + t.id + ')">Закрыть</button> ' : "") +
      '<button onclick="delTrade(' + t.id + ')">✕</button></td>';
    tbody.appendChild(tr);
  });
  const closed = trades.filter(t => t.status === "closed").map(t => calc(t).pnlRub);
  const wins = closed.filter(p => p > 0), losses = closed.filter(p => p <= 0);
  const total = closed.reduce((a, b) => a + b, 0);
  const gw = wins.reduce((a, b) => a + b, 0);
  const gl = Math.abs(losses.reduce((a, b) => a + b, 0));
  const pf = gl > 0 ? (gw / gl).toFixed(2) : "∞";
  const wr = closed.length ? (wins.length / closed.length * 100).toFixed(0) + "%" : "—";
  document.getElementById("stats").innerHTML =
    "<span>Сделок: <b>" + closed.length + "</b></span>" +
    "<span>Winrate: <b>" + wr + "</b></span>" +
    "<span>Profit Factor: <b>" + pf + "</b></span>" +
    "<span>Общий P&L: <b class='" + (total >= 0 ? "win" : "loss") + "'>" + total.toFixed(0) + " ₽</b></span>";
}

async function closeTrade(id) {
  const exit = prompt("Цена выхода:");
  if (exit === null || exit === "") return;
  await fetch("/api/trades/" + id + "/close", {
    method: "POST", headers: {"Content-Type": "application/json"},
    body: JSON.stringify({ exit_price: parseFloat(exit) })
  });
  loadTrades();
}
async function delTrade(id) {
  if (!confirm("Удалить сделку?")) return;
  await fetch("/api/trades/" + id, { method: "DELETE" });
  loadTrades();
}

loadChart();
setInterval(() => { if (curTab === "chart" && document.getElementById("auto").checked) loadChart(); }, 30000);
</script>
</body>
</html>"""


@app.route("/")
def index():
    return APP_HTML


if __name__ == "__main__":
    port = int(os.getenv("PORT", 8080))
    app.run(host="0.0.0.0", port=port, threaded=True)
