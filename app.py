import os
import time
import json
import uuid
import sqlite3
import threading
import requests
import websocket
from datetime import datetime, timezone, timedelta
from flask import Flask, request, jsonify

app = Flask(__name__)

TOKEN_ALOR = os.getenv("TOKEN_ALOR", "74085c60-d875-405f-a0cd-dd8c8961337a")
BASE_URL = "https://api.alor.ru/md/history"
WS_URL = "wss://api.alor.ru/ws"
HEADERS = {"Authorization": f"Bearer {TOKEN_ALOR}"}
TFS = [60, 300, 3600, 14400, 86400]
TF_NAMES = {60: "1м", 300: "5м", 3600: "1ч", 14400: "4ч", 86400: "1д"}
SYMBOLS = ["SBER", "GAZP", "VTBR", "BRF7", "RIZ6", "GDZ6", "MXZ6", "NGZ6"]
STRATEGIES = ["breakout_volume"]
MSK = timezone(timedelta(hours=3))
CHART_DAYS = {60: 2, 300: 10, 3600: 30, 14400: 180, 86400: 365}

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
def dedupe_sort(candles):
    seen = set()
    out = []
    for c in candles:
        t = c.get("time")
        if t is None or t in seen:
            continue
        seen.add(t)
        out.append(c)
    out.sort(key=lambda c: c["time"])
    return out

def fetch_candles_range(symbol, tf, from_ts, to_ts):
    max_chunk = tf * 500
    chunks = []
    cur = from_ts
    while cur < to_ts:
        cur_to = min(cur + max_chunk, to_ts)
        params = {"symbol": symbol, "exchange": "MOEX",
                  "from": cur, "to": cur_to, "tf": tf}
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
            print(f"fetch err: {e}")
        cur = cur_to
        time.sleep(0.1)
    return dedupe_sort(chunks)

@app.route("/api/candles")
def api_candles():
    symbol = request.args.get("symbol", "SBER")
    try:
        tf = int(request.args.get("tf", 300))
    except ValueError:
        tf = 300
    now = int(time.time())
    days = CHART_DAYS.get(tf, 30)
    return jsonify(fetch_candles_range(symbol, tf, now - days * 86400, now))

# ===== АВТОРИЗАЦИЯ: refresh -> JWT =====
WS_INFO = {"connected": False, "messages": 0, "errors": [], "token_type": "none",
           "auth_attempts": [], "sub_errors": [], "last_messages": []}

def get_jwt():
    attempts = []
    candidates = [
        ("POST /auth/authorize json",  "https://api.alor.ru/auth/authorize", "json"),
        ("POST /auth/authorize param", "https://api.alor.ru/auth/authorize", "param"),
        ("POST /authorize json",       "https://api.alor.ru/authorize", "json"),
        ("POST /authorize param",      "https://api.alor.ru/authorize", "param"),
        ("POST /auth/refresh json",    "https://api.alor.ru/auth/refresh", "json"),
    ]
    for name, url, mode in candidates:
        try:
            if mode == "json":
                r = requests.post(url, json={"token": TOKEN_ALOR}, timeout=10)
            else:
                r = requests.post(url, params={"token": TOKEN_ALOR}, timeout=10)
            attempts.append({"m": name, "s": r.status_code})
            if r.status_code == 200:
                tok = r.json().get("token") or r.json().get("accessToken")
                if tok:
                    WS_INFO["auth_attempts"] = attempts
                    return tok
        except Exception as e:
            attempts.append({"m": name, "e": str(e)[:60]})
    WS_INFO["auth_attempts"] = attempts
    return None

# ===== ДЕЛЬТА ЧЕРЕЗ WEBSOCKET =====
DELTA_LOCK = threading.Lock()
DELTA_STATE = {}
GUID2SYM = {}
CURRENT_WS = None

def new_state():
    return {"seen": set(), "last_count": 0, "sample": None,
            "buckets": {tf: {} for tf in TFS}}

def norm_trade(tr):
    s = str(tr.get("side", "")).lower()
    if s in ("b", "buy"):
        sign = 1
    elif s in ("s", "sell"):
        sign = -1
    else:
        return None
    ts = tr.get("timestamp") or tr.get("ts") or tr.get("time")
    if ts is None or isinstance(ts, str):
        return None
    try:
        ts = int(ts)
        qty = float(tr.get("qty") or tr.get("volume") or tr.get("q") or 0)
    except (ValueError, TypeError):
        return None
    if ts > 10 ** 12:
        ts = ts // 1000
    return sign, ts, qty

def ingest_trade(symbol, tr):
    nt = norm_trade(tr)
    if nt is None:
        return
    sign, ts, qty = nt
    key = (tr.get("id"), ts)
    with DELTA_LOCK:
        st = DELTA_STATE.setdefault(symbol, new_state())
        if key in st["seen"]:
            return
        st["seen"].add(key)
        st["last_count"] += 1
        st["sample"] = tr
        for tf in TFS:
            b = ts // tf * tf
            st["buckets"][tf][b] = st["buckets"][tf].get(b, 0) + sign * qty
        if len(st["seen"]) > 300000:
            st["seen"].clear()
        for tf in TFS:
            bk = st["buckets"][tf]
            if len(bk) > 5000:
                cutoff = sorted(bk.keys())[-3000]
                st["buckets"][tf] = {k: v for k, v in bk.items() if k >= cutoff}

def ws_on_open(ws):
    global CURRENT_WS
    CURRENT_WS = ws
    WS_INFO["connected"] = True
    GUID2SYM.clear()
    token = WS_INFO.get("jwt") or TOKEN_ALOR
    for s in SYMBOLS:
        guid = str(uuid.uuid4())
        GUID2SYM[guid] = s
        ws.send(json.dumps({
            "opcode": "TradesGetAndSubscribe",
            "guid": guid,
            "token": token,
            "code": s,
            "exchange": "MOEX",
            "format": "Simple"
        }))

def ws_on_message(ws, message):
    WS_INFO["messages"] += 1
    WS_INFO["last_messages"] = (WS_INFO["last_messages"] + [message[:200]])[-5:]
    try:
        msg = json.loads(message)
    except Exception:
        return
    code = msg.get("httpCode")
    if code is not None and code != 200:
        WS_INFO["sub_errors"] = (WS_INFO["sub_errors"] + [message[:200]])[-5:]
        return
    guid = msg.get("guid")
    data = msg.get("data")
    symbol = GUID2SYM.get(guid)
    if not symbol or data is None:
        return
    items = data if isinstance(data, list) else [data]
    for tr in items:
        if isinstance(tr, dict):
            ingest_trade(symbol, tr)

def ws_on_error(ws, error):
    WS_INFO["connected"] = False
    WS_INFO["errors"] = (WS_INFO["errors"] + [str(error)[:80]])[-5:]

def ws_on_close(ws, code, msg):
    WS_INFO["connected"] = False

def ws_run():
    while True:
        jwt = get_jwt()
        if jwt:
            WS_INFO["jwt"] = jwt
            WS_INFO["token_type"] = "jwt"
        else:
            WS_INFO["jwt"] = None
            WS_INFO["token_type"] = "refresh-uuid"
        try:
            wsock = websocket.WebSocketApp(
                WS_URL,
                on_open=ws_on_open,
                on_message=ws_on_message,
                on_error=ws_on_error,
                on_close=ws_on_close)
            wsock.run_forever()
        except Exception as e:
            WS_INFO["errors"] = (WS_INFO["errors"] + [str(e)[:80]])[-5:]
        time.sleep(5)

def ws_watchdog():
    while True:
        time.sleep(25 * 60)
        jwt = get_jwt()
        if jwt:
            WS_INFO["jwt"] = jwt
        if CURRENT_WS:
            try:
                CURRENT_WS.close()
            except Exception:
                pass

with DELTA_LOCK:
    for s in SYMBOLS:
        DELTA_STATE.setdefault(s, new_state())
threading.Thread(target=ws_run, daemon=True).start()
threading.Thread(target=ws_watchdog, daemon=True).start()

@app.route("/api/delta")
def api_delta():
    symbol = request.args.get("symbol", "SBER")
    try:
        tf = int(request.args.get("tf", 300))
    except ValueError:
        tf = 300
    with DELTA_LOCK:
        st = DELTA_STATE.setdefault(symbol, new_state())
        buckets = dict(st["buckets"].get(tf, {}))
    return jsonify([{"time": k, "delta": v} for k, v in sorted(buckets.items())])

@app.route("/api/delta_debug")
def delta_debug():
    symbol = request.args.get("symbol", "SBER")
    try:
        tf = int(request.args.get("tf", 300))
    except ValueError:
        tf = 300
    with DELTA_LOCK:
        st = DELTA_STATE.get(symbol, {})
        buckets = st.get("buckets", {}).get(tf, {})
        return jsonify({
            "symbol": symbol, "tf": tf,
            "ws_connected": WS_INFO["connected"],
            "token_type": WS_INFO["token_type"],
            "auth_attempts": WS_INFO["auth_attempts"],
            "sub_errors": WS_INFO["sub_errors"],
            "ws_messages_total": WS_INFO["messages"],
            "trades_received": st.get("last_count", 0),
            "sample_trade": st.get("sample"),
            "delta_buckets_count": len(buckets),
            "last_3_delta_buckets": sorted(buckets.items())[-3:],
        })

# ===== БЭКТЕСТ =====
def strategy_breakout_volume(candles):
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
            "note": "сигнал " + datetime.fromtimestamp(c["time"], MSK).strftime("%d.%m %H:%M")
        })
    return trades

STRATEGY_FN = {"breakout_volume": strategy_breakout_volume}

def date_to_ts(date_str, end_of_day=False):
    dt = datetime.strptime(date_str, "%Y-%m-%d").replace(tzinfo=MSK)
    if end_of_day:
        dt = dt + timedelta(days=1) - timedelta(seconds=1)
    return int(dt.timestamp())

@app.route("/api/backtest", methods=["POST"])
def run_backtest():
    d = request.get_json(force=True)
    symbol = d.get("symbol", "SBER")
    strategy = d.get("strategy", "breakout_volume")
    tf = int(d.get("tf", 300))
    from_date = d.get("from_date")
    to_date = d.get("to_date")
    if strategy not in STRATEGY_FN:
        return jsonify({"error": "unknown strategy"}), 400
    if not from_date or not to_date:
        return jsonify({"error": "нужны даты периода"}), 400
    from_ts = date_to_ts(from_date)
    to_ts = min(date_to_ts(to_date, end_of_day=True), int(time.time()))
    if to_ts <= from_ts:
        return jsonify({"error": "некорректный период"}), 400
    candles = fetch_candles_range(symbol, tf, from_ts, to_ts)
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
    period_label = f"{from_date}..{to_date}"
    conn = get_db()
    conn.execute(
        "INSERT INTO backtest_runs (id, strategy, symbol, tf, period, started, total_trades, wins, losses, total_pnl, pf, winrate) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
        (run_id, strategy, symbol, tf, period_label,
         time.strftime("%Y-%m-%d %H:%M:%S"),
         len(trades), len(wins), len(losses), total, pf, wr))
    for t in trades:
        conn.execute(
            "INSERT INTO backtest_trades (run_id, strategy, symbol, tf, direction, entry_time, entry, stop, target, exit_time, exit_price, result_r, result_rub, note) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (run_id, strategy, symbol, tf, t["direction"],
             t["entry_time"], t["entry"], t["stop"], t["target"],
             t["exit_time"], t["exit_price"], t["result_r"],
             t["result_r"] * 1000, t["note"]))
    conn.commit()
    conn.close()
    return jsonify({
        "run_id": run_id, "trades": trades, "symbol": symbol, "tf": tf,
        "candles_loaded": len(candles),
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
      <div><small>С даты</small><input type="date" id="b_from"></div>
      <div><small>По дату</small><input type="date" id="b_to"></div>
      <button type="submit" class="run">▶ Запустить</button>
    </form>
    <small id="bt_status" style="display:block;margin-top:8px;"></small>
  </div>
  <div class="card" id="btResultCard" style="display:none">
    <h3>📈 Результаты бэктеста</h3>
    <div class="bt-stat" id="bt_stats"></div>
    <div style="margin-top:10px;"><button class="run" onclick="showOnChart()">📊 Показать сделки на графике</button></div>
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
let backtestTrades = [], backtestMeta = null;

const sel = document.getElementById("symbol");
const bsel = document.getElementById("b_symbol");
SYMBOLS.forEach(s => { sel.appendChild(new Option(s, s)); bsel.appendChild(new Option(s, s)); });
sel.onchange = () => { curSymbol = sel.value; loadChart(); };

// даты по умолчанию для бэктеста: сегодня и -180 дней
(function(){
  const now = new Date();
  const past = new Date(now.getTime() - 180*86400000);
  document.getElementById("b_to").value = now.toISOString().slice(0,10);
  document.getElementById("b_from").value = past.toISOString().slice(0,10);
})();

function setTfButtons(tf) {
  document.querySelectorAll("#tfs button").forEach(x => {
    x.classList.toggle("active2", parseInt(x.dataset.tf) === tf);
  });
}
document.querySelectorAll("#tfs button").forEach(b => b.onclick = () => {
  setTfButtons(parseInt(b.dataset.tf));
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

function showOnChart() {
  if (backtestMeta) {
    curSymbol = backtestMeta.symbol;
    sel.value = curSymbol;
    curTf = backtestMeta.tf;
    setTfButtons(curTf);
  }
  switchTab("chart");
}

// уникальные подписи: дата + время (иначе бары разных дней склеиваются)
function fmtTsForTf(ts, tf) {
  const d = new Date(ts * 1000), p = n => n < 10 ? "0" + n : n;
  const dd = p(d.getDate()), mm = p(d.getMonth() + 1), yy = String(d.getFullYear()).slice(2);
  const hh = p(d.getHours()), mi = p(d.getMinutes());
  if (tf === 86400) return dd + "." + mm + "." + yy;
  if (tf === 14400 || tf === 3600) return dd + "." + mm + " " + hh + ":00";
  return dd + "." + mm + " " + hh + ":" + mi;
}

async function loadChart() {
  const info = document.getElementById("info");
  info.textContent = "Загрузка...";
  try {
    const [resC, resD] = await Promise.all([
      fetch("/api/candles?symbol=" + curSymbol + "&tf=" + curTf),
      fetch("/api/delta?symbol=" + curSymbol + "&tf=" + curTf)
    ]);
    if (!resC.ok) { info.textContent = "Ошибка: " + resC.status; return; }
    const data = await resC.json();
    let deltaList = [];
    if (resD.ok) deltaList = await resD.json();
    if (!Array.isArray(data) || data.length === 0) { info.textContent = "Нет данных"; return; }

    const labels = data.map(c => fmtTsForTf(c.time, curTf));
    const deltaMap = {};
    deltaList.forEach(d => { deltaMap[d.time] = d.delta; });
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
    const deltaY = data.map(c => deltaMap[c.time] !== undefined ? deltaMap[c.time] : null);
    const delta = {
      x: labels, y: deltaY, type: "bar",
      marker: { color: deltaY.map(v => v === null ? "#21262d" : (v >= 0 ? "rgba(38,166,154,0.9)" : "rgba(239,83,80,0.9)")) },
      xaxis: "x", yaxis: "y3", hoverinfo: "y", name: "Дельта"
    };

    const traces = [price, vol, delta];
    let btNote = "";

    // маркеры сделок бэктеста (только если инструмент/ТФ совпадают)
    if (backtestTrades.length > 0 && backtestMeta &&
        backtestMeta.symbol === curSymbol && backtestMeta.tf === curTf) {
      const time2idx = {};
      data.forEach((c, i) => { time2idx[c.time] = i; });
      const longs = backtestTrades.filter(t => t.direction === "long" && time2idx[t.entry_time] !== undefined);
      const shorts = backtestTrades.filter(t => t.direction === "short" && time2idx[t.entry_time] !== undefined);
      if (longs.length > 0) traces.push({
        type: "scatter", mode: "markers",
        x: longs.map(t => labels[time2idx[t.entry_time]]),
        y: longs.map(t => t.entry),
        marker: { symbol: "triangle-up", size: 14, color: up, line: { color: "#fff", width: 1 } },
        name: "Лонг вход", hoverinfo: "text",
        text: longs.map(t => "🟢 Лонг вход " + t.entry + "<br>стоп " + t.stop + " / цель " + t.target + "<br>" + t.note)
      });
      if (shorts.length > 0) traces.push({
        type: "scatter", mode: "markers",
        x: shorts.map(t => labels[time2idx[t.entry_time]]),
        y: shorts.map(t => t.entry),
        marker: { symbol: "triangle-down", size: 14, color: dn, line: { color: "#fff", width: 1 } },
        name: "Шорт вход", hoverinfo: "text",
        text: shorts.map(t => "🔴 Шорт вход " + t.entry + "<br>стоп " + t.stop + " / цель " + t.target + "<br>" + t.note)
      });
      const exits = backtestTrades.filter(t => time2idx[t.exit_time] !== undefined);
      if (exits.length > 0) traces.push({
        type: "scatter", mode: "markers",
        x: exits.map(t => labels[time2idx[t.exit_time]]),
        y: exits.map(t => t.exit_price),
        marker: { symbol: "x", size: 12,
                  color: exits.map(t => t.result_r > 0 ? up : dn),
                  line: { color: "#fff", width: 1 } },
        name: "Выход", hoverinfo: "text",
        text: exits.map(t => "✕ Выход " + t.exit_price + " (" + (t.result_r > 0 ? "+" : "") + t.result_r + "R)")
      });
      btNote = " | Бэктест: " + backtestTrades.length + " сделок";
    }

    const layout = {
      paper_bgcolor: "#0d1117", plot_bgcolor: "#0d1117",
      font: { color: "#9aa4b2" },
      margin: { l: 45, r: 60, t: 15, b: 30 },
      showlegend: backtestTrades.length > 0,
      legend: { orientation: "h", y: 1.02, x: 0 },
      hovermode: "x unified", dragmode: "pan",
      xaxis: {
        type: "category", anchor: "y3", tickangle: 0,
        gridcolor: "#1f2937", tickfont: { size: 10 },
        rangeslider: { visible: false },
        showspikes: true, spikemode: "toaxis", spikesnap: "cursor",
        spikedash: "dot", spikecolor: "#58a6ff", spikethickness: 1
      },
      yaxis: {
        domain: [0.42, 1], anchor: "x",
        gridcolor: "#1f2937", side: "right", tickfont: { size: 11 },
        showspikes: true, spikemode: "toaxis", spikesnap: "cursor",
        spikedash: "dot", spikecolor: "#58a6ff", spikethickness: 1
      },
      yaxis4: { overlaying: "y", side: "left", showgrid: false, tickfont: { size: 11 } },
      yaxis2: { domain: [0.24, 0.38], anchor: "x", gridcolor: "#1f2937", tickfont: { size: 9 }, side: "left" },
      yaxis3: { domain: [0, 0.18], anchor: "x", gridcolor: "#1f2937", zeroline: true, zerolinecolor: "#30363d", tickfont: { size: 9 }, side: "left" }
    };

    Plotly.react("chart", traces, layout,
      { responsive: true, displayModeBar: false, scrollZoom: true, doubleClick: "reset" });

    const last = data[data.length - 1];
    const prev = data[data.length - 2] || last;
    const chg = ((last.close - prev.close) / prev.close * 100).toFixed(2);
    const curDelta = deltaMap[last.time] !== undefined ? deltaMap[last.time] : null;
    let dText = curDelta === null ? "Δ: накапливается" : "Δ: " + (curDelta >= 0 ? "+" : "") + curDelta;
    info.textContent = curSymbol + ": " + last.close + " (" + chg + "%) | " + dText + btNote;
  } catch (e) { info.textContent = "Ошибка: " + e; }
}

// ===== БЭКТЕСТ UI =====
document.getElementById("btForm").onsubmit = async (e) => {
  e.preventDefault();
  const st = document.getElementById("bt_status");
  st.style.display = "block";
  st.textContent = "⏳ Загружаем историю и считаем сделки... (для длинных периодов до 1-2 минут)";
  try {
    const res = await fetch("/api/backtest", {
      method: "POST",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify({
        strategy: document.getElementById("b_strategy").value,
        symbol: document.getElementById("b_symbol").value,
        tf: parseInt(document.getElementById("b_tf").value),
        from_date: document.getElementById("b_from").value,
        to_date: document.getElementById("b_to").value
      })
    });
    if (!res.ok) {
      const err = await res.json().catch(() => ({}));
      st.textContent = "❌ Ошибка: " + (err.error || res.status);
      return;
    }
    const data = await res.json();
    backtestTrades = data.trades;
    backtestMeta = { symbol: data.symbol, tf: data.tf };
    renderBtResult(data);
    st.textContent = "✅ Готово! Сделок: " + data.stats.total + ". Нажми «📊 Показать сделки на графике».";
    loadBtHistory();
    showOnChart();
  } catch (err) {
    st.textContent = "❌ " + err;
  }
};

function renderBtResult(data) {
  document.getElementById("btResultCard").style.display = "";
  const s = data.stats;
  document.getElementById("bt_stats").innerHTML =
    "<span>Сделок: <b>" + s.total + "</b></span>" +
    "<span>Winrate: <b>" + s.winrate + "%</b></span>" +
    "<span>Profit Factor: <b>" + (s.pf !== null ? s.pf : "—") + "</b></span>" +
    "<span>ΣR: <b class='" + (s.total_r >= 0 ? "win" : "loss") + "'>" +
      (s.total_r >= 0 ? "+" : "") + s.total_r + "</b></span>" +
    "<span>Баров загружено: <b>" + data.candles_loaded + "</b></span>";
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

// ===== ЖУРНАЛ =====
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
