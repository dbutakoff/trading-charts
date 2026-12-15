import os
import time
import json
import uuid
import sqlite3
import threading
import requests
import websocket
from flask import Flask, request, jsonify

app = Flask(__name__)

TOKEN_ALOR = os.getenv("TOKEN_ALOR", "74085c60-d875-405f-a0cd-dd8c8961337a")
BASE_URL = "https://api.alor.ru/md/history"
WS_URL = "wss://api.alor.ru/ws"
AUTH_URL = "https://api.alor.ru/auth/refresh"
HEADERS = {"Authorization": f"Bearer {TOKEN_ALOR}"}
TFS = [60, 300, 3600, 14400, 86400]
SYMBOLS = ["SBER", "GAZP", "VTBR", "BRF7", "RIZ6", "GDZ6", "MXZ6", "NGZ6"]

# ===== БАЗА СДЕЛОК =====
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
    conn.commit()
    return conn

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
@app.route("/api/candles")
def api_candles():
    symbol = request.args.get("symbol", "SBER")
    try:
        tf = int(request.args.get("tf", 300))
    except ValueError:
        tf = 300
    now = int(time.time())
    params = {"symbol": symbol, "exchange": "MOEX",
              "from": now - tf * 500, "to": now, "tf": tf}
    try:
        r = requests.get(BASE_URL, headers=HEADERS, params=params, timeout=10)
        if r.status_code != 200:
            time.sleep(1)
            r = requests.get(BASE_URL, headers=HEADERS, params=params, timeout=10)
        if r.status_code != 200:
            return jsonify({"error": r.status_code}), 502
        return jsonify(r.json().get("history", []))
    except Exception as e:
        return jsonify({"error": str(e)}), 500

# ===== ДЕЛЬТА ЧЕРЕЗ WEBSOCKET =====
DELTA_LOCK = threading.Lock()
DELTA_STATE = {}
GUID2SYM = {}
WS_INFO = {"connected": False, "last_event": 0, "messages": 0, "errors": [],
           "token_type": "uuid", "auth_attempts": [], "last_messages": [],
           "sub_errors": []}
CURRENT_WS = None

def new_state():
    return {"seen": set(), "last_count": 0, "sample": None,
            "buckets": {tf: {} for tf in TFS}}

def get_jwt():
    """Пробуем 4 способа обмена токена на JWT, первый успешный запоминаем."""
    attempts = []
    candidates = [
        ("GET_params",  "GET",  {"params": {"token": TOKEN_ALOR}}),
        ("POST_json",   "POST", {"json": {"token": TOKEN_ALOR}}),
        ("POST_params", "POST", {"params": {"token": TOKEN_ALOR}}),
        ("GET_header",  "GET",  {"headers": {"Authorization": f"Bearer {TOKEN_ALOR}"}}),
    ]
    for name, method, kw in candidates:
        try:
            r = requests.request(method, AUTH_URL, timeout=10, **kw)
            attempts.append({"m": name, "s": r.status_code})
            if r.status_code == 200:
                tok = r.json().get("token")
                if tok:
                    WS_INFO["auth_attempts"] = attempts
                    return tok
        except Exception as e:
            attempts.append({"m": name, "e": str(e)[:80]})
    WS_INFO["auth_attempts"] = attempts
    return None

def parse_side(tr):
    s = str(tr.get("side", "")).lower()
    if s in ("b", "buy"):
        return 1
    if s in ("s", "sell"):
        return -1
    return None

def norm_trade(tr):
    sign = parse_side(tr)
    if sign is None:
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
    WS_INFO["last_event"] = time.time()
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
    WS_INFO["last_event"] = time.time()
    WS_INFO["last_messages"] = (WS_INFO["last_messages"] + [message[:300]])[-5:]
    try:
        msg = json.loads(message)
    except Exception:
        return
    code = msg.get("httpCode")
    if code is not None and code != 200:
        WS_INFO["sub_errors"] = (WS_INFO["sub_errors"] + [message[:300]])[-5:]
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
    WS_INFO["errors"] = (WS_INFO["errors"] + [str(error)])[-5:]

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
            WS_INFO["token_type"] = "uuid"
        try:
            wsock = websocket.WebSocketApp(
                WS_URL,
                on_open=ws_on_open,
                on_message=ws_on_message,
                on_error=ws_on_error,
                on_close=ws_on_close)
            wsock.run_forever()
        except Exception as e:
            WS_INFO["errors"] = (WS_INFO["errors"] + [str(e)])[-5:]
        time.sleep(3)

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
            "symbol": symbol,
            "tf": tf,
            "ws_connected": WS_INFO["connected"],
            "token_type": WS_INFO["token_type"],
            "auth_attempts": WS_INFO["auth_attempts"],
            "sub_errors": WS_INFO["sub_errors"],
            "last_messages": WS_INFO["last_messages"],
            "ws_messages_total": WS_INFO["messages"],
            "ws_last_errors": WS_INFO["errors"],
            "trades_received": st.get("last_count", 0),
            "sample_trade_from_alor": st.get("sample"),
            "delta_buckets_count": len(buckets),
            "last_3_delta_buckets": sorted(buckets.items())[-3:],
        })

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
  nav { display:flex; gap:6px; padding:8px 14px; background:#0d1117; }
  nav button { background:#21262d; color:#e5e7eb; border:1px solid #30363d; border-radius:6px; padding:8px 18px; font-size:15px; cursor:pointer; }
  nav button.active { background:#1f6feb; border-color:#388bfd; }
  select, button, input { background:#21262d; color:#e5e7eb; border:1px solid #30363d; border-radius:6px; padding:7px 10px; font-size:14px; }
  button.active2 { background:#238636; border-color:#2ea043; }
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
</style>
</head>
<body>
<nav>
  <button id="tabChart" class="active">📊 График</button>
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

<div id="tradesWrap" class="wrap" style="display:none">
  <div class="card">
    <h3>📊 Статистика</h3>
    <div class="stats" id="stats"></div>
  </div>
  <div class="card">
    <h3>📒 Журнал сделок (заполняет агент автоматически)</h3>
    <table id="tradesTable">
      <thead><tr><th>Дата</th><th>Инстр.</th><th>Напр.</th><th>Вход</th><th>Стоп</th><th>Цель</th><th>Лоты</th><th>R:R</th><th>Риск ₽</th><th>Результат</th><th></th></tr></thead>
      <tbody></tbody>
    </table>
  </div>
  <div class="card">
    <h3>🧮 Калькулятор позиции</h3>
    <form class="row" id="calcForm">
      <div><small>Депозит ₽</small><input id="c_dep" type="number" value="100000"></div>
      <div><small>Риск %</small><input id="c_risk" type="number" step="any" value="1"></div>
      <div><small>Стоп в пунктах</small><input id="c_stop" type="number" step="any" value="5"></div>
      <div><small>Руб/пункт за лот</small><input id="c_pv" type="number" step="any" value="10"></div>
      <button type="submit">Рассчитать</button>
    </form>
    <p id="calcResult" style="font-size:15px;"></p>
  </div>
</div>

<script>
const SYMBOLS = ["SBER","GAZP","VTBR","BRF7","RIZ6","GDZ6","MXZ6","NGZ6"];
let curSymbol = "SBER", curTf = 300, curType = "ohlc", chartVisible = true;

const sel = document.getElementById("symbol");
SYMBOLS.forEach(s => { sel.appendChild(new Option(s, s)); });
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

document.getElementById("tabChart").onclick = () => switchTab(true);
document.getElementById("tabTrades").onclick = () => switchTab(false);
function switchTab(toChart) {
  chartVisible = toChart;
  document.getElementById("tabChart").classList.toggle("active", toChart);
  document.getElementById("tabTrades").classList.toggle("active", !toChart);
  document.getElementById("chartWrap").style.display = toChart ? "" : "none";
  document.getElementById("chartControls").style.display = toChart ? "" : "none";
  document.getElementById("tradesWrap").style.display = toChart ? "none" : "";
  if (toChart) loadChart(); else loadTrades();
}

function fmtTs(ts) {
  const d = new Date(ts * 1000), p = n => n < 10 ? "0" + n : n;
  return p(d.getDate()) + "." + p(d.getMonth() + 1) + " " + p(d.getHours()) + ":" + p(d.getMinutes());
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

    const labels = data.map(c => fmtTs(c.time));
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

    const layout = {
      paper_bgcolor: "#0d1117", plot_bgcolor: "#0d1117",
      font: { color: "#9aa4b2" },
      margin: { l: 45, r: 60, t: 15, b: 30 },
      showlegend: false, hovermode: "x unified", dragmode: "pan",
      xaxis: { type: "category", anchor: "y3", tickangle: 0, gridcolor: "#1f2937", tickfont: { size: 10 }, rangeslider: { visible: false } },
      yaxis:  { domain: [0.42, 1],    anchor: "x", gridcolor: "#1f2937", side: "right", tickfont: { size: 11 } },
      yaxis4: { overlaying: "y", side: "left", showgrid: false, tickfont: { size: 11 } },
      yaxis2: { domain: [0.24, 0.38], anchor: "x", gridcolor: "#1f2937", tickfont: { size: 9 }, side: "left" },
      yaxis3: { domain: [0, 0.18],    anchor: "x", gridcolor: "#1f2937", zeroline: true, zerolinecolor: "#30363d", tickfont: { size: 9 }, side: "left" }
    };
    Plotly.react("chart", [price, vol, delta], layout,
      { responsive: true, displayModeBar: false, scrollZoom: true, doubleClick: "reset" });

    const last = data[data.length - 1];
    const prev = data[data.length - 2] || last;
    const chg = ((last.close - prev.close) / prev.close * 100).toFixed(2);
    const curDelta = deltaMap[last.time] !== undefined ? deltaMap[last.time] : null;
    let dText = curDelta === null ? "Δ: накапливается" : "Δ бара: " + (curDelta >= 0 ? "+" : "") + curDelta;
    info.textContent = curSymbol + ": " + last.close + " (" + chg + "%) | " + dText;
  } catch (e) { info.textContent = "Ошибка: " + e; }
}

// ===== СДЕЛКИ =====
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
    tbody.innerHTML = '<tr><td colspan="11" style="text-align:center;color:#8b949e">Пока пусто. Сделки появятся после запуска паттерн-движка агента.</td></tr>';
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
      '<td><button onclick="delTrade(' + t.id + ')">✕</button></td>';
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

async function delTrade(id) {
  if (!confirm("Удалить сделку?")) return;
  await fetch("/api/trades/" + id, { method: "DELETE" });
  loadTrades();
}

document.getElementById("calcForm").onsubmit = (e) => {
  e.preventDefault();
  const dep = parseFloat(document.getElementById("c_dep").value);
  const risk = parseFloat(document.getElementById("c_risk").value);
  const stop = parseFloat(document.getElementById("c_stop").value);
  const pv = parseFloat(document.getElementById("c_pv").value);
  const riskRub = dep * risk / 100;
  const lots = Math.floor(riskRub / (stop * pv));
  document.getElementById("calcResult").innerHTML =
    "Риск на сделку: <b>" + riskRub.toFixed(0) + " ₽</b> → можно поставить <b style='color:#58a6ff'>" +
    lots + " лот(ов)</b> (риск " + (stop * pv).toFixed(0) + " ₽ на лот)";
};

loadChart();
setInterval(() => { if (chartVisible && document.getElementById("auto").checked) loadChart(); }, 30000);
</script>
</body>
</html>"""


@app.route("/")
def index():
    return APP_HTML


if __name__ == "__main__":
    port = int(os.getenv("PORT", 8080))
    app.run(host="0.0.0.0", port=port, threaded=True)
