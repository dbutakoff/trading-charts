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
VERSION = "trainer-v8"

def _load_token():
    t = os.getenv("TOKEN_ALOR", "").strip()
    if t: return t
    try:
        with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "alor_token.txt"), "r", encoding="utf-8") as f:
            t = f.read().strip()
            if t: return t
    except Exception: pass
    return ""

TOKEN_ALOR = _load_token()
BASE_URL = "https://api.alor.ru/md/history"
WS_URL = "wss://api.alor.ru/ws"
HEADERS = {"Authorization": f"Bearer {TOKEN_ALOR}"}
TFS = [60, 300, 3600, 14400, 86400]
TF_NAMES = {60: "1м", 300: "5м", 3600: "1ч", 14400: "4ч", 86400: "1д"}
CANDIDATE_SYMBOLS = ["RIH7", "MXH7", "BRF7", "NGZ6", "GDH7", "SVH7", "SRH7"]
BOARD = {s: "RFUD" for s in CANDIDATE_SYMBOLS}
HIST_FAMILIES = ["RI", "MX", "BR", "NG", "GD", "SV", "SR"]
HIST_MONTHS = ["H5", "M5", "U5", "Z5", "H6", "M6", "U6", "Z6", "H7"]
HISTORY_SYMBOLS = {f: [f + m for m in HIST_MONTHS] for f in HIST_FAMILIES}
MSK = timezone(timedelta(hours=3))
CHART_DAYS = {60: 2, 300: 10, 3600: 30, 14400: 180, 86400: 365}
MAX_TRAIN_BARS = 30000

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
    conn.execute("""CREATE TABLE IF NOT EXISTS delta_bars (
        symbol TEXT, tf INTEGER, time INTEGER, delta REAL,
        PRIMARY KEY (symbol, tf, time))""")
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
    cur = conn.execute(
        "INSERT INTO trades (ts, symbol, direction, entry, stop, target, lots, point_value, note, status) VALUES (?,?,?,?,?,?,?,?,?,'open')",
        (time.strftime("%Y-%m-%d %H:%M"), d.get("symbol"), d.get("direction"),
         float(d.get("entry")), float(d.get("stop")), float(d.get("target")),
         float(d.get("lots", 1)), float(d.get("point_value", 10)), d.get("note", "")))
    conn.commit()
    tid = cur.lastrowid
    conn.close()
    return jsonify({"ok": True, "id": tid})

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

def dedupe_sort(candles):
    seen = set(); out = []
    for c in candles:
        t = c.get("time")
        if t is None or t in seen: continue
        seen.add(t); out.append(c)
    out.sort(key=lambda c: c["time"])
    return out

def fetch_candles_range(symbol, tf, from_ts, to_ts):
    max_chunk = tf * 500
    chunks = []; cur = from_ts
    while cur < to_ts:
        cur_to = min(cur + max_chunk, to_ts)
        params = {"symbol": symbol, "exchange": "MOEX", "from": cur, "to": cur_to, "tf": tf}
        try:
            r = requests.get(BASE_URL, headers=HEADERS, params=params, timeout=15)
            if r.status_code != 200:
                time.sleep(1)
                r = requests.get(BASE_URL, headers=HEADERS, params=params, timeout=15)
            if r.status_code == 200:
                h = r.json().get("history", [])
                if h: chunks.extend(h)
        except Exception as e:
            print("fetch err:", e)
        cur = cur_to
        time.sleep(0.05)
    return dedupe_sort(chunks)

def validate_symbols():
    active = []
    now = int(time.time())
    for s in CANDIDATE_SYMBOLS:
        try:
            h = fetch_candles_range(s, 300, now - 3 * 86400, now)
            if h: active.append(s)
            else: print("SKIP invalid symbol:", s)
        except Exception:
            print("SKIP invalid symbol:", s)
    return active or ["RIH7"]

ACTIVE_SYMBOLS = validate_symbols()
print("=== TERMINAL", VERSION, "| ACTIVE:", ACTIVE_SYMBOLS, "===")

DELTA_LOCK = threading.Lock()
DELTA_STATE = {}
GUID_META = {}
CURRENT_WS = None
WS_CANDLES = {s: {tf: {} for tf in TFS} for s in CANDIDATE_SYMBOLS}
FOCUS = {"symbol": ACTIVE_SYMBOLS[0], "tf": 300}
WS_INFO = {"connected": False, "messages": 0, "errors": [], "token_type": "none",
           "auth_attempts": [], "sub_errors": [], "last_messages": [],
           "candles_received": 0, "trades_received": 0, "candles_refresh_ts": 0,
           "candles_raw": "", "candles_raw_count": 0, "delta_saved": 0}

def get_jwt():
    attempts = []
    for name, url, mode in [
        ("POST oauth/refresh json", "https://oauth.alor.ru/refresh", "json"),
        ("POST oauth/refresh param", "https://oauth.alor.ru/refresh", "param")]:
        try:
            if mode == "json":
                r = requests.post(url, json={"token": TOKEN_ALOR}, timeout=10)
            else:
                r = requests.post(url, params={"token": TOKEN_ALOR}, timeout=10)
            attempts.append({"m": name, "s": r.status_code})
            if r.status_code == 200:
                data = r.json()
                tok = data.get("AccessToken") or data.get("accessToken") or data.get("token")
                if tok:
                    WS_INFO["auth_attempts"] = attempts
                    return tok
        except Exception as e:
            attempts.append({"m": name, "e": str(e)[:60]})
    WS_INFO["auth_attempts"] = attempts
    return None

def new_state():
    return {"seen": set(), "last_count": 0, "sample": None, "buckets": {tf: {} for tf in TFS}}

def norm_trade(tr):
    s = str(tr.get("side", "")).lower()
    if s in ("b", "buy"): sign = 1
    elif s in ("s", "sell"): sign = -1
    else: return None
    ts = tr.get("timestamp") or tr.get("ts") or tr.get("time")
    if ts is None or isinstance(ts, str): return None
    try:
        ts = int(ts); qty = float(tr.get("qty") or tr.get("volume") or tr.get("q") or 0)
    except (ValueError, TypeError): return None
    if ts > 10 ** 12: ts //= 1000
    return sign, ts, qty

def ingest_trade(symbol, tr):
    nt = norm_trade(tr)
    if nt is None: return
    sign, ts, qty = nt
    key = (tr.get("id"), ts)
    with DELTA_LOCK:
        st = DELTA_STATE.setdefault(symbol, new_state())
        if key in st["seen"]: return
        st["seen"].add(key); st["last_count"] += 1; st["sample"] = tr
        WS_INFO["trades_received"] += 1
        for tf in TFS:
            b = ts // tf * tf
            st["buckets"][tf][b] = st["buckets"][tf].get(b, 0) + sign * qty
        if len(st["seen"]) > 300000: st["seen"].clear()
        for tf in TFS:
            bk = st["buckets"][tf]
            if len(bk) > 5000:
                cutoff = sorted(bk.keys())[-3000]
                st["buckets"][tf] = {k: v for k, v in bk.items() if k >= cutoff}

def ingest_candle(symbol, tf, bar):
    try:
        t = int(bar["time"])
        o = float(bar["open"]); h = float(bar["high"])
        l = float(bar["low"]);  c = float(bar["close"])
        v = float(bar.get("volume", 0))
    except (KeyError, ValueError, TypeError):
        return
    with DELTA_LOCK:
        if symbol not in WS_CANDLES: return
        WS_CANDLES[symbol][tf][t] = {"time": t, "open": o, "high": h, "low": l, "close": c, "volume": v}
        WS_INFO["candles_received"] += 1
        if len(WS_CANDLES[symbol][tf]) > 6000:
            cutoff = sorted(WS_CANDLES[symbol][tf].keys())[-4000]
            WS_CANDLES[symbol][tf] = {k: v for k, v in WS_CANDLES[symbol][tf].items() if k >= cutoff}

def ws_on_open(ws):
    global CURRENT_WS
    CURRENT_WS = ws
    WS_INFO["connected"] = True
    GUID_META.clear()
    token = WS_INFO.get("jwt") or TOKEN_ALOR
    for s in ACTIVE_SYMBOLS:
        g = str(uuid.uuid4()); GUID_META[g] = {"symbol": s, "tf": None}
        ws.send(json.dumps({"opcode": "AllTradesGetAndSubscribe", "guid": g, "token": token,
                            "code": s, "exchange": "MOEX",
                            "instrumentGroup": BOARD.get(s, "RFUD"), "format": "Simple"}))

def ws_on_message(ws, message):
    WS_INFO["messages"] += 1
    WS_INFO["last_messages"] = (WS_INFO["last_messages"] + [message[:200]])[-5:]
    try: msg = json.loads(message)
    except Exception: return
    code = msg.get("httpCode")
    if code is not None and code != 200:
        WS_INFO["sub_errors"] = (WS_INFO["sub_errors"] + [message[:200]])[-5:]
        return
    meta = GUID_META.get(msg.get("guid"))
    data = msg.get("data")
    if not meta or data is None: return
    items = data if isinstance(data, list) else [data]
    for it in items:
        if isinstance(it, dict): ingest_trade(meta["symbol"], it)

def ws_on_error(ws, error):
    WS_INFO["connected"] = False
    WS_INFO["errors"] = (WS_INFO["errors"] + [str(error)[:80]])[-5:]

def ws_on_close(ws, code, msg):
    WS_INFO["connected"] = False

def ws_run():
    while True:
        jwt = get_jwt()
        if jwt:
            WS_INFO["jwt"] = jwt; WS_INFO["token_type"] = "jwt"
        else:
            WS_INFO["jwt"] = None; WS_INFO["token_type"] = "refresh-uuid"
        try:
            w = websocket.WebSocketApp(WS_URL, on_open=ws_on_open, on_message=ws_on_message,
                                       on_error=ws_on_error, on_close=ws_on_close)
            w.run_forever(ping_interval=30, ping_timeout=15)
        except Exception as e:
            WS_INFO["errors"] = (WS_INFO["errors"] + [str(e)[:80]])[-5:]
        time.sleep(5)

def ws_watchdog():
    while True:
        time.sleep(25 * 60)
        jwt = get_jwt()
        if jwt: WS_INFO["jwt"] = jwt
        if CURRENT_WS:
            try: CURRENT_WS.close()
            except Exception: pass

def refresh_candles_once():
    token = WS_INFO.get("jwt") or get_jwt()
    if not token: return
    s = FOCUS["symbol"]; tf = FOCUS["tf"]
    g = str(uuid.uuid4())
    def on_open(ws):
        ws.send(json.dumps({"opcode": "CandlesGetAndSubscribe", "guid": g, "token": token,
                            "code": s, "exchange": "MOEX",
                            "instrumentGroup": BOARD.get(s, "RFUD"), "tf": tf, "format": "Simple"}))
    def on_msg(ws, m):
        WS_INFO["candles_raw_count"] += 1
        WS_INFO["candles_raw"] = m[:200]
        try: msg = json.loads(m)
        except Exception: return
        if msg.get("httpCode") not in (None, 200): return
        if msg.get("guid") != g: return
        data = msg.get("data")
        if data is None: return
        items = data if isinstance(data, list) else [data]
        for it in items:
            if isinstance(it, dict) and "open" in it:
                ingest_candle(s, tf, it)
    def on_err(ws, e):
        WS_INFO["candles_raw"] = "ERR:" + str(e)[:120]
    w = websocket.WebSocketApp(WS_URL, on_open=on_open, on_message=on_msg, on_error=on_err)
    timer = threading.Timer(4.0, lambda: w.close())
    timer.daemon = True
    timer.start()
    try: w.run_forever()
    except Exception: pass
    timer.cancel()
    WS_INFO["candles_refresh_ts"] = int(time.time())

def candles_refresher():
    while True:
        refresh_candles_once()
        time.sleep(5)

def delta_flusher():
    while True:
        time.sleep(60)
        try:
            with DELTA_LOCK:
                snap = {s: {tf: dict(list(st["buckets"][tf].items())[-400:])
                            for tf in TFS} for s, st in DELTA_STATE.items()}
            rows = []
            for s, tfs in snap.items():
                for tf, buckets in tfs.items():
                    for t, v in buckets.items():
                        rows.append((s, tf, t, v))
            if rows:
                conn = get_db()
                conn.executemany("INSERT OR REPLACE INTO delta_bars (symbol,tf,time,delta) VALUES (?,?,?,?)", rows)
                conn.commit(); conn.close()
                WS_INFO["delta_saved"] += len(rows)
        except Exception as e:
            print("delta flush err:", e)

with DELTA_LOCK:
    for s in ACTIVE_SYMBOLS: DELTA_STATE.setdefault(s, new_state())
threading.Thread(target=ws_run, daemon=True).start()
threading.Thread(target=ws_watchdog, daemon=True).start()
threading.Thread(target=candles_refresher, daemon=True).start()
threading.Thread(target=delta_flusher, daemon=True).start()

@app.route("/api/version")
def api_version():
    return jsonify({"version": VERSION, "active": ACTIVE_SYMBOLS, "focus": FOCUS})

@app.route("/api/meta")
def api_meta():
    return jsonify({"symbols": ACTIVE_SYMBOLS, "tf_names": TF_NAMES, "history_symbols": HISTORY_SYMBOLS})

@app.route("/api/focus", methods=["POST"])
def api_focus():
    d = request.get_json(force=True)
    s = d.get("symbol"); tf = d.get("tf")
    if s in ACTIVE_SYMBOLS: FOCUS["symbol"] = s
    try:
        tf = int(tf)
        if tf in TFS: FOCUS["tf"] = tf
    except (TypeError, ValueError): pass
    return jsonify({"ok": True, "focus": FOCUS})

@app.route("/api/candles")
def api_candles():
    symbol = request.args.get("symbol", ACTIVE_SYMBOLS[0])
    try: tf = int(request.args.get("tf", 300))
    except ValueError: tf = 300
    now = int(time.time())
    with DELTA_LOCK:
        ws_map = WS_CANDLES.get(symbol, {}).get(tf, {})
        if ws_map:
            last_t = max(ws_map.keys())
            if now - last_t < 3600:
                return jsonify(sorted(ws_map.values(), key=lambda c: c["time"]))
    days = CHART_DAYS.get(tf, 30)
    return jsonify(fetch_candles_range(symbol, tf, now - days * 86400, now))

@app.route("/api/history_candles")
def api_history_candles():
    symbol = request.args.get("symbol", "RIH6").strip().upper()
    try: tf = int(request.args.get("tf", 3600))
    except ValueError: tf = 3600
    try:
        from_ts = int(request.args.get("from", 0)); to_ts = int(request.args.get("to", 0))
    except ValueError:
        return jsonify({"error": "bad dates"}), 400
    if not from_ts or not to_ts or to_ts <= from_ts:
        return jsonify({"error": "bad range"}), 400
    est = (to_ts - from_ts) // tf
    if est > MAX_TRAIN_BARS:
        return jsonify({"error": "слишком много баров (~%d). Выбери крупнее ТФ или короче период (лимит %d)" % (est, MAX_TRAIN_BARS)}), 400
    candles = fetch_candles_range(symbol, tf, from_ts, to_ts)
    return jsonify({"symbol": symbol, "tf": tf, "count": len(candles), "candles": candles})

@app.route("/api/delta")
def api_delta():
    symbol = request.args.get("symbol", ACTIVE_SYMBOLS[0])
    try: tf = int(request.args.get("tf", 300))
    except ValueError: tf = 300
    with DELTA_LOCK:
        st = DELTA_STATE.setdefault(symbol, new_state())
        buckets = dict(st["buckets"].get(tf, {}))
    return jsonify([{"time": k, "delta": v} for k, v in sorted(buckets.items())])

@app.route("/api/delta_history")
def api_delta_history():
    symbol = request.args.get("symbol", "RIH6").strip().upper()
    try:
        tf = int(request.args.get("tf", 3600))
        from_ts = int(request.args.get("from", 0)); to_ts = int(request.args.get("to", 0))
    except ValueError:
        return jsonify([])
    out = {}
    try:
        conn = get_db()
        rows = conn.execute("SELECT time,delta FROM delta_bars WHERE symbol=? AND tf=? AND time BETWEEN ? AND ?",
                            (symbol, tf, from_ts, to_ts)).fetchall()
        conn.close()
        for r in rows: out[r["time"]] = r["delta"]
    except Exception: pass
    with DELTA_LOCK:
        live = DELTA_STATE.get(symbol, {}).get("buckets", {}).get(tf, {})
        for t, v in live.items():
            if from_ts <= t <= to_ts: out[t] = v
    return jsonify([{"time": k, "delta": v} for k, v in sorted(out.items())])

@app.route("/api/delta_debug")
def delta_debug():
    symbol = request.args.get("symbol", ACTIVE_SYMBOLS[0])
    try: tf = int(request.args.get("tf", 300))
    except ValueError: tf = 300
    with DELTA_LOCK:
        st = DELTA_STATE.get(symbol, {})
        buckets = st.get("buckets", {}).get(tf, {})
        ws_candles_count = len(WS_CANDLES.get(symbol, {}).get(tf, {}))
        return jsonify({"symbol": symbol, "tf": tf, "ws_connected": WS_INFO["connected"],
                        "token_type": WS_INFO["token_type"], "auth_attempts": WS_INFO["auth_attempts"],
                        "sub_errors": WS_INFO["sub_errors"], "ws_errors": WS_INFO["errors"],
                        "ws_messages_total": WS_INFO["messages"],
                        "trades_received": st.get("last_count", 0),
                        "candles_in_memory": ws_candles_count,
                        "candles_received": WS_INFO["candles_received"],
                        "candles_raw_count": WS_INFO["candles_raw_count"],
                        "candles_raw": WS_INFO["candles_raw"],
                        "delta_saved_rows": WS_INFO["delta_saved"],
                        "focus": FOCUS,
                        "sample_trade": st.get("sample"),
                        "delta_buckets_count": len(buckets),
                        "last_3_delta_buckets": sorted(buckets.items())[-3:]})

DEFAULT_PARAMS = {"mult": 2.0, "lookback": 20, "rr": 2.0, "stop_mode": "extreme",
                  "fixed_stop": 0.0, "breakeven": False, "session": False,
                  "direction": "both", "delta_confirm": False}

def strategy_breakout_volume(candles, p):
    trades = []
    lb = int(p.get("lookback", 20)); mult = float(p.get("mult", 2)); rr = float(p.get("rr", 2))
    stop_mode = p.get("stop_mode", "extreme"); fixed = float(p.get("fixed_stop", 0))
    be = bool(p.get("breakeven", False)); sess = bool(p.get("session", False))
    dirf = p.get("direction", "both")
    open_until = -1
    for i in range(lb + 1, len(candles) - 1):
        if i <= open_until: continue
        win = candles[i - lb:i]
        avg = sum(c["volume"] for c in win) / len(win)
        c = candles[i]
        if c["volume"] < avg * mult: continue
        if sess:
            hm = datetime.fromtimestamp(c["time"], MSK)
            mins = hm.hour * 60 + hm.minute
            if not (600 <= mins <= 1125): continue
        direction = "long" if c["close"] > c["open"] else "short"
        if dirf == "long" and direction != "long": continue
        if dirf == "short" and direction != "short": continue
        nxt = candles[i + 1]; entry = nxt["open"]
        if stop_mode == "fixed" and fixed > 0:
            stop = entry - fixed if direction == "long" else entry + fixed
        else:
            stop = c["low"] if direction == "long" else c["high"]
        risk = (entry - stop) if direction == "long" else (stop - entry)
        if risk <= 0: continue
        target = entry + risk * rr if direction == "long" else entry - risk * rr
        exit_price = None; exit_time = None; be_done = False; cur_stop = stop; j = i + 1
        for j in range(i + 1, min(i + 240, len(candles))):
            bar = candles[j]
            if direction == "long":
                if be and not be_done and bar["high"] >= entry + risk:
                    cur_stop = entry; be_done = True
                if bar["low"] <= cur_stop:
                    exit_price, exit_time = cur_stop, bar["time"]; break
                if bar["high"] >= target:
                    exit_price, exit_time = target, bar["time"]; break
            else:
                if be and not be_done and bar["low"] <= entry - risk:
                    cur_stop = entry; be_done = True
                if bar["high"] >= cur_stop:
                    exit_price, exit_time = cur_stop, bar["time"]; break
                if bar["low"] <= target:
                    exit_price, exit_time = target, bar["time"]; break
        if exit_price is None: continue
        open_until = j
        r_mult = (exit_price - entry) / risk if direction == "long" else (entry - exit_price) / risk
        trades.append({"entry_time": nxt["time"], "entry": entry, "stop": stop, "target": target,
                       "direction": direction, "exit_time": exit_time, "exit_price": exit_price,
                       "result_r": round(r_mult, 2),
                       "note": "сигнал " + datetime.fromtimestamp(c["time"], MSK).strftime("%d.%m %H:%M")})
    return trades

STRATEGY_FN = {"breakout_volume": strategy_breakout_volume}

def date_to_ts(date_str, end_of_day=False):
    dt = datetime.strptime(date_str, "%Y-%m-%d").replace(tzinfo=MSK)
    if end_of_day: dt = dt + timedelta(days=1) - timedelta(seconds=1)
    return int(dt.timestamp())

@app.route("/api/backtest", methods=["POST"])
def run_backtest():
    d = request.get_json(force=True)
    symbol = d.get("symbol", ACTIVE_SYMBOLS[0]); strategy = d.get("strategy", "breakout_volume")
    tf = int(d.get("tf", 300)); from_date = d.get("from_date"); to_date = d.get("to_date")
    p = dict(DEFAULT_PARAMS); p.update(d.get("params", {}))
    if strategy not in STRATEGY_FN: return jsonify({"error": "unknown strategy"}), 400
    if not from_date or not to_date: return jsonify({"error": "нужны даты периода"}), 400
    from_ts = date_to_ts(from_date); to_ts = min(date_to_ts(to_date, True), int(time.time()))
    if to_ts <= from_ts: return jsonify({"error": "некорректный период"}), 400
    candles = fetch_candles_range(symbol, tf, from_ts, to_ts)
    if len(candles) < 30: return jsonify({"error": "недостаточно данных", "got": len(candles)}), 400
    trades = STRATEGY_FN[strategy](candles, p)
    run_id = f"bt_{int(time.time())}_{symbol}_{tf}"
    wins = [t for t in trades if t["result_r"] > 0]; losses = [t for t in trades if t["result_r"] <= 0]
    total = sum(t["result_r"] for t in trades)
    pw = sum(t["result_r"] for t in wins); pl = abs(sum(t["result_r"] for t in losses))
    pf = pw / pl if pl > 0 else None
    wr = len(wins) / len(trades) * 100 if trades else 0
    conn = get_db()
    conn.execute("INSERT INTO backtest_runs (id,strategy,symbol,tf,period,started,total_trades,wins,losses,total_pnl,pf,winrate) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                 (run_id, strategy, symbol, tf, f"{from_date}..{to_date}", time.strftime("%Y-%m-%d %H:%M:%S"),
                  len(trades), len(wins), len(losses), total, pf, wr))
    for t in trades:
        conn.execute("INSERT INTO backtest_trades (run_id,strategy,symbol,tf,direction,entry_time,entry,stop,target,exit_time,exit_price,result_r,result_rub,note) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                     (run_id, strategy, symbol, tf, t["direction"], t["entry_time"], t["entry"], t["stop"],
                      t["target"], t["exit_time"], t["exit_price"], t["result_r"], t["result_r"] * 1000, t["note"]))
    conn.commit(); conn.close()
    return jsonify({"run_id": run_id, "trades": trades, "symbol": symbol, "tf": tf,
                    "candles_loaded": len(candles),
                    "stats": {"total": len(trades), "wins": len(wins), "losses": len(losses),
                              "winrate": round(wr, 1), "pf": round(pf, 2) if pf is not None else None,
                              "total_r": round(total, 2)}})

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
<title>MOEX Terminal | AI Trading Agent</title>
<script src="https://cdn.plot.ly/plotly-2.35.2.min.js"></script>
<style>
  :root{
    --bg:#ffffff; --panel:#ffffff; --line:#c9c9c9; --grid:#ececec; --ink:#000000; --muted:#5a5a5a;
    --chrome:#0b0b0d; --chrome2:#17171a; --chrome-line:#2c2c31; --chrome-ink:#f2f2f2;
    --up:#1e9e3e; --dn:#e02020; --accent:#2f9e44; --accent-hi:#37b451; --info:#1f77b4; --warn:#c8860d;
    --up-soft:#e5f6e9; --dn-soft:#fdeaea;
  }
  *{box-sizing:border-box}
  html,body{height:100%}
  body{margin:0;background:var(--bg);color:var(--ink);font-family:"Segoe UI",Arial,sans-serif;font-size:13px}
  ::-webkit-scrollbar{width:10px;height:10px}
  ::-webkit-scrollbar-track{background:#efefef}
  ::-webkit-scrollbar-thumb{background:#9a9a9a;border:2px solid #efefef;border-radius:6px}
  ::-webkit-scrollbar-thumb:hover{background:var(--accent)}
  nav{position:sticky;top:0;z-index:50;display:flex;gap:6px;align-items:center;padding:6px 10px;background:var(--chrome);border-bottom:1px solid #000}
  nav .brand{color:#fff;font-weight:700;letter-spacing:.5px;margin-right:10px;font-size:13px}
  nav .brand em{color:var(--accent-hi);font-style:normal}
  nav button{background:var(--chrome2);color:var(--chrome-ink);border:1px solid var(--chrome-line);border-radius:4px;padding:6px 14px;font-size:13px;cursor:pointer}
  nav button:hover{background:#232329}
  nav button.active{background:var(--accent);border-color:var(--accent);color:#fff;font-weight:600}
  nav .spacer{flex:1}
  nav .status{color:#9fd89f;font-size:12px;font-variant-numeric:tabular-nums}
  nav .status.bad{color:#ff9d9d}
  header{display:flex;flex-wrap:wrap;gap:6px;align-items:center;padding:6px 10px;background:var(--chrome);border-bottom:1px solid #000}
  select,button,input{background:var(--chrome2);color:var(--chrome-ink);border:1px solid var(--chrome-line);border-radius:4px;padding:5px 9px;font-size:12px}
  header button{cursor:pointer}
  header button.on{background:var(--accent);border-color:var(--accent);color:#fff}
  header label{color:#bdbdbd;font-size:12px;display:flex;gap:4px;align-items:center;cursor:pointer}
  header input[type=checkbox]{accent-color:var(--accent)}
  #info{margin-left:auto;color:#e8e8e8;font-size:12px;font-variant-numeric:tabular-nums}
  #chartWrap{position:relative;background:#fff}
  #chart{width:100%;height:calc(100vh - 96px)}
  #crosshair,#rcrosshair{position:absolute;inset:0;width:100%;height:100%;pointer-events:none;z-index:5}
  .ch-badge{position:absolute;pointer-events:none;z-index:6;background:#000;color:#fff;font-size:11px;padding:2px 6px;border-radius:2px;white-space:nowrap;display:none;font-variant-numeric:tabular-nums}
  .wrap{padding:14px;max-width:1300px;margin:0 auto}
  .card{background:var(--panel);border:1px solid var(--line);border-radius:6px;padding:14px;margin-bottom:14px;box-shadow:0 1px 2px rgba(0,0,0,.06)}
  .card h3{margin:0 0 10px;font-size:14px;color:#000;border-left:3px solid var(--accent);padding-left:8px}
  form.row{display:flex;flex-wrap:wrap;gap:10px;align-items:end}
  form.row div{display:flex;flex-direction:column;gap:3px}
  form.row small{color:var(--muted)}
  form.row select,form.row input,form.row button{background:#fff;color:#000;border:1px solid var(--line)}
  button.run{background:var(--accent);border-color:var(--accent);color:#fff;font-weight:600;padding:7px 16px;cursor:pointer}
  button.run:hover{background:var(--accent-hi)}
  button.ghost{background:#fff;color:#000;border:1px solid var(--line);cursor:pointer}
  button.ghost:hover{border-color:var(--accent);color:var(--accent)}
  button.long{background:var(--up);border-color:var(--up);color:#fff;font-weight:600;padding:7px 16px;cursor:pointer}
  button.short{background:var(--dn);border-color:var(--dn);color:#fff;font-weight:600;padding:7px 16px;cursor:pointer}
  table{width:100%;border-collapse:collapse;font-size:12px;font-variant-numeric:tabular-nums}
  th,td{padding:6px;border-bottom:1px solid var(--grid);text-align:right}
  th:first-child,td:first-child{text-align:left}
  th{color:var(--muted);font-weight:600;background:#fafafa;position:sticky;top:0}
  .win{color:var(--up)} .loss{color:var(--dn)}
  .stats{display:flex;flex-wrap:wrap;gap:18px;font-size:13px}
  .stats b{color:#000;font-size:15px}
  .grid-params{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:10px;margin-top:10px}
  .grid-params label{display:flex;flex-direction:column;gap:3px;font-size:12px;color:var(--muted)}
  .grid-params input,.grid-params select{background:#fff;color:#000;border:1px solid var(--line)}
  .toggleline{display:flex;gap:16px;flex-wrap:wrap;margin-top:10px;align-items:center}
  .toggleline label{display:flex;gap:6px;align-items:center;font-size:12px;color:#000;cursor:pointer}
  .toggleline input[type=checkbox]{accent-color:var(--accent)}
  #onlineBox,#rStatusBox{border:1px dashed var(--line);border-radius:6px;padding:10px;margin-top:10px;background:#fafafa;font-size:12px}
  #onlineStatus,#rStatus{color:var(--muted)}
  .pill{display:inline-block;padding:2px 10px;border-radius:10px;font-size:11px;font-weight:600}
  .pill.on{background:var(--up-soft);color:var(--up);border:1px solid var(--up)}
  .pill.off{background:var(--dn-soft);color:var(--dn);border:1px solid var(--dn)}
  .legend{display:flex;gap:14px;flex-wrap:wrap;font-size:11px;color:var(--muted);margin-top:8px}
  .legend span{display:flex;gap:5px;align-items:center}
  .sw{width:10px;height:10px;border-radius:2px;display:inline-block}
  #rchartWrap{position:relative;background:#fff;border:1px solid var(--line);border-radius:6px}
  #rchart{width:100%;height:62vh}
  .rbar{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin-top:10px}
  .rbar input[type=range]{flex:1;min-width:200px;accent-color:var(--accent);background:transparent;border:none}
  .note{font-size:11px;color:var(--muted);margin-top:6px}
</style>
</head>
<body>
<nav>
  <span class="brand">MOEX <em>TERMINAL</em></span>
  <button id="tabChart" class="active">График</button>
  <button id="tabReplay">Тренажер</button>
  <button id="tabStrategy">Стратегия</button>
  <button id="tabTrades">Сделки</button>
  <span class="spacer"></span>
  <span class="status" id="wsStatus">WS: …</span>
</nav>

<header id="chartControls">
  <select id="symbol"></select>
  <span id="tfs">
    <button data-tf="60">1м</button>
    <button data-tf="300" class="on">5м</button>
    <button data-tf="3600">1ч</button>
    <button data-tf="14400">4ч</button>
    <button data-tf="86400">1д</button>
  </span>
  <span>
    <button id="typeBar" class="on">Bars</button>
    <button id="typeCandle">Candles</button>
  </span>
  <label><input type="checkbox" id="auto" checked> auto</label>
  <span id="info"></span>
</header>

<div id="chartWrap">
  <div id="chart"></div>
  <svg id="crosshair">
    <line id="chV" stroke="#000" stroke-width="1" stroke-dasharray="4,3" visibility="hidden"></line>
    <line id="chH" stroke="#000" stroke-width="1" stroke-dasharray="4,3" visibility="hidden"></line>
  </svg>
  <div class="ch-badge" id="chPrice"></div>
  <div class="ch-badge" id="chTime"></div>
</div>

<div id="replayWrap" class="wrap" style="display:none">
  <div class="card">
    <h3>Тренажер: история 2025–2026</h3>
    <form class="row" id="rLoadForm">
      <div><small>Контракт</small><select id="r_symbol"></select></div>
      <div><small>Свой код (необяз.)</small><input type="text" id="r_custom" placeholder="напр. BRF7" size="8"></div>
      <div><small>ТФ</small>
        <select id="r_tf"><option value="60">1м</option><option value="300">5м</option><option value="3600" selected>1ч</option><option value="14400">4ч</option><option value="86400">1д</option></select></div>
      <div><small>Период</small>
        <select id="r_preset">
          <option value="2025">2025 полностью</option>
          <option value="2026">2026 полностью</option>
          <option value="both" selected>2025 + 2026</option>
          <option value="q">Последние 3 мес</option>
          <option value="custom">Свой диапазон</option>
        </select></div>
      <div><small>С даты</small><input type="date" id="r_from"></div>
      <div><small>По дату</small><input type="date" id="r_to"></div>
      <div><small>Стратегия</small>
        <select id="r_strategy">
          <option value="manual" selected>Ручной режим</option>
          <option value="breakout">№1 черновик: перебой объема ×2</option>
        </select></div>
      <button type="submit" class="run">⬇ Загрузить</button>
    </form>
    <div class="toggleline">
      <label><input type="checkbox" id="r_approx"> Δ оценка (по свечам, НЕ реальная дельта)</label>
      <label><input type="checkbox" id="r_journal" checked> писать сделки в журнал</label>
    </div>
    <div class="note">Реальная дельта доступна только с момента запуска записи (сервер копит её в базу). Для истории 2025–2026 дельты у брокера нет — панель будет пустой, либо включи «оценку».</div>
    <div id="rStatusBox"><span id="rStatus">Выбери контракт, ТФ и период → «Загрузить».</span></div>
  </div>

  <div class="card">
    <h3>Реплей и сделки</h3>
    <div class="rbar">
      <button class="ghost" id="r_start" title="в начало">⏮</button>
      <button class="ghost" id="r_back" title="шаг назад">◀</button>
      <button class="run" id="r_fwd" title="шаг вперёд">▶ шаг</button>
      <button class="ghost" id="r_play" title="авто-проигрывание">⏩ play</button>
      <select id="r_speed"><option value="1200">медленно</option><option value="600" selected>средне</option><option value="250">быстро</option></select>
      <input type="range" id="r_slider" min="0" max="0" value="0">
      <button class="ghost" id="r_end" title="в конец">⏭</button>
    </div>
    <div class="rbar">
      <button class="long" id="r_long">Лонг</button>
      <button class="short" id="r_short">Шорт</button>
      <button class="ghost" id="r_close">Закрыть</button>
      <label style="display:flex;gap:4px;align-items:center;font-size:12px;color:var(--muted)">стоп<input type="number" id="r_stop" step="0.01" style="width:90px;background:#fff;color:#000;border:1px solid var(--line)" placeholder="авто"></label>
      <label style="display:flex;gap:4px;align-items:center;font-size:12px;color:var(--muted)">тейк<input type="number" id="r_target" step="0.01" style="width:90px;background:#fff;color:#000;border:1px solid var(--line)" placeholder="авто 2R"></label>
      <span class="pill off" id="r_posPill">нет позиции</span>
    </div>
    <div class="stats" id="r_stats" style="margin-top:10px"></div>
    <div id="rchartWrap" style="margin-top:10px">
      <div id="rchart"></div>
      <svg id="rcrosshair">
        <line id="rchV" stroke="#000" stroke-width="1" stroke-dasharray="4,3" visibility="hidden"></line>
        <line id="rchH" stroke="#000" stroke-width="1" stroke-dasharray="4,3" visibility="hidden"></line>
      </svg>
      <div class="ch-badge" id="rchPrice"></div>
      <div class="ch-badge" id="rchTime"></div>
    </div>
    <div style="margin-top:12px;max-height:240px;overflow:auto">
      <table id="r_trades"><thead><tr><th>Вход</th><th>Напр.</th><th>Вход цена</th><th>Стоп</th><th>Тейк</th><th>Выход</th><th>R</th></tr></thead><tbody></tbody></table>
    </div>
  </div>
</div>

<div id="strategyWrap" class="wrap" style="display:none">
  <div class="card">
    <h3>Бэктест стратегии</h3>
    <form class="row" id="btForm">
      <div><small>Стратегия</small>
        <select id="b_strategy"><option value="breakout_volume">№1 Перебой объема + дельта</option></select></div>
      <div><small>Инструмент</small><select id="b_symbol"></select></div>
      <div><small>ТФ</small>
        <select id="b_tf"><option value="60">1м</option><option value="300" selected>5м</option><option value="3600">1ч</option><option value="14400">4ч</option><option value="86400">1д</option></select></div>
      <div><small>С даты</small><input type="date" id="b_from"></div>
      <div><small>По дату</small><input type="date" id="b_to"></div>
      <button type="submit" class="run">▶ Запустить</button>
    </form>
    <div class="grid-params">
      <label>Множитель объема<input type="number" id="p_mult" step="0.1" value="2"></label>
      <label>Окно (баров)<input type="number" id="p_lookback" value="20"></label>
      <label>R:R<input type="number" id="p_rr" step="0.1" value="2"></label>
      <label>Стоп<select id="p_stopmode"><option value="extreme">за экстремум</option><option value="fixed">фикс. пункты</option></select></label>
      <label>Фикс. стоп (пункты)<input type="number" id="p_fixed" step="0.001" value="0"></label>
      <label>Направление<select id="p_dir"><option value="both">оба</option><option value="long">только лонг</option><option value="short">только шорт</option></select></label>
    </div>
    <div class="toggleline">
      <label><input type="checkbox" id="p_be"> Брейк-ивен при +1R</label>
      <label><input type="checkbox" id="p_sess"> Только сессия 10:00–18:45</label>
      <label><input type="checkbox" id="p_delta"> Подтверждение дельтой (онлайн)</label>
    </div>
    <small id="bt_status" style="display:block;margin-top:8px;color:var(--muted)"></small>
  </div>

  <div class="card">
    <h3>Онлайн-режим агента</h3>
    <div class="toggleline">
      <button class="run" id="onlineStart">▶ Запустить онлайн</button>
      <button class="ghost" id="onlineStop">■ Остановить</button>
      <span class="pill off" id="onlinePill">остановлен</span>
    </div>
    <div id="onlineBox"><span id="onlineStatus">Агент не запущен.</span></div>
  </div>

  <div class="card" id="btResultCard" style="display:none">
    <h3>Результаты бэктеста</h3>
    <div class="stats" id="bt_stats"></div>
    <div style="margin-top:10px"><button class="run" onclick="showOnChart()">Показать сделки на графике</button></div>
    <div style="margin-top:12px;max-height:320px;overflow:auto">
      <table id="btTradesTable"><thead><tr><th>Вход</th><th>Напр.</th><th>Вход цена</th><th>Стоп</th><th>Цель</th><th>Выход</th><th>R</th></tr></thead><tbody></tbody></table>
    </div>
  </div>

  <div class="card">
    <h3>История запусков</h3>
    <div style="max-height:260px;overflow:auto">
      <table id="btHistory"><thead><tr><th>Дата</th><th>Стратегия</th><th>Инстр.</th><th>ТФ</th><th>Период</th><th>Сделок</th><th>Winrate</th><th>PF</th><th>ΣR</th></tr></thead><tbody></tbody></table>
    </div>
  </div>
</div>

<div id="tradesWrap" class="wrap" style="display:none">
  <div class="card"><h3>Статистика</h3><div class="stats" id="stats"></div></div>
  <div class="card"><h3>Журнал сделок</h3>
    <div style="max-height:420px;overflow:auto">
      <table id="tradesTable"><thead><tr><th>Дата</th><th>Инстр.</th><th>Напр.</th><th>Вход</th><th>Стоп</th><th>Цель</th><th>Лоты</th><th>R:R</th><th>Риск ₽</th><th>Результат</th><th></th></tr></thead><tbody></tbody></table>
    </div>
  </div>
</div>

<script>
let SYMBOLS=[], HIST={};
const TF_NAMES={60:"1м",300:"5м",3600:"1ч",14400:"4ч",86400:"1д"};
const UP="#1e9e3e", DN="#e02020", INK="#000000";
let curSymbol="RIH7", curTf=300, curType="ohlc", curTab="chart";
let backtestTrades=[], backtestMeta=null;
let chartData=[], chartLabels=[], chartDelta=[];
let online={running:false, timer:null, position:null, marks:[]};
let rangeLock=false, handlersAttached=false;
let R={data:[],delta:[],labels:[],pos:0,playing:false,timer:null,position:null,trades:[],marks:[],sym:"",tf:3600,loaded:false};

const sel=document.getElementById("symbol"), bsel=document.getElementById("b_symbol"), rsel=document.getElementById("r_symbol");
sel.onchange=()=>{curSymbol=sel.value; loadChart();};
(function(){const n=new Date(),p=new Date(n.getTime()-180*86400000);
 document.getElementById("b_to").value=n.toISOString().slice(0,10);
 document.getElementById("b_from").value=p.toISOString().slice(0,10);})();

function setFocus(){fetch("/api/focus",{method:"POST",headers:{"Content-Type":"application/json"},
  body:JSON.stringify({symbol:curSymbol,tf:curTf})}).catch(()=>{});}
function setTf(tf){document.querySelectorAll("#tfs button").forEach(x=>x.classList.toggle("on",+x.dataset.tf===tf));}
document.querySelectorAll("#tfs button").forEach(b=>b.onclick=()=>{setTf(+b.dataset.tf);curTf=+b.dataset.tf;loadChart();});
document.getElementById("typeBar").onclick=()=>setType("ohlc");
document.getElementById("typeCandle").onclick=()=>setType("candlestick");
function setType(t){curType=t;document.getElementById("typeBar").classList.toggle("on",t==="ohlc");document.getElementById("typeCandle").classList.toggle("on",t==="candlestick");loadChart();if(R.loaded)renderReplay();}

function switchTab(t){curTab=t;
 ["Chart","Replay","Strategy","Trades"].forEach(n=>{
   document.getElementById("tab"+n).classList.toggle("active", t===n.toLowerCase());});
 document.getElementById("chartWrap").style.display=t==="chart"?"":"none";
 document.getElementById("chartControls").style.display=t==="chart"?"":"none";
 document.getElementById("replayWrap").style.display=t==="replay"?"":"none";
 document.getElementById("strategyWrap").style.display=t==="strategy"?"":"none";
 document.getElementById("tradesWrap").style.display=t==="trades"?"":"none";
 hideCrossMain(); hideCrossReplay();
 if(t==="chart")loadChart();
 if(t==="replay"&&R.loaded)renderReplay();
 if(t==="trades")loadTrades();
 if(t==="strategy")loadBtHistory();}
document.getElementById("tabChart").onclick=()=>switchTab("chart");
document.getElementById("tabReplay").onclick=()=>switchTab("replay");
document.getElementById("tabStrategy").onclick=()=>switchTab("strategy");
document.getElementById("tabTrades").onclick=()=>switchTab("trades");
function showOnChart(){if(backtestMeta){curSymbol=backtestMeta.symbol;sel.value=curSymbol;curTf=backtestMeta.tf;setTf(curTf);}switchTab("chart");}

function fmtTs(ts,tf){const d=new Date(ts*1000),p=n=>n<10?"0"+n:n;
 const dd=p(d.getDate()),mm=p(d.getMonth()+1),yy=String(d.getFullYear()).slice(2);
 const hh=p(d.getHours()),mi=p(d.getMinutes());
 if(tf===86400)return dd+"."+mm+"."+yy;
 if(tf===14400||tf===3600)return dd+"."+mm+" "+hh+":00";
 return dd+"."+mm+" "+hh+":"+mi;}
function shortLabel(ts,tf){const d=new Date(ts*1000),p=n=>n<10?"0"+n:n;
 const dd=p(d.getDate()),mm=p(d.getMonth()+1),yy=String(d.getFullYear()).slice(2);
 const hh=p(d.getHours()),mi=p(d.getMinutes());
 if(tf===86400)return dd+"."+mm+"."+yy;
 if(tf===14400||tf===3600)return dd+"."+mm+" "+hh+":00";
 return hh+":"+mi;}
function fmtNum(v){if(v===null||v===undefined||isNaN(v))return "—";
 return Math.abs(v)>=1000? v.toLocaleString("ru-RU",{maximumFractionDigits:0}) : (+v).toFixed(Math.abs(v)<10?3:2);}

function buildTicks(data,tf,i0,i1,width){
 const maxT=Math.max(4,Math.floor(width/85));
 const cand=[]; let prevDate=null;
 function p2(n){return n<10?"0"+n:n;}
 for(let i=i0;i<=i1;i++){
  const ts=data[i].time; const d=new Date(ts*1000);
  const key=d.getFullYear()+"-"+d.getMonth()+"-"+d.getDate();
  const newDay=key!==prevDate; prevDate=key;
  const hh=d.getHours(), mi=d.getMinutes();
  if(tf===86400){ if(newDay&&d.getDate()===1)cand.push({i,t:(d.getMonth()+1)+"."+String(d.getFullYear()).slice(2)}); }
  else if(tf===3600||tf===14400){
    if(newDay)cand.push({i,t:p2(d.getDate())+"."+p2(d.getMonth()+1)});
    else if(hh%6===0)cand.push({i,t:p2(hh)+":00"});
  }else{
    if(newDay)cand.push({i,t:p2(d.getDate())+"."+p2(d.getMonth()+1)});
    else if(mi===0)cand.push({i,t:p2(hh)+":00"});
  }
 }
 if(cand.length<3){cand.length=0;
  const step=Math.max(1,Math.ceil((i1-i0+1)/6));
  for(let i=i0;i<=i1;i+=step)cand.push({i,t:shortLabel(data[i].time,tf)});}
 let out=cand;
 if(out.length>maxT){const stride=Math.ceil(out.length/maxT);out=out.filter((_,k)=>k%stride===0);}
 return{vals:out.map(c=>c.i),texts:out.map(c=>c.t)};}

function yRanges(data,delta,i0,i1){
 let pmin=Infinity,pmax=-Infinity,vmax=0,dmax=0;
 for(let i=i0;i<=i1;i++){const c=data[i];
  pmin=Math.min(pmin,c.low);pmax=Math.max(pmax,c.high);vmax=Math.max(vmax,c.volume);
  const d=delta[i];if(d!==null&&d!==undefined)dmax=Math.max(dmax,Math.abs(d));}
 if(!isFinite(pmin)){pmin=0;pmax=1;}
 const pad=(pmax-pmin)*0.06||1;
 return{price:[pmin-pad,pmax+pad],vol:[0,(vmax||1)*1.15],delta:[-(dmax||1)*1.15,(dmax||1)*1.15]};}

function baseLayout(labels,yr,tk,shapes,annotations,keepRange){
 return {paper_bgcolor:"#fff",plot_bgcolor:"#fff",font:{color:INK,family:"Segoe UI, Arial"},
  margin:{l:8,r:78,t:26,b:30},bargap:0.15,showlegend:false,hovermode:"closest",dragmode:"pan",
  xaxis:{type:"category",anchor:"y3",tickangle:0,gridcolor:"#ececec",tickfont:{size:10,color:INK},
    rangeslider:{visible:false},showspikes:false,linecolor:INK,ticks:"outside",tickcolor:INK,
    tickmode:"array",tickvals:tk.vals,ticktext:tk.texts,range:keepRange||undefined},
  yaxis:{domain:[0.42,1],anchor:"x",side:"right",gridcolor:"#ececec",tickfont:{size:11,color:INK},
    zeroline:false,showspikes:false,linecolor:INK,ticks:"outside",tickcolor:INK,range:yr.price},
  yaxis2:{domain:[0.24,0.38],anchor:"x",side:"right",gridcolor:"#ececec",tickfont:{size:9,color:INK},
    zeroline:false,showspikes:false,linecolor:INK,ticks:"outside",tickcolor:INK,range:yr.vol},
  yaxis3:{domain:[0,0.18],anchor:"x",side:"right",gridcolor:"#ececec",tickfont:{size:9,color:INK},
    zeroline:false,showspikes:false,linecolor:INK,ticks:"outside",tickcolor:INK,range:yr.delta},
  shapes:shapes,annotations:annotations};}

function baseTraces(data,labels,delta,type,name){
 return [
  {x:labels,open:data.map(c=>c.open),high:data.map(c=>c.high),low:data.map(c=>c.low),close:data.map(c=>c.close),
   type:type,increasing:{line:{color:INK,width:1}},decreasing:{line:{color:INK,width:1}},
   xaxis:"x",yaxis:"y",name:name,hoverinfo:"skip"},
  {x:labels,y:data.map(c=>c.volume),type:"bar",marker:{color:"#111"},xaxis:"x",yaxis:"y2",name:"Volume",hoverinfo:"skip"},
  {x:labels,y:delta,type:"bar",marker:{color:delta.map(v=>(v===null||v===undefined)?"#ddd":(v>=0?UP:DN))},xaxis:"x",yaxis:"y3",name:"Delta",hoverinfo:"skip"}];}

function baseDecor(data,labels,delta,title){
 const shapes=[],annotations=[];
 [0.40,0.21].forEach(y=>shapes.push({type:"line",xref:"paper",x0:0,x1:1,yref:"paper",y0:y,y1:y,line:{color:INK,width:1}}));
 shapes.push({type:"line",xref:"paper",x0:0,x1:1,yref:"y3",y0:0,y1:0,line:{color:DN,width:1,dash:"dash"}});
 annotations.push({xref:"paper",yref:"paper",x:0.004,y:0.372,xanchor:"left",yanchor:"top",text:"Total Volume_1",showarrow:false,font:{size:11,color:INK}});
 annotations.push({xref:"paper",yref:"paper",x:0.004,y:0.172,xanchor:"left",yanchor:"top",text:"Total Delta_1",showarrow:false,font:{size:11,color:INK}});
 const last=data[data.length-1], ld=delta[delta.length-1];
 annotations.push({xref:"paper",yref:"paper",x:0.004,y:0.995,xanchor:"left",yanchor:"top",text:title,showarrow:false,font:{size:11,color:INK}});
 annotations.push({xref:"paper",x:1.0,xanchor:"left",yref:"y",y:last.close,text:fmtNum(last.close),showarrow:false,bgcolor:"#9e9e9e",font:{size:11,color:INK},borderpad:3});
 annotations.push({xref:"paper",x:1.0,xanchor:"left",yref:"y2",y:last.volume,text:fmtNum(last.volume),showarrow:false,bgcolor:INK,font:{size:10,color:"#fff"},borderpad:3});
 annotations.push({xref:"paper",x:1.0,xanchor:"left",yref:"y3",y:(ld==null?0:ld),text:fmtNum(ld),showarrow:false,bgcolor:(ld==null?"#9e9e9e":(ld>=0?UP:DN)),font:{size:10,color:"#fff"},borderpad:3});
 return {shapes,annotations};}

function marksTraces(list,labels,data,prefix){
 const idx={}; data.forEach((c,i)=>{idx[c.time]=i;});
 const out=[];
 const longs=list.filter(t=>t.direction==="long"&&idx[t.entry_time]!==undefined);
 const shorts=list.filter(t=>t.direction==="short"&&idx[t.entry_time]!==undefined);
 if(longs.length)out.push({type:"scatter",mode:"markers",x:longs.map(t=>labels[idx[t.entry_time]]),y:longs.map(t=>t.entry),
   marker:{symbol:"triangle-up",size:13,color:UP,line:{color:INK,width:1}},name:prefix+" лонг",hoverinfo:"text",
   text:longs.map(t=>"Лонг "+fmtNum(t.entry)+"<br>стоп "+fmtNum(t.stop)+" / тейк "+fmtNum(t.target))});
 if(shorts.length)out.push({type:"scatter",mode:"markers",x:shorts.map(t=>labels[idx[t.entry_time]]),y:shorts.map(t=>t.entry),
   marker:{symbol:"triangle-down",size:13,color:DN,line:{color:INK,width:1}},name:prefix+" шорт",hoverinfo:"text",
   text:shorts.map(t=>"Шорт "+fmtNum(t.entry)+"<br>стоп "+fmtNum(t.stop)+" / тейк "+fmtNum(t.target))});
 const ex=list.filter(t=>t.exit_time&&idx[t.exit_time]!==undefined);
 if(ex.length)out.push({type:"scatter",mode:"markers",x:ex.map(t=>labels[idx[t.exit_time]]),y:ex.map(t=>t.exit_price),
   marker:{symbol:"x",size:11,color:ex.map(t=>t.result_r>0?UP:DN),line:{color:INK,width:1}},name:"Выход",hoverinfo:"text",
   text:ex.map(t=>"Выход "+fmtNum(t.exit_price)+" ("+(t.result_r>0?"+":"")+t.result_r+"R)")});
 return out;}

function attachCrosshair(chartId,vId,hId,priceId,timeId,getLabels){
 const gd=document.getElementById(chartId),v=document.getElementById(vId),h=document.getElementById(hId),
   pb=document.getElementById(priceId),tb=document.getElementById(timeId);
 function hide(){v.setAttribute("visibility","hidden");h.setAttribute("visibility","hidden");pb.style.display="none";tb.style.display="none";}
 gd.addEventListener("mousemove",e=>{
  const fl=gd._fullLayout;if(!fl){hide();return;}
  const rect=gd.getBoundingClientRect();
  const px=e.clientX-rect.left,py=e.clientY-rect.top;
  const L=fl.margin.l,T=fl.margin.t,W=fl.width,H=fl.height,Rm=fl.margin.r,B=fl.margin.b;
  if(px<L||px>W-Rm||py<T||py>H-B){hide();return;}
  v.setAttribute("x1",px);v.setAttribute("x2",px);v.setAttribute("y1",T);v.setAttribute("y2",H-B);
  h.setAttribute("y1",py);h.setAttribute("y2",py);h.setAttribute("x1",L);h.setAttribute("x2",W-Rm);
  v.setAttribute("visibility","visible");h.setAttribute("visibility","visible");
  const plotH=H-T-B,frac=1-(py-T)/plotH;
  let axis=fl.yaxis; if(frac<0.42&&frac>=0.24)axis=fl.yaxis2; else if(frac<0.24)axis=fl.yaxis3;
  pb.textContent=fmtNum(axis.p2c(py-T));
  pb.style.display="block";pb.style.left=(W-Rm+4)+"px";pb.style.top=(py-10)+"px";
  const labs=getLabels();
  const xi=Math.max(0,Math.min(labs.length-1,Math.round(fl.xaxis.p2c(px-L))));
  tb.textContent=labs[xi]||"";
  tb.style.display="block";tb.style.left=Math.max(L,Math.min(W-Rm-90,px-45))+"px";tb.style.top=(H-B+4)+"px";});
 gd.addEventListener("mouseleave",hide);
 return hide;}
const hideCrossMain=attachCrosshair("chart","chV","chH","chPrice","chTime",()=>chartLabels);
const hideCrossReplay=attachCrosshair("rchart","rchV","rchH","rchPrice","rchTime",()=>R.labels.slice(0,R.pos+1));

function visibleRange(id){const gd=document.getElementById(id);const fl=gd&&gd._fullLayout;
 if(fl&&fl.xaxis&&Array.isArray(fl.xaxis.range))return fl.xaxis.range;return null;}
function idxFromRange(range,n){if(!range)return[0,n-1];
 let a=Math.floor(range[0]),b=Math.ceil(range[1]);
 a=Math.max(0,Math.min(n-1,a));b=Math.max(a,Math.min(n-1,b));return[a,b];}
function plotWidth(id){const gd=document.getElementById(id);const fl=gd&&gd._fullLayout;
 if(fl)return fl.width-fl.margin.l-fl.margin.r;return (gd.clientWidth||1200)-90;}

function onRelayout(){
 if(rangeLock)return;
 const gd=document.getElementById("chart");const fl=gd._fullLayout;if(!fl||!fl.xaxis)return;
 const range=Array.isArray(fl.xaxis.range)?fl.xaxis.range:null;
 const [i0,i1]=idxFromRange(range,chartData.length);
 const yr=yRanges(chartData,chartDelta,i0,i1);
 const tk=buildTicks(chartData,curTf,i0,i1,plotWidth("chart"));
 rangeLock=true;
 Plotly.relayout(gd,{"yaxis.range":yr.price,"yaxis2.range":yr.vol,"yaxis3.range":yr.delta,
   "xaxis.tickvals":tk.vals,"xaxis.ticktext":tk.texts});
 setTimeout(()=>{rangeLock=false;},60);}

async function loadChart(){
 setFocus();
 const info=document.getElementById("info"); info.textContent="Загрузка…";
 try{
  const [rc,rd]=await Promise.all([fetch("/api/candles?symbol="+curSymbol+"&tf="+curTf),fetch("/api/delta?symbol="+curSymbol+"&tf="+curTf)]);
  if(!rc.ok){info.textContent="Ошибка "+rc.status;return;}
  const data=await rc.json(); let dl=[]; if(rd.ok)dl=await rd.json();
  if(!Array.isArray(data)||!data.length){info.textContent="Нет данных";return;}
  chartData=data; chartLabels=data.map(c=>fmtTs(c.time,curTf));
  const dmap={}; dl.forEach(d=>dmap[d.time]=d.delta);
  chartDelta=data.map(c=>dmap[c.time]!==undefined?dmap[c.time]:null);
  let keep=visibleRange("chart");
  if(keep){keep=[Math.max(0,Math.min(data.length-1,keep[0])),Math.max(0,Math.min(data.length-1,keep[1]))];
    if(keep[1]<=keep[0])keep=null;}
  const [i0,i1]=idxFromRange(keep,data.length);
  const yr=yRanges(chartData,chartDelta,i0,i1);
  const tk=buildTicks(chartData,curTf,i0,i1,plotWidth("chart"));
  const dec=baseDecor(data,chartLabels,chartDelta,curSymbol+" ("+TF_NAMES[curTf]+"), "+(curType==="ohlc"?"Bars":"Candles")+", "+chartLabels[0]+" - "+chartLabels[chartLabels.length-1]);
  const traces=baseTraces(data,chartLabels,chartDelta,curType,curSymbol);
  if(backtestTrades.length&&backtestMeta&&backtestMeta.symbol===curSymbol&&backtestMeta.tf===curTf)
    marksTraces(backtestTrades,chartLabels,data,"Бэктест").forEach(t=>traces.push(t));
  if(online.marks.length)marksTraces(online.marks,chartLabels,data,"Онлайн").forEach(t=>traces.push(t));
  if(online.position){const p=online.position;
    dec.shapes.push({type:"line",xref:"paper",x0:0,x1:1,yref:"y",y0:p.stop,y1:p.stop,line:{color:DN,width:1.4,dash:"dash"}});
    dec.shapes.push({type:"line",xref:"paper",x0:0,x1:1,yref:"y",y0:p.target,y1:p.target,line:{color:UP,width:1.4,dash:"dash"}});
    dec.annotations.push({xref:"paper",x:0.004,yref:"y",y:p.stop,xanchor:"left",text:"STOP "+fmtNum(p.stop),showarrow:false,font:{size:10,color:DN},bgcolor:"#fff",borderpad:2});
    dec.annotations.push({xref:"paper",x:0.004,yref:"y",y:p.target,xanchor:"left",text:"TARGET "+fmtNum(p.target),showarrow:false,font:{size:10,color:UP},bgcolor:"#fff",borderpad:2});}
  const gd=document.getElementById("chart");
  await Plotly.react(gd,traces,baseLayout(chartLabels,yr,tk,dec.shapes,dec.annotations,keep),
    {responsive:true,displayModeBar:false,scrollZoom:true,doubleClick:"reset"});
  if(!handlersAttached){gd.on("plotly_relayout",onRelayout);handlersAttached=true;}
  const last=data[data.length-1],prev=data[data.length-2]||last;
  const chg=((last.close-prev.close)/prev.close*100).toFixed(2);
  const ld=chartDelta[chartDelta.length-1];
  info.textContent=curSymbol+": "+fmtNum(last.close)+" ("+chg+"%) | "+(ld==null?"Δ: —":"Δ: "+(ld>=0?"+":"")+fmtNum(ld));
 }catch(e){info.textContent="Ошибка: "+e;}}

// ===== ТРЕНАЖЕР =====
function rPreset(){
 const p=document.getElementById("r_preset").value;
 const now=new Date(); const iso=d=>d.toISOString().slice(0,10);
 let from,to=iso(now);
 if(p==="2025"){from="2025-01-01";to="2025-12-31";}
 else if(p==="2026"){from="2026-01-01";}
 else if(p==="both"){from="2025-01-01";}
 else if(p==="q"){from=iso(new Date(now.getTime()-90*86400000));}
 else return;
 document.getElementById("r_from").value=from;
 document.getElementById("r_to").value=to;}
document.getElementById("r_preset").onchange=rPreset;

function rSym(){const c=document.getElementById("r_custom").value.trim().toUpperCase();
 return c||rsel.value;}

document.getElementById("rLoadForm").onsubmit=async e=>{
 e.preventDefault();
 const st=document.getElementById("rStatus");
 const sym=rSym(), tf=+document.getElementById("r_tf").value;
 const from=document.getElementById("r_from").value, to=document.getElementById("r_to").value;
 if(!from||!to){st.textContent="Укажи даты периода.";return;}
 const f=Math.floor(new Date(from+"T00:00:00+03:00").getTime()/1000);
 const t=Math.floor(new Date(to+"T23:59:59+03:00").getTime()/1000);
 st.textContent="⏳ Загружаю историю "+sym+" "+TF_NAMES[tf]+" ("+from+" … "+to+")…";
 try{
  const r=await fetch("/api/history_candles?symbol="+sym+"&tf="+tf+"&from="+f+"&to="+t);
  const j=await r.json();
  if(!r.ok){st.textContent="❌ "+(j.error||r.status);return;}
  if(!j.candles||!j.candles.length){st.textContent="Нет данных по "+sym+" за этот период (контракт мог не торговаться).";return;}
  R.data=j.candles; R.sym=sym; R.tf=tf;
  R.labels=R.data.map(c=>fmtTs(c.time,tf));
  const dr=await fetch("/api/delta_history?symbol="+sym+"&tf="+tf+"&from="+f+"&to="+t);
  const dl=dr.ok?await dr.json():[];
  const dm={}; dl.forEach(x=>dm[x.time]=x.delta);
  const approx=document.getElementById("r_approx").checked;
  R.delta=R.data.map(c=>dm[c.time]!==undefined?dm[c.time]:(approx?(c.close>=c.open?c.volume:-c.volume):null));
  R.pos=Math.min(120,R.data.length-1);
  R.position=null; R.trades=[]; R.marks=[]; R.loaded=true;
  stopPlay();
  const sl=document.getElementById("r_slider"); sl.max=R.data.length-1; sl.value=R.pos;
  st.textContent="✅ Загружено "+R.data.length+" баров ("+R.labels[0]+" … "+R.labels[R.labels.length-1]+"). Реальная дельта: "+dl.length+" баров. Шагай ▶ и торгуй.";
  renderReplay(); updateRStats();
 }catch(err){st.textContent="❌ "+err;}};

function renderReplay(){
 if(!R.loaded)return;
 const n=R.pos+1;
 const data=R.data.slice(0,n), labels=R.labels.slice(0,n), delta=R.delta.slice(0,n);
 const yr=yRanges(data,delta,0,n-1);
 const tk=buildTicks(data,R.tf,0,n-1,plotWidth("rchart"));
 const dec=baseDecor(data,labels,delta,R.sym+" ("+TF_NAMES[R.tf]+") ТРЕНАЖЕР | бар "+n+"/"+R.data.length+" | "+labels[n-1]);
 const traces=baseTraces(data,labels,delta,curType,R.sym);
 marksTraces(R.marks,labels,data,"Тренажер").forEach(t=>traces.push(t));
 if(R.position){const p=R.position;
  dec.shapes.push({type:"line",xref:"paper",x0:0,x1:1,yref:"y",y0:p.stop,y1:p.stop,line:{color:DN,width:1.4,dash:"dash"}});
  dec.shapes.push({type:"line",xref:"paper",x0:0,x1:1,yref:"y",y0:p.target,y1:p.target,line:{color:UP,width:1.4,dash:"dash"}});
  dec.annotations.push({xref:"paper",x:0.004,yref:"y",y:p.stop,xanchor:"left",text:"STOP "+fmtNum(p.stop),showarrow:false,font:{size:10,color:DN},bgcolor:"#fff",borderpad:2});
  dec.annotations.push({xref:"paper",x:0.004,yref:"y",y:p.target,xanchor:"left",text:"TARGET "+fmtNum(p.target),showarrow:false,font:{size:10,color:UP},bgcolor:"#fff",borderpad:2});}
 Plotly.react("rchart",traces,baseLayout(labels,yr,tk,dec.shapes,dec.annotations,null),
   {responsive:true,displayModeBar:false,scrollZoom:true,doubleClick:"reset"});
 document.getElementById("r_slider").value=R.pos;
 const pill=document.getElementById("r_posPill");
 if(R.position){pill.className="pill on";pill.textContent=(R.position.dir==="long"?"ЛОНГ ":"ШОРТ ")+fmtNum(R.position.entry);}
 else {pill.className="pill off";pill.textContent="нет позиции";}
 const tb=document.querySelector("#r_trades tbody"); tb.innerHTML="";
 R.trades.slice(-40).forEach(t=>{
  tb.innerHTML+="<tr><td>"+fmtTs(t.entry_time,R.tf)+"</td><td>"+(t.direction==="long"?"🟢":"🔴")+"</td><td>"+fmtNum(t.entry)+"</td><td>"+fmtNum(t.stop)+"</td><td>"+fmtNum(t.target)+"</td><td>"+(t.exit_time?fmtTs(t.exit_time,R.tf):"—")+"</td><td class='"+(t.result_r>=0?"win":"loss")+"'>"+(t.exit_time?((t.result_r>=0?"+":"")+t.result_r+"R"):"открыта")+"</td></tr>";});}

function updateRStats(){
 const closed=R.trades.filter(t=>t.exit_time);
 const wins=closed.filter(t=>t.result_r>0);
 const sum=closed.reduce((a,t)=>a+t.result_r,0);
 const wr=closed.length?(wins.length/closed.length*100).toFixed(0)+"%":"—";
 document.getElementById("r_stats").innerHTML=
  "<span>Сделок: <b>"+closed.length+"</b></span><span>Winrate: <b>"+wr+"</b></span>"+
  "<span>ΣR: <b class='"+(sum>=0?"win":"loss")+"'>"+(sum>=0?"+":"")+sum.toFixed(2)+"</b></span>"+
  "<span>Бар: <b>"+(R.pos+1)+"/"+R.data.length+"</b></span>";}

function rExit(price,time){
 const p=R.position; if(!p)return;
 const r=(p.dir==="long"?(price-p.entry):(p.entry-price))/p.risk;
 p.exit_time=time; p.exit_price=price; p.result_r=+r.toFixed(2);
 R.trades.push(p);
 if(p.jid)fetch("/api/trades/"+p.jid+"/close",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({exit_price:price})}).catch(()=>{});
 R.position=null; updateRStats();}

function rStep(d){
 if(!R.loaded)return;
 const np=Math.max(0,Math.min(R.data.length-1,R.pos+d));
 if(np===R.pos)return;
 if(d>0&&R.position){
  const bar=R.data[np], p=R.position;
  if(p.dir==="long"){ if(bar.low<=p.stop)rExit(p.stop,bar.time); else if(bar.high>=p.target)rExit(p.target,bar.time); }
  else { if(bar.high>=p.stop)rExit(p.stop,bar.time); else if(bar.low<=p.target)rExit(p.target,bar.time); }
 }
 R.pos=np;
 if(d>0&&document.getElementById("r_strategy").value==="breakout"&&R.pos>21){
  const i=R.pos-1; let s=0; for(let k=i-20;k<i;k++)s+=R.data[k].volume;
  const c=R.data[i];
  if(c.volume>= (s/20)*2){
   R.marks.push({direction:c.close>c.open?"long":"short",entry_time:R.data[i+1]?R.data[i+1].time:c.time,
     entry:R.data[i+1]?R.data[i+1].open:c.close,stop:c.close>c.open?c.low:c.high,
     target:0,exit_time:null,exit_price:null,result_r:0,signal:true});
  }
 }
 renderReplay(); updateRStats();}

function stopPlay(){R.playing=false;if(R.timer)clearInterval(R.timer);R.timer=null;
 document.getElementById("r_play").textContent="⏩ play";}
document.getElementById("r_play").onclick=()=>{
 if(!R.loaded)return;
 if(R.playing){stopPlay();return;}
 R.playing=true;document.getElementById("r_play").textContent="⏸ pause";
 R.timer=setInterval(()=>{ if(R.pos>=R.data.length-1){stopPlay();return;} rStep(1); },+document.getElementById("r_speed").value);};
document.getElementById("r_fwd").onclick=()=>{stopPlay();rStep(1);};
document.getElementById("r_back").onclick=()=>{stopPlay();rStep(-1);};
document.getElementById("r_start").onclick=()=>{stopPlay();if(R.loaded){R.pos=Math.min(20,R.data.length-1);renderReplay();updateRStats();}};
document.getElementById("r_end").onclick=()=>{stopPlay();if(R.loaded){R.pos=R.data.length-1;renderReplay();updateRStats();}};
document.getElementById("r_slider").oninput=e=>{stopPlay();if(R.loaded){R.pos=+e.target.value;renderReplay();updateRStats();}};
document.getElementById("r_speed").onchange=()=>{if(R.playing){stopPlay();document.getElementById("r_play").click();}};

function rOpen(dir){
 if(!R.loaded||R.position)return;
 const bar=R.data[R.pos], entry=bar.close;
 let stop=parseFloat(document.getElementById("r_stop").value);
 let target=parseFloat(document.getElementById("r_target").value);
 if(isNaN(stop))stop=dir==="long"?bar.low:bar.high;
 const risk=dir==="long"?entry-stop:stop-entry;
 if(risk<=0){document.getElementById("rStatus").textContent="Стоп должен быть за ценой входа (риск > 0).";return;}
 if(isNaN(target))target=dir==="long"?entry+risk*2:entry-risk*2;
 const pos={direction:dir,entry_time:bar.time,entry,stop,target,risk,exit_time:null,exit_price:null,result_r:0,jid:null};
 R.position=pos; R.marks.push(pos);
 if(document.getElementById("r_journal").checked){
  fetch("/api/trades",{method:"POST",headers:{"Content-Type":"application/json"},
   body:JSON.stringify({symbol:R.sym,direction:dir,entry,stop,target,lots:1,point_value:10,note:"тренажер"})})
   .then(r=>r.json()).then(j=>{if(j&&j.id)pos.jid=j.id;}).catch(()=>{});}
 document.getElementById("rStatus").textContent="Открыта "+(dir==="long"?"ЛОНГ":"ШОРТ")+" @ "+fmtNum(entry)+" | стоп "+fmtNum(stop)+" | тейк "+fmtNum(target)+". Шагай ▶ — сделка закроется по стопу/тейку.";
 renderReplay();}
document.getElementById("r_long").onclick=()=>rOpen("long");
document.getElementById("r_short").onclick=()=>rOpen("short");
document.getElementById("r_close").onclick=()=>{if(R.position){const b=R.data[R.pos];rExit(b.close,b.time);renderReplay();}};
document.getElementById("r_approx").onchange=()=>{if(R.loaded){
 const approx=document.getElementById("r_approx").checked;
 if(approx)R.delta=R.data.map((c,i)=>(R.delta[i]==null?(c.close>=c.open?c.volume:-c.volume):R.delta[i]));
 renderReplay();}};

// ===== онлайн-агент =====
function readParams(){return{mult:+document.getElementById("p_mult").value,lookback:+document.getElementById("p_lookback").value,
 rr:+document.getElementById("p_rr").value,stop_mode:document.getElementById("p_stopmode").value,
 fixed_stop:+document.getElementById("p_fixed").value,direction:document.getElementById("p_dir").value,
 breakeven:document.getElementById("p_be").checked,session:document.getElementById("p_sess").checked,
 delta_confirm:document.getElementById("p_delta").checked};}
function evalSignal(data,dmap,p){
 const n=data.length;if(n<p.lookback+3)return null;
 const i=n-2;const c=data[i];
 let s=0;for(let k=i-p.lookback;k<i;k++)s+=data[k].volume;
 if(c.volume<(s/p.lookback)*p.mult)return null;
 let dir=c.close>c.open?"long":"short";
 if(p.direction==="long"&&dir!=="long")return null;
 if(p.direction==="short"&&dir!=="short")return null;
 if(p.delta_confirm){const dv=dmap[c.time];if(dv===undefined)return null;if(dir==="long"&&dv<=0)return null;if(dir==="short"&&dv>=0)return null;}
 return{dir,bar:c};}
async function onlineTick(){
 if(!online.running)return;
 try{
  const [rc,rd]=await Promise.all([fetch("/api/candles?symbol="+curSymbol+"&tf="+curTf),fetch("/api/delta?symbol="+curSymbol+"&tf="+curTf)]);
  if(!rc.ok)return;const data=await rc.json();let dl=[];if(rd.ok)dl=await rd.json();
  const dmap={};dl.forEach(d=>dmap[d.time]=d.delta);
  const p=readParams();const n=data.length;if(!n)return;const lastBar=data[n-1];
  if(online.position){
   const pos=online.position;let exit=null;
   if(pos.dir==="long"){
     if(p.breakeven&&!pos.be&&lastBar.high>=pos.entry+pos.risk){pos.stop=pos.entry;pos.be=true;}
     if(lastBar.low<=pos.stop)exit=pos.stop;else if(lastBar.high>=pos.target)exit=pos.target;
   }else{
     if(p.breakeven&&!pos.be&&lastBar.low<=pos.entry-pos.risk){pos.stop=pos.entry;pos.be=true;}
     if(lastBar.high>=pos.stop)exit=pos.stop;else if(lastBar.low<=pos.target)exit=pos.target;}
   if(exit!==null){
     const r=(pos.dir==="long"?(exit-pos.entry):(pos.entry-exit))/pos.risk;
     online.marks.push({direction:pos.dir,entry_time:pos.entryTime,entry:pos.entry,stop:pos.stop,target:pos.target,
       exit_time:lastBar.time,exit_price:exit,result_r:+r.toFixed(2)});
     if(pos.id)fetch("/api/trades/"+pos.id+"/close",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({exit_price:exit})});
     online.position=null;
     document.getElementById("onlineStatus").textContent="Позиция закрыта ("+(r>0?"+":"")+r.toFixed(2)+"R). Ждем сигнал…";
     loadChart();}
   return;}
  const sig=evalSignal(data,dmap,p);
  if(sig){
   const entry=lastBar.close;
   const stop=p.stop_mode==="fixed"&&p.fixed_stop>0?(sig.dir==="long"?entry-p.fixed_stop:entry+p.fixed_stop):(sig.dir==="long"?sig.bar.low:sig.bar.high);
   const risk=sig.dir==="long"?entry-stop:stop-entry; if(risk<=0)return;
   const target=sig.dir==="long"?entry+risk*p.rr:entry-risk*p.rr;
   online.position={dir:sig.dir,entry,stop,target,risk,be:false,entryTime:lastBar.time,id:null};
   online.marks.push({direction:sig.dir,entry_time:lastBar.time,entry,stop,target,exit_time:null,exit_price:null,result_r:0});
   const resp=await fetch("/api/trades",{method:"POST",headers:{"Content-Type":"application/json"},
     body:JSON.stringify({symbol:curSymbol,direction:sig.dir,entry,stop,target,lots:1,point_value:10,note:"онлайн-агент"})});
   const j=await resp.json();if(j&&j.id)online.position.id=j.id;
   document.getElementById("onlineStatus").textContent="ОТКРЫТА "+(sig.dir==="long"?"ЛОНГ":"ШОРТ")+" @ "+fmtNum(entry);
   loadChart();
  }else document.getElementById("onlineStatus").textContent="Агент работает. Сигнала нет.";
 }catch(e){}}
document.getElementById("onlineStart").onclick=()=>{if(online.running)return;online.running=true;
 document.getElementById("onlinePill").className="pill on";document.getElementById("onlinePill").textContent="работает";
 onlineTick();online.timer=setInterval(onlineTick,15000);};
document.getElementById("onlineStop").onclick=()=>{online.running=false;if(online.timer)clearInterval(online.timer);online.timer=null;
 document.getElementById("onlinePill").className="pill off";document.getElementById("onlinePill").textContent="остановлен";};

document.getElementById("btForm").onsubmit=async e=>{
 e.preventDefault();const st=document.getElementById("bt_status");st.style.display="block";
 st.textContent="⏳ Считаю…";
 try{
  const res=await fetch("/api/backtest",{method:"POST",headers:{"Content-Type":"application/json"},
   body:JSON.stringify({strategy:document.getElementById("b_strategy").value,symbol:document.getElementById("b_symbol").value,
     tf:+document.getElementById("b_tf").value,from_date:document.getElementById("b_from").value,to_date:document.getElementById("b_to").value,
     params:readParams()})});
  if(!res.ok){const err=await res.json().catch(()=>({}));st.textContent="❌ "+(err.error||res.status);return;}
  const data=await res.json();backtestTrades=data.trades;backtestMeta={symbol:data.symbol,tf:data.tf};
  document.getElementById("btResultCard").style.display="";const s=data.stats;
  document.getElementById("bt_stats").innerHTML="<span>Сделок: <b>"+s.total+"</b></span><span>Winrate: <b>"+s.winrate+"%</b></span><span>PF: <b>"+(s.pf!==null?s.pf:"—")+"</b></span><span>ΣR: <b class='"+(s.total_r>=0?"win":"loss")+"'>"+(s.total_r>=0?"+":"")+s.total_r+"</b></span><span>Баров: <b>"+data.candles_loaded+"</b></span>";
  const tb=document.querySelector("#btTradesTable tbody");tb.innerHTML="";
  data.trades.slice(-60).forEach(t=>{tb.innerHTML+="<tr><td>"+fmtTs(t.entry_time,data.tf)+"</td><td>"+(t.direction==="long"?"🟢":"🔴")+"</td><td>"+fmtNum(t.entry)+"</td><td>"+fmtNum(t.stop)+"</td><td>"+fmtNum(t.target)+"</td><td>"+fmtTs(t.exit_time,data.tf)+"</td><td class='"+(t.result_r>=0?"win":"loss")+"'>"+(t.result_r>=0?"+":"")+t.result_r+"R</td></tr>";});
  st.textContent="✅ Готово! Сделок: "+s.total;
  loadBtHistory();showOnChart();
 }catch(err){st.textContent="❌ "+err;}};

async function loadBtHistory(){
 const res=await fetch("/api/backtest/history");const rows=await res.json();
 const tb=document.querySelector("#btHistory tbody");tb.innerHTML="";
 rows.forEach(r=>{tb.innerHTML+="<tr><td>"+r.started+"</td><td>"+r.strategy+"</td><td>"+r.symbol+"</td><td>"+TF_NAMES[r.tf]+"</td><td>"+r.period+"</td><td>"+r.total_trades+"</td><td>"+(r.winrate||0).toFixed(0)+"%</td><td>"+(r.pf?r.pf.toFixed(2):"—")+"</td><td class='"+(r.total_pnl>=0?"win":"loss")+"'>"+(r.total_pnl>=0?"+":"")+r.total_pnl.toFixed(1)+"R</td></tr>";});}

function calc(t){const dir=t.direction==="long"?1:-1;const rp=Math.abs(t.entry-t.stop);const rw=Math.abs(t.target-t.entry);
 const rr=rp>0?rw/rp:0;const riskRub=rp*t.lots*t.point_value;let pnl=null,rM=null;
 if(t.status==="closed"&&t.exit_price!=null){pnl=(t.exit_price-t.entry)*dir*t.lots*t.point_value;rM=rp>0?(t.exit_price-t.entry)*dir/rp:0;}
 return{rr,riskRub,pnl,rM};}
async function loadTrades(){
 const res=await fetch("/api/trades");const trades=await res.json();
 const tb=document.querySelector("#tradesTable tbody");tb.innerHTML="";
 if(!trades.length)tb.innerHTML='<tr><td colspan="11" style="text-align:center;color:var(--muted)">Пока пусто.</td></tr>';
 trades.forEach(t=>{const c=calc(t);
  const result=t.status==="open"?'<span class="pill on">открыта</span>':'<span class="'+(c.pnl>=0?"win":"loss")+'">'+c.pnl.toFixed(0)+" ₽ ("+c.rM.toFixed(2)+"R)</span>";
  const tr=document.createElement("tr");
  tr.innerHTML="<td>"+t.ts+"</td><td>"+t.symbol+"</td><td>"+(t.direction==="long"?"🟢":"🔴")+"</td><td>"+fmtNum(t.entry)+"</td><td>"+fmtNum(t.stop)+"</td><td>"+fmtNum(t.target)+"</td><td>"+t.lots+"</td><td>1:"+c.rr.toFixed(1)+"</td><td>"+c.riskRub.toFixed(0)+"</td><td>"+result+"</td><td>"+(t.status==="open"?'<button class="ghost" onclick="closeTrade('+t.id+')">Закрыть</button> ':"")+'<button class="ghost" onclick="delTrade('+t.id+')">✕</button></td>';
  tb.appendChild(tr);});
 const closed=trades.filter(t=>t.status==="closed").map(t=>calc(t).pnl);
 const wins=closed.filter(p=>p>0),losses=closed.filter(p=>p<=0);
 const total=closed.reduce((a,b)=>a+b,0);const gw=wins.reduce((a,b)=>a+b,0);const gl=Math.abs(losses.reduce((a,b)=>a+b,0));
 const pf=gl>0?(gw/gl).toFixed(2):"∞";const wr=closed.length?(wins.length/closed.length*100).toFixed(0)+"%":"—";
 document.getElementById("stats").innerHTML="<span>Сделок: <b>"+closed.length+"</b></span><span>Winrate: <b>"+wr+"</b></span><span>PF: <b>"+pf+"</b></span><span>P&L: <b class='"+(total>=0?"win":"loss")+"'>"+total.toFixed(0)+" ₽</b></span>";}
async function closeTrade(id){const exit=prompt("Цена выхода:");if(exit===null||exit==="")return;
 await fetch("/api/trades/"+id+"/close",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({exit_price:+exit})});loadTrades();}
async function delTrade(id){if(!confirm("Удалить сделку?"))return;await fetch("/api/trades/"+id,{method:"DELETE"});loadTrades();}

async function pollWs(){try{const r=await fetch("/api/delta_debug?symbol="+curSymbol);const j=await r.json();
 const el=document.getElementById("wsStatus");
 el.textContent="WS: "+(j.ws_connected?"ok":"off")+" | сделок "+j.trades_received+" | Δ записано "+(j.delta_saved_rows||0);
 el.classList.toggle("bad",!j.ws_connected);}catch(e){}}

async function init(){
 try{const m=await (await fetch("/api/meta")).json(); SYMBOLS=m.symbols||["RIH7"]; HIST=m.history_symbols||{};}catch(e){SYMBOLS=["RIH7"];}
 SYMBOLS.forEach(s=>{sel.appendChild(new Option(s,s)); bsel.appendChild(new Option(s,s));});
 Object.keys(HIST).forEach(fam=>{
  const og=document.createElement("optgroup"); og.label=fam;
  HIST[fam].forEach(s=>og.appendChild(new Option(s,s)));
  rsel.appendChild(og);});
 rsel.value="RIH6";
 curSymbol=SYMBOLS[0]; sel.value=curSymbol;
 rPreset();
 loadChart();
 setInterval(pollWs,15000); pollWs();
 setInterval(()=>{if(curTab==="chart"&&document.getElementById("auto").checked)loadChart();},30000);}
init();
</script>
</body>
</html>"""


@app.route("/")
def index():
    return APP_HTML


if __name__ == "__main__":
    port = int(os.getenv("PORT", 8080))
    app.run(host="0.0.0.0", port=port, threaded=True)
