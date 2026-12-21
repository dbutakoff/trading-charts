import os
import time
import json
import uuid
import sqlite3
import threading
import statistics
import requests
import websocket
from datetime import datetime, timezone, timedelta
from flask import Flask, request, jsonify

app = Flask(__name__)
VERSION = "test1-v20"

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
BASE_TF = 300
TFS = [60, 300, 3600, 14400, 86400]
TF_NAMES = {60: "1м", 300: "5м", 3600: "1ч", 14400: "4ч", 86400: "1д"}
AGG_TFS = [300, 900, 1800, 3600, 14400, 86400]
AGG_NAMES = {300: "5м", 900: "15м", 1800: "30м", 3600: "1ч", 14400: "4ч", 86400: "1д"}
SYMBOLS = ["RIH7", "MXH7", "BRF7", "NGZ6", "GDH7", "SVH7", "SRH7"]
CONT_NAMES = {"RI": "RTS", "MX": "MOEX", "BR": "Brent", "NG": "Gas", "GD": "Gold", "SV": "Silver", "SR": "SR"}
QUARTERS = [("H", 3), ("M", 6), ("U", 9), ("Z", 12)]
MSK = timezone(timedelta(hours=3))
CHART_DAYS = {60: 2, 300: 12, 3600: 40, 14400: 200, 86400: 400}
STRATEGY = "Тест1"
EMA_PERIOD = 20
SAFE_HOLD = 5760

DB_DIR = "/data" if os.path.isdir("/data") else "."
DB_PATH = os.path.join(DB_DIR, "trades.db")

def get_db():
    c = sqlite3.connect(DB_PATH, timeout=30)
    c.row_factory = sqlite3.Row
    c.execute("""CREATE TABLE IF NOT EXISTS trades (
        id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT, symbol TEXT, direction TEXT,
        entry REAL, stop REAL, target REAL, lots REAL, point_value REAL, note TEXT,
        status TEXT DEFAULT 'open', exit_price REAL, result_r REAL, qty INTEGER, pnl_rub REAL)""")
    c.execute("""CREATE TABLE IF NOT EXISTS hist_bars (
        symbol TEXT, time INTEGER, o REAL, h REAL, l REAL, c REAL, v REAL,
        PRIMARY KEY (symbol, time))""")
    c.execute("""CREATE TABLE IF NOT EXISTS delta_bars (
        symbol TEXT, tf INTEGER, time INTEGER, delta REAL, PRIMARY KEY (symbol, tf, time))""")
    c.execute("CREATE TABLE IF NOT EXISTS settings (k TEXT PRIMARY KEY, v TEXT)")
    for col, typ in (("result_r", "REAL"), ("qty", "INTEGER"), ("pnl_rub", "REAL")):
        try: c.execute("ALTER TABLE trades ADD COLUMN %s %s" % (col, typ))
        except Exception: pass
    c.commit()
    return c

def setting(k, v=None):
    c = get_db()
    if v is None:
        r = c.execute("SELECT v FROM settings WHERE k=?", (k,)).fetchone(); c.close()
        return r["v"] if r else ""
    c.execute("INSERT OR REPLACE INTO settings (k,v) VALUES (?,?)", (k, v)); c.commit(); c.close()

def store_put(symbol, bars):
    if not bars: return 0
    rows = [(symbol, int(b["time"]), float(b["open"]), float(b["high"]), float(b["low"]),
             float(b["close"]), float(b.get("volume", 0))) for b in bars]
    c = get_db()
    c.executemany("INSERT OR REPLACE INTO hist_bars (symbol,time,o,h,l,c,v) VALUES (?,?,?,?,?,?,?)", rows)
    c.commit(); c.close(); return len(rows)

def store_get(symbol, a, b):
    c = get_db()
    rows = c.execute("SELECT time,o,h,l,c,v FROM hist_bars WHERE symbol=? AND time BETWEEN ? AND ? ORDER BY time",
                     (symbol, a, b)).fetchall()
    c.close()
    return [{"time": r["time"], "open": r["o"], "high": r["h"], "low": r["l"], "close": r["c"], "volume": r["v"]} for r in rows]

def agg(bars, tf):
    if tf == BASE_TF: return bars
    out = {}
    for b in bars:
        t = b["time"]
        k = ((t + 10800) // 86400) * 86400 - 10800 if tf >= 86400 else t // tf * tf
        cur = out.get(k)
        if cur is None:
            out[k] = {"time": k, "open": b["open"], "high": b["high"], "low": b["low"],
                      "close": b["close"], "volume": b["volume"]}
        else:
            cur["high"] = max(cur["high"], b["high"]); cur["low"] = min(cur["low"], b["low"])
            cur["close"] = b["close"]; cur["volume"] += b["volume"]
    return [out[k] for k in sorted(out)]

def ema_series(vals, period):
    k = 2.0 / (period + 1); out = [None] * len(vals); e = None
    for i, v in enumerate(vals):
        e = v if e is None else v * k + e * (1 - k)
        out[i] = e if i >= period - 1 else None
    return out

def third_thursday(y, m):
    d = datetime(y, m, 1, tzinfo=MSK)
    return datetime(y, m, 1 + ((3 - d.weekday()) % 7) + 14, tzinfo=MSK)

def contracts_for(fam, a, b):
    s = datetime.fromtimestamp(a, MSK); e = datetime.fromtimestamp(b, MSK)
    out = []
    for y in range(s.year - 1, e.year + 2):
        for letter, m in QUARTERS:
            exp = third_thursday(y, m); life = exp - timedelta(days=110)
            if exp.timestamp() >= a - 86400 and life.timestamp() <= b + 86400:
                out.append((exp.timestamp(), fam + letter + str(y % 10), int(life.timestamp())))
    out.sort(key=lambda x: x[0])
    seen = set(); res = []
    for exp, code, life in out:
        if code not in seen:
            seen.add(code); res.append({"code": code, "life": life, "exp": int(exp)})
    return res

def build_series(fam, a, b, adjust=True):
    parts = contracts_for(fam, a, b)
    codes = [p["code"] for p in parts]
    data = {}
    for code in codes:
        bars = store_get(code, a, b)
        if bars: data[code] = bars
    label = CONT_NAMES.get(fam, fam)
    if not data:
        return {"candles": [], "rolls": [], "contracts": [], "sources": [], "symbol": label}
    order = [c for c in codes if c in data]
    if len(order) == 1:
        code = order[0]
        return {"candles": data[code], "rolls": [], "contracts": [code],
                "sources": [code] * len(data[code]), "symbol": label}
    dv = {}; db_ = {}
    for code in order:
        for bar in data[code]:
            d = datetime.fromtimestamp(bar["time"], MSK).date()
            dv.setdefault(d, {}).setdefault(code, 0.0); dv[d][code] += bar["volume"]
            db_.setdefault(d, {}).setdefault(code, []).append(bar)
    days = sorted(dv); ci = 0; active = {}
    for d in days:
        vols = dv[d]; bi = ci; bv = vols.get(order[ci], -1)
        for i in range(ci, len(order)):
            v = vols.get(order[i], -1)
            if v > bv: bv = v; bi = i
        if bv < 0:
            for i in range(len(order) - 1, -1, -1):
                if order[i] in vols: bi = max(ci, i); break
        ci = bi; active[d] = order[ci]
    segs = []
    for d in days:
        code = active[d]
        bars = sorted(db_[d].get(code, []), key=lambda x: x["time"])
        if not bars: continue
        if segs and segs[-1][0] == code: segs[-1][1].extend(bars)
        else: segs.append([code, list(bars)])
    gaps = [segs[k + 1][1][0]["open"] - segs[k][1][-1]["close"] for k in range(len(segs) - 1)]
    offs = [0.0] * len(segs)
    if adjust:
        acc = 0.0
        for k in range(len(segs) - 2, -1, -1):
            acc += gaps[k]; offs[k] = acc
    candles = []; rolls = []; sources = []
    for k, (code, bars) in enumerate(segs):
        off = offs[k]
        if k > 0:
            rolls.append({"time": bars[0]["time"], "from": segs[k - 1][0], "to": code})
        for bar in bars:
            candles.append({"time": bar["time"], "open": bar["open"] + off, "high": bar["high"] + off,
                            "low": bar["low"] + off, "close": bar["close"] + off, "volume": bar["volume"]})
            sources.append(code)
    return {"candles": candles, "rolls": rolls, "contracts": [s[0] for s in segs],
            "sources": sources, "symbol": label}

def dedupe_sort(cs):
    seen = set(); out = []
    for c in cs:
        t = c.get("time")
        if t is None or t in seen: continue
        seen.add(t); out.append(c)
    out.sort(key=lambda c: c["time"]); return out

def fetch_range(symbol, tf, a, b):
    chunk = tf * 500; got = []; cur = a
    while cur < b:
        to = min(cur + chunk, b)
        try:
            r = requests.get(BASE_URL, headers=HEADERS,
                             params={"symbol": symbol, "exchange": "MOEX", "from": cur, "to": to, "tf": tf}, timeout=20)
            if r.status_code != 200:
                time.sleep(0.4)
                r = requests.get(BASE_URL, headers=HEADERS,
                                 params={"symbol": symbol, "exchange": "MOEX", "from": cur, "to": to, "tf": tf}, timeout=20)
            if r.status_code == 200:
                h = r.json().get("history", [])
                if h: got.extend(h)
        except Exception as e:
            print("fetch:", e, flush=True)
        cur = to; time.sleep(0.03)
    return dedupe_sort(got)

def validate():
    act = []; now = int(time.time())
    for s in SYMBOLS:
        try:
            if fetch_range(s, 300, now - 3 * 86400, now): act.append(s)
        except Exception: pass
    return act or ["RIH7"]

ACTIVE = validate()
print("=== TERMINAL", VERSION, "| ACTIVE:", ACTIVE, "===", flush=True)

LOCK = threading.Lock()
DELTA = {}
GUID = {}
WSOK = {"connected": False, "errors": [], "trades": 0, "saved": 0, "jwt": None}
LIVE = {s: {tf: {} for tf in TFS} for s in SYMBOLS}
FOCUS = {"symbol": ACTIVE[0], "tf": 300}

def jwt():
    for mode in ("json", "param"):
        try:
            r = (requests.post("https://oauth.alor.ru/refresh", json={"token": TOKEN_ALOR}, timeout=10)
                 if mode == "json" else
                 requests.post("https://oauth.alor.ru/refresh", params={"token": TOKEN_ALOR}, timeout=10))
            if r.status_code == 200:
                d = r.json(); t = d.get("AccessToken") or d.get("accessToken") or d.get("token")
                if t: return t
        except Exception: pass
    return None

def new_state():
    return {"seen": set(), "n": 0, "buckets": {tf: {} for tf in TFS}}

def ingest_trade(sym, tr):
    side = str(tr.get("side", "")).lower()
    sign = 1 if side in ("b", "buy") else (-1 if side in ("s", "sell") else None)
    if sign is None: return
    ts = tr.get("timestamp") or tr.get("time")
    if ts is None or isinstance(ts, str): return
    try:
        ts = int(ts); qty = float(tr.get("qty") or tr.get("volume") or 0)
    except (ValueError, TypeError): return
    if ts > 10 ** 12: ts //= 1000
    key = (tr.get("id"), ts)
    with LOCK:
        st = DELTA.setdefault(sym, new_state())
        if key in st["seen"]: return
        st["seen"].add(key); st["n"] += 1; WSOK["trades"] += 1
        for tf in TFS:
            b = ts // tf * tf
            st["buckets"][tf][b] = st["buckets"][tf].get(b, 0) + sign * qty
        if len(st["seen"]) > 300000: st["seen"].clear()

def ingest_candle(sym, tf, bar):
    try:
        rec = {"time": int(bar["time"]), "open": float(bar["open"]), "high": float(bar["high"]),
               "low": float(bar["low"]), "close": float(bar["close"]), "volume": float(bar.get("volume", 0))}
    except (KeyError, ValueError, TypeError): return
    with LOCK:
        if sym in LIVE: LIVE[sym][tf][rec["time"]] = rec

def ws_on_open(ws):
    WSOK["connected"] = True; GUID.clear()
    tok = WSOK.get("jwt") or TOKEN_ALOR
    for s in ACTIVE:
        g = str(uuid.uuid4()); GUID[g] = s
        ws.send(json.dumps({"opcode": "AllTradesGetAndSubscribe", "guid": g, "token": tok, "code": s,
                            "exchange": "MOEX", "instrumentGroup": "RFUD", "format": "Simple"}))

def ws_on_message(ws, m):
    try: msg = json.loads(m)
    except Exception: return
    if msg.get("httpCode") not in (None, 200): return
    s = GUID.get(msg.get("guid")); d = msg.get("data")
    if not s or d is None: return
    for it in (d if isinstance(d, list) else [d]):
        if isinstance(it, dict): ingest_trade(s, it)

def ws_on_error(ws, e):
    WSOK["connected"] = False
    WSOK["errors"] = (WSOK["errors"] + [str(e)[:80]])[-5:]

def ws_on_close(ws, a, b): WSOK["connected"] = False

def ws_run():
    while True:
        t = jwt(); WSOK["jwt"] = t
        try:
            w = websocket.WebSocketApp(WS_URL, on_open=ws_on_open, on_message=ws_on_message,
                                       on_error=ws_on_error, on_close=ws_on_close)
            w.run_forever(ping_interval=30, ping_timeout=15)
        except Exception as e:
            WSOK["errors"] = (WSOK["errors"] + [str(e)[:80]])[-5:]
        time.sleep(5)

def flush_loop():
    while True:
        time.sleep(60)
        try:
            with LOCK:
                snap = {s: {tf: dict(list(st["buckets"][tf].items())[-400:]) for tf in TFS} for s, st in DELTA.items()}
            rows = [(s, tf, t, v) for s, tfs in snap.items() for tf, bk in tfs.items() for t, v in bk.items()]
            if rows:
                c = get_db()
                c.executemany("INSERT OR REPLACE INTO delta_bars (symbol,tf,time,delta) VALUES (?,?,?,?)", rows)
                c.commit(); c.close(); WSOK["saved"] += len(rows)
        except Exception as e:
            print("flush:", e, flush=True)

# ===== постоянное соединение свечей (реальное время) =====
BARS = {"app": None, "guid": None, "sym": None, "tf": None, "ok": False, "n": 0, "err": None}
HISTC = {}

def _tok():
    return WSOK.get("jwt") or jwt()

def bars_sub(ws, sym, tf):
    old = BARS.get("guid")
    if old:
        try: ws.send(json.dumps({"opcode": "unsubscribe", "guid": old, "token": _tok()}))
        except Exception: pass
    g = str(uuid.uuid4())
    BARS.update(guid=g, sym=sym, tf=tf, ok=False)
    frm = int(time.time()) - min(2 * 86400, 600 * tf)
    ws.send(json.dumps({"opcode": "BarsGetAndSubscribe", "guid": g, "token": _tok(),
                        "code": sym, "exchange": "MOEX", "instrumentGroup": "RFUD",
                        "tf": str(tf), "from": frm, "skipHistory": False,
                        "splitAdjust": False, "format": "Simple", "frequency": 250}))

def bars_on_open(ws):
    BARS["app"] = ws; BARS["err"] = None
    bars_sub(ws, FOCUS["symbol"], FOCUS["tf"])

def bars_on_message(ws, m):
    try: msg = json.loads(m)
    except Exception: return
    code = msg.get("httpCode")
    if code == 200:
        BARS["ok"] = True; return
    if code not in (None, 100):
        BARS["ok"] = False; BARS["err"] = str(msg.get("message"))[:120]; return
    if msg.get("guid") != BARS.get("guid"): return
    d = msg.get("data")
    if not d: return
    for it in (d if isinstance(d, list) else [d]):
        if isinstance(it, dict) and "close" in it:
            ingest_candle(BARS["sym"], BARS["tf"], it); BARS["n"] += 1

def bars_on_error(ws, e):
    BARS["ok"] = False; BARS["err"] = str(e)[:120]

def bars_on_close(ws, a, b):
    BARS["ok"] = False; BARS["app"] = None

def bars_resub():
    ws = BARS.get("app")
    if ws:
        try: bars_sub(ws, FOCUS["symbol"], FOCUS["tf"])
        except Exception as e: BARS["err"] = str(e)[:120]

def bars_run():
    back = 2
    while True:
        try:
            w = websocket.WebSocketApp(WS_URL, on_open=bars_on_open, on_message=bars_on_message,
                                       on_error=bars_on_error, on_close=bars_on_close)
            w.run_forever(ping_interval=30, ping_timeout=15)
        except Exception as e:
            BARS["err"] = str(e)[:120]
        time.sleep(back)
        back = 2 if BARS.get("ok") else min(30, back * 2)

def http_bars(sym, tf):
    key = (sym, tf); now = int(time.time())
    with LOCK:
        c = HISTC.get(key)
        if c and now - c["ts"] < 300:
            return c["bars"]
    bars = fetch_range(sym, tf, now - CHART_DAYS.get(tf, 12) * 86400, now)
    with LOCK:
        HISTC[key] = {"ts": now, "bars": bars}
    return bars

def live_candles(sym, tf):
    base = http_bars(sym, tf)
    with LOCK:
        m = LIVE.get(sym, {}).get(tf, {})
        tail = sorted(m.values(), key=lambda c: c["time"]) if m else []
    if not tail:
        return base
    cut = tail[0]["time"]
    return dedupe_sort([c for c in base if c["time"] < cut] + tail)

with LOCK:
    for s in ACTIVE: DELTA.setdefault(s, new_state())
threading.Thread(target=ws_run, daemon=True).start()
threading.Thread(target=bars_run, daemon=True).start()
threading.Thread(target=flush_loop, daemon=True).start()

P0 = {"sess_from": "07:20", "sess_to": "22:00", "sess_mult": 1.0, "bar_mult": 2.0, "range_mult": 1.0,
      "close_pct": 15.0, "eng_min": 1, "eng_max": 4, "eng_vol": 0.30, "narrow_r": 0.5, "narrow_m": 3.0,
      "retest": 12, "buf": 0.0}
DEF_FILT = {"ex_days": [5, 6], "ex_hours": [13, 14, 15], "max_stop": 110, "adapt_stop": 0.0}
DEF_MONEY = {"capital": 300000, "risk_pct": 2.0, "point_value": 1.45, "tick": 10, "margin": 15000,
             "broker_fee": 0.1, "exchange_fee": 2.0, "slip": 0,
             "maker_entry": True, "maker_targets": True, "compound": True}

def mins(s):
    try:
        h, m = str(s).strip().split(":"); return int(h) * 60 + int(m)
    except Exception: return None

def parse_int_list(s, default):
    try:
        return [int(x) for x in str(s).replace(";", ",").split(",") if x.strip() != ""]
    except Exception:
        return list(default)

class Ctx:
    def __init__(self, cs, p, filt=None):
        self.cs = cs; self.p = p
        f = dict(DEF_FILT); f.update(filt or {})
        self.f = f
        self.ex_days = set(f["ex_days"]); self.ex_hours = set(f["ex_hours"])
        self.max_stop = float(f["max_stop"]); self.adapt = float(f["adapt_stop"])
        self.sf = mins(p["sess_from"]); self.st = mins(p["sess_to"])
        if self.sf is None: self.sf = 440
        if self.st is None: self.st = 1320
        self.dates = []; self.uniq = []; self.pos = {}; self.vs = {}; self.cn = {}
        for c in cs:
            d = datetime.fromtimestamp(c["time"], MSK).date(); self.dates.append(d)
            if d not in self.pos:
                self.pos[d] = len(self.uniq); self.uniq.append(d); self.vs[d] = 0.0; self.cn[d] = 0
            self.vs[d] += c["volume"]; self.cn[d] += 1
    def ins(self, ts):
        t = datetime.fromtimestamp(ts, MSK); m = t.hour * 60 + t.minute
        return self.sf <= m <= self.st
    def signal(self, i):
        p = self.p; cs = self.cs
        if i < 31: return None
        c = cs[i]; hi = c["high"]; lo = c["low"]; rng = hi - lo
        if rng <= 0: return None
        dt = datetime.fromtimestamp(c["time"], MSK)
        if dt.weekday() in self.ex_days: return None
        if dt.hour in self.ex_hours: return None
        w = cs[i - 30:i]
        av = sum(x["volume"] for x in w) / 30.0
        ar = sum(x["high"] - x["low"] for x in w) / 30.0
        k = self.pos[self.dates[i]]; prev = self.uniq[max(0, k - 2):k]
        sa = None
        if len(prev) >= 2:
            tv = sum(self.vs[d] for d in prev); tc = sum(self.cn[d] for d in prev)
            if tc > 0: sa = tv / tc
        if not ((sa is not None and c["volume"] > sa * float(p["sess_mult"])) or c["volume"] > av * float(p["bar_mult"])):
            return None
        if rng <= ar * float(p["range_mult"]): return None
        cp = (c["close"] - lo) / rng; pct = float(p["close_pct"]) / 100.0
        if cp >= 1.0 - pct: d = "long"
        elif cp <= pct: d = "short"
        else: return None
        emin = max(1, int(p["eng_min"])); emax = max(emin, int(p["eng_max"])); ne = 0
        for k2 in range(1, emax + 1):
            seg = cs[i - k2:i]
            if hi >= max(x["high"] for x in seg) and lo <= min(x["low"] for x in seg): ne = k2
            else: break
        if ne < emin: return None
        seg = cs[i - ne:i]
        vseg = sum(x["volume"] for x in seg)
        arseg = sum(x["high"] - x["low"] for x in seg) / ne
        if arseg < ar * float(p["narrow_r"]):
            if c["volume"] < vseg * float(p["narrow_m"]) or rng < arseg * float(p["narrow_m"]): return None
        elif c["volume"] < vseg * float(p["eng_vol"]): return None
        if d == "long":
            if c["close"] <= max(x["open"] for x in seg): return None
            stop = lo - float(p["buf"])
        else:
            if c["close"] >= min(x["open"] for x in seg): return None
            stop = hi + float(p["buf"])
        if not self.ins(c["time"]): return None
        risk = (hi - lo) / 2.0 + float(p["buf"])
        if self.max_stop > 0 and risk > self.max_stop: return None
        if self.adapt > 0:
            a0 = max(0, i - 240)
            med = statistics.median([(x["high"] - x["low"]) / 2.0 for x in cs[a0:i]])
            if risk > self.adapt * med: return None
        return {"i": i, "time": c["time"], "dir": d, "mid": (hi + lo) / 2.0, "stop": stop, "ne": ne}

def _pnl(q, px, entry, d, pv):
    return q * ((px - entry) if d == "long" else (entry - px)) * pv

def _r(q, px, entry, d, risk):
    return q * (((px - entry) if d == "long" else (entry - px)) / risk)

def backtest(cs, p, money=None, filt=None):
    M = dict(DEF_MONEY); M.update(money or {})
    cap0 = float(M["capital"]); risk_pct = float(M["risk_pct"])
    pv = float(M["point_value"]); broker = float(M["broker_fee"])
    exch = float(M["exchange_fee"]); slip = float(M["slip"])
    margin = float(M["margin"]); comp = bool(M["compound"])
    mk_in = bool(M["maker_entry"]); mk_tg = bool(M["maker_targets"])
    eq = cap0; peak = cap0; maxdd = 0.0; skipped = 0; fees_all = 0.0
    ctx = Ctx(cs, p, filt); n = len(cs)
    ema20 = ema_series([c["close"] for c in cs], EMA_PERIOD)
    sigs = []
    for i in range(31, n):
        s = ctx.signal(i)
        if s: sigs.append(s)
    retest = max(1, int(p["retest"]))
    trades = []; until = -1
    for s in sigs:
        i = s["i"]
        if i <= until: continue
        d = s["dir"]; mid = s["mid"]; stop0 = s["stop"]
        entry = None; ei = None
        for j in range(i + 1, min(i + 1 + retest, n)):
            b = cs[j]
            if d == "long":
                if b["low"] <= stop0: break
                if b["low"] <= mid and ctx.ins(b["time"]): entry = mid; ei = j; break
            else:
                if b["high"] >= stop0: break
                if b["high"] >= mid and ctx.ins(b["time"]): entry = mid; ei = j; break
        if entry is None: continue
        risk = (entry - stop0) if d == "long" else (stop0 - entry)
        if risk <= 0: continue
        base_eq = eq if comp else cap0
        risk1 = (risk + 2 * slip) * pv
        budget = base_eq * risk_pct / 100.0
        qty = int(budget // risk1) if risk1 > 0 else 0
        if margin > 0 and qty > 0: qty = min(qty, int(base_eq // margin))
        if qty < 1:
            skipped += 1; until = i + retest; continue
        q1 = 0 if qty == 1 else (qty + 1) // 2
        q2 = qty - q1
        rem1, rem2 = q1, q2
        cur = stop0; t1ok = False; be = False; t1px = None; t2px = None; fi = ei
        gross = 0.0; fees = qty * (broker + (0 if mk_in else exch)); rw = 0.0; ex = []
        for j in range(ei, min(ei + SAFE_HOLD, n)):
            b = cs[j]; e = ema20[j]
            if e is None: continue
            hit = (b["low"] <= cur) if d == "long" else (b["high"] >= cur)
            if hit:
                q = rem1 + rem2
                if q > 0:
                    gross += _pnl(q, cur, entry, d, pv); fees += q * (broker + exch)
                    rw += _r(q, cur, entry, d, risk); ex.append((q, cur))
                rem1 = rem2 = 0; fi = j; break
            touch = (b["low"] <= e) if d == "long" else (b["high"] >= e)
            cross = (b["close"] < e) if d == "long" else (b["close"] > e)
            if not t1ok and touch and rem1 > 0:
                gross += _pnl(rem1, e, entry, d, pv); fees += rem1 * (broker + (0 if mk_tg else exch))
                rw += _r(rem1, e, entry, d, risk); ex.append((rem1, e))
                t1px = e; rem1 = 0; t1ok = True; cur = entry; be = True
                if cross and rem2 > 0:
                    gross += _pnl(rem2, b["close"], entry, d, pv); fees += rem2 * (broker + exch)
                    rw += _r(rem2, b["close"], entry, d, risk); ex.append((rem2, b["close"]))
                    t2px = b["close"]; rem2 = 0; fi = j; break
                fi = j; continue
            if t1ok and cross and rem2 > 0:
                gross += _pnl(rem2, b["close"], entry, d, pv); fees += rem2 * (broker + exch)
                rw += _r(rem2, b["close"], entry, d, risk); ex.append((rem2, b["close"]))
                t2px = b["close"]; rem2 = 0; fi = j; break
            fi = j
        if rem1 + rem2 > 0:
            q = rem1 + rem2; px = cs[fi]["close"]
            gross += _pnl(q, px, entry, d, pv); fees += q * (broker + exch)
            rw += _r(q, px, entry, d, risk); ex.append((q, px))
            rem1 = rem2 = 0
        slip_cost = qty * 2 * slip * pv
        net = gross - fees - slip_cost
        fees_all += fees + slip_cost
        eq += net
        peak = max(peak, eq); maxdd = max(maxdd, peak - eq)
        until = fi
        wsum = sum(q for q, _ in ex) or 1
        avg = sum(q * px for q, px in ex) / wsum
        note = "сигнал %s | %d контр. | T1 %s%s" % (
            datetime.fromtimestamp(cs[i]["time"], MSK).strftime("%d.%m.%y %H:%M"), qty,
            "ema" if t1px else "нет", " | б/у" if be else "")
        trades.append({"entry_time": cs[ei]["time"], "entry": round(entry, 6), "stop": round(stop0, 6),
                       "target": round(t2px, 6) if t2px else None, "target1": round(t1px, 6) if t1px else None,
                       "direction": d, "exit_time": cs[fi]["time"], "exit_price": round(avg, 6),
                       "result_r": round(rw / wsum, 2), "bars_held": fi - ei, "note": note,
                       "qty": qty, "pnl_rub": round(net, 2), "fees_rub": round(fees + slip_cost, 2),
                       "risk_rub": round(risk1 * qty, 2), "equity": round(eq, 2)})
    ms = {"capital": round(cap0, 2), "final": round(eq, 2), "profit": round(eq - cap0, 2),
          "return_pct": round((eq / cap0 - 1) * 100, 2) if cap0 else 0,
          "maxdd": round(maxdd, 2), "maxdd_pct": round(maxdd / peak * 100, 2) if peak else 0,
          "skipped": skipped, "fees": round(fees_all, 2)}
    return {"trades": trades, "money": ms}

def stats_of(trades):
    w = [t for t in trades if t["result_r"] > 0]; l = [t for t in trades if t["result_r"] <= 0]
    tot = sum(t["result_r"] for t in trades)
    pw = sum(t["result_r"] for t in w); pl = abs(sum(t["result_r"] for t in l))
    return {"total": len(trades), "wins": len(w), "losses": len(l),
            "winrate": round(len(w) / len(trades) * 100, 1) if trades else 0,
            "pf": round(pw / pl, 2) if pl > 0 else None, "total_r": round(tot, 2)}

HIST = {"ready": False, "running": False, "done": 0, "total": 0, "log": [], "error": None, "data": None}

def hist_range():
    a = int(datetime(2026, 1, 1, tzinfo=MSK).timestamp())
    b = min(int(time.time()), int(datetime(2026, 12, 31, 23, 59, 59, tzinfo=MSK).timestamp()))
    return a, b

def hist_cached(parts):
    c = get_db(); ok = 0; total = 0
    for p in parts:
        r = c.execute("SELECT COUNT(*) n FROM hist_bars WHERE symbol=?", (p["code"],)).fetchone()
        n = r["n"] if r else 0
        total += n
        if n > 100: ok += 1
    c.close(); return ok, total

def hist_job(force=False):
    if HIST["running"]: return
    HIST.update(running=True, done=0, total=0, log=[], error=None)
    a, b = hist_range()
    try:
        parts = contracts_for("RI", a, b)
        HIST["log"].append("контракты: " + ", ".join(p["code"] for p in parts))
        print("hist contracts:", [p["code"] for p in parts], flush=True)
        jobs = []
        for p in parts:
            aa = max(a, p["life"]); bb = min(b, p["exp"] + 86400)
            if bb <= aa: continue
            chunk = BASE_TF * 500; cur = aa
            while cur < bb:
                to = min(cur + chunk, bb); jobs.append((p["code"], cur, to)); cur = to
        HIST["total"] = len(jobs)
        ok, total = hist_cached(parts)
        need = max(2, len(parts) - 1)
        if not force and ok >= need and total > 20000:
            HIST["done"] = len(jobs)
            HIST["log"].append("в базе %d баров по %d контрактам — загрузка не нужна" % (total, ok))
        else:
            bad = set(); saved = 0
            for code, aa, bb in jobs:
                if code in bad:
                    HIST["done"] += 1; continue
                try:
                    r = requests.get(BASE_URL, headers=HEADERS,
                                     params={"symbol": code, "exchange": "MOEX", "from": aa, "to": bb, "tf": BASE_TF}, timeout=25)
                    if r.status_code == 200:
                        saved += store_put(code, r.json().get("history", []))
                    elif r.status_code == 404:
                        bad.add(code); HIST["log"].append("%s: контракт не найден — пропускаю" % code)
                    else:
                        HIST["log"].append("%s: HTTP %d" % (code, r.status_code))
                except Exception as e:
                    HIST["log"].append("%s: %s" % (code, str(e)[:60]))
                HIST["done"] += 1
                if HIST["done"] % 10 == 0:
                    print("hist %d/%d saved=%d" % (HIST["done"], HIST["total"], saved), flush=True)
            HIST["log"].append("скачано и сохранено %d баров" % saved)
        series = build_series("RI", a, b, True)
        HIST["data"] = series
        HIST["ready"] = bool(series["candles"])
        if HIST["ready"]: setting("hist2026", "1")
        else:
            setting("hist2026", "0")
            HIST["error"] = "по RTS за 2026 данных нет — проверь имена контрактов и токен"
        HIST["log"].append("итог: %d баров, %s" % (len(series["candles"]), " -> ".join(series["contracts"]) or "-"))
        print("hist done:", len(series["candles"]), "bars", series["contracts"], flush=True)
    except Exception as e:
        import traceback; traceback.print_exc()
        HIST["error"] = str(e)[:160]
    finally:
        HIST["running"] = False

def ensure_hist(force=False):
    if HIST["running"]: return
    if HIST["ready"] and not force: return
    if HIST["error"] and not force: return
    threading.Thread(target=hist_job, args=(force,), daemon=True).start()

AG = {"running": False, "symbol": ACTIVE[0], "tf": 300, "p": dict(P0), "filt": dict(DEF_FILT),
      "cursor": 0, "pending": None, "pos": None, "log": [], "opened": 0, "closed": 0, "error": None}

def ag_money():
    try: return json.loads(setting("money") or "{}")
    except Exception: return {}

def journal_open(sym, d, entry, stop, target, note, qty):
    c = get_db()
    cur = c.execute("INSERT INTO trades (ts,symbol,direction,entry,stop,target,lots,point_value,note,status,qty) VALUES (?,?,?,?,?,?,?,?,?,'open',?)",
                    (time.strftime("%Y-%m-%d %H:%M"), sym, d, entry, stop, target, qty, 10, note, qty))
    c.commit(); tid = cur.lastrowid; c.close(); return tid

def journal_close(tid, px, r, note, pnl):
    c = get_db()
    c.execute("UPDATE trades SET status='closed', exit_price=?, result_r=?, note=?, pnl_rub=? WHERE id=?",
              (px, r, note, pnl, tid))
    c.commit(); c.close()

def ag_log(s):
    AG["log"] = (AG["log"] + [time.strftime("%H:%M:%S") + " " + s])[-40:]

def ag_close(px, ts, why):
    q = AG["pos"]
    if not q: return
    M = dict(DEF_MONEY); M.update(ag_money())
    pv = float(M["point_value"]); broker = float(M["broker_fee"]); exch = float(M["exchange_fee"])
    rem = q["q1"] + q["q2"]
    if rem > 0:
        q["pnl"] += _pnl(rem, px, q["entry"], q["dir"], pv)
        q["fees"] += rem * (broker + exch)
        q["q1"] = q["q2"] = 0
    net = q["pnl"] - q["fees"]
    r = net / q["risk_rub"] if q["risk_rub"] else 0
    note = "Тест1 · онлайн · %d контр. · %s · T1 %s%s · %.2fR · %.0f ₽" % (
        q["qty"], why, "ema" if q["t1hit"] else "нет", " · б/у" if q["be"] else "", r, net)
    if q.get("jid"): journal_close(q["jid"], round(px, 6), round(r, 2), note, round(net, 2))
    AG["closed"] += 1
    ag_log("закрыта %s @ %s (%.2fR, %.0f ₽, %s)" % (q["dir"], round(px, 2), r, net, why))
    AG["pos"] = None

def ag_step():
    sym = AG["symbol"]; tf = AG["tf"]; p = AG["p"]
    M = dict(DEF_MONEY); M.update(ag_money())
    pv = float(M["point_value"]); broker = float(M["broker_fee"]); exch = float(M["exchange_fee"])
    mk_in = bool(M["maker_entry"]); mk_tg = bool(M["maker_targets"])
    cap = float(M["capital"]); rp = float(M["risk_pct"]); margin = float(M["margin"])
    cs = live_candles(sym, tf)
    if len(cs) < 60: return
    ctx = Ctx(cs, p, AG["filt"])
    ema20 = ema_series([c["close"] for c in cs], EMA_PERIOD)
    sig = {}
    for i in range(max(31, len(cs) - 400), len(cs) - 1):
        s = ctx.signal(i)
        if s: sig[cs[i]["time"]] = s
    start = 0
    if AG["cursor"]:
        found = False
        for i, c in enumerate(cs):
            if c["time"] > AG["cursor"]: start = i; found = True; break
        if not found: return
    start = max(start, 32)
    retest = max(1, int(p["retest"]))
    for i in range(start, len(cs) - 1):
        b = cs[i]; prev_t = cs[i - 1]["time"]; e = ema20[i]
        q = AG["pos"]
        if q and e is not None:
            hit = (b["low"] <= q["stop"]) if q["dir"] == "long" else (b["high"] >= q["stop"])
            if hit:
                ag_close(q["stop"], b["time"], "б/у" if q["be"] else "стоп")
            else:
                touch = (b["low"] <= e) if q["dir"] == "long" else (b["high"] >= e)
                cross = (b["close"] < e) if q["dir"] == "long" else (b["close"] > e)
                if not q["t1hit"] and touch and q["q1"] > 0:
                    q["pnl"] += _pnl(q["q1"], e, q["entry"], q["dir"], pv)
                    q["fees"] += q["q1"] * (broker + (0 if mk_tg else exch))
                    q["q1"] = 0; q["t1hit"] = True; q["stop"] = q["entry"]; q["be"] = True
                    ag_log("T1: касание EMA20 @ %s, стоп в б/у" % round(e, 1))
                    if cross and q["q2"] > 0:
                        q["pnl"] += _pnl(q["q2"], b["close"], q["entry"], q["dir"], pv)
                        q["fees"] += q["q2"] * (broker + exch); q["q2"] = 0
                        ag_close(b["close"], b["time"], "закрепление за EMA20")
                elif q["t1hit"] and cross and q["q2"] > 0:
                    q["pnl"] += _pnl(q["q2"], b["close"], q["entry"], q["dir"], pv)
                    q["fees"] += q["q2"] * (broker + exch); q["q2"] = 0
                    ag_close(b["close"], b["time"], "закрепление за EMA20")
        if not AG["pos"]:
            pd = AG["pending"]
            if pd:
                killed = (b["low"] <= pd["stop"]) if pd["dir"] == "long" else (b["high"] >= pd["stop"])
                touched = (b["low"] <= pd["mid"]) if pd["dir"] == "long" else (b["high"] >= pd["mid"])
                if killed:
                    AG["pending"] = None; ag_log("заявка отменена: ушли за экстремум")
                elif touched and ctx.ins(b["time"]):
                    entry = pd["mid"]; stop = pd["stop"]
                    risk = (entry - stop) if pd["dir"] == "long" else (stop - entry)
                    risk1 = risk * pv
                    qty = int((cap * rp / 100.0) // risk1) if risk1 > 0 else 0
                    if margin > 0 and qty > 0: qty = min(qty, int(cap // margin))
                    if risk > 0 and qty >= 1:
                        q1 = 0 if qty == 1 else (qty + 1) // 2
                        q2 = qty - q1
                        jid = journal_open(sym, pd["dir"], round(entry, 6), round(stop, 6), 0,
                                           "Тест1 · онлайн · %d контр. · вход по тесту середины · выход по EMA20" % qty, qty)
                        AG["pos"] = {"dir": pd["dir"], "entry": entry, "stop": stop, "risk": risk,
                                     "qty": qty, "q1": q1, "q2": q2, "pnl": 0.0,
                                     "fees": qty * (broker + (0 if mk_in else exch)),
                                     "risk_rub": risk1 * qty, "t1hit": False, "be": False,
                                     "jid": jid, "time": b["time"]}
                        AG["opened"] += 1
                        ag_log("ВХОД %s %d контр. @ %s, стоп %s" % (pd["dir"], qty, round(entry, 2), round(stop, 2)))
                    elif qty < 1:
                        ag_log("сигнал пропущен: капитала не хватает на 1 контракт")
                    AG["pending"] = None
                else:
                    pd["left"] -= 1
                    if pd["left"] <= 0:
                        AG["pending"] = None; ag_log("заявка истекла: тест середины не пришёл")
            if not AG["pending"]:
                s = sig.get(prev_t)
                if s:
                    AG["pending"] = {"dir": s["dir"], "mid": s["mid"], "stop": s["stop"], "left": retest}
                    ag_log("сигнал %s, ждём тест середины %s" % (s["dir"], round(s["mid"], 2)))
        AG["cursor"] = b["time"]

def ag_loop():
    while True:
        if AG["running"]:
            try:
                ag_step(); AG["error"] = None
            except Exception as e:
                AG["error"] = str(e)[:160]
        time.sleep(15)

threading.Thread(target=ag_loop, daemon=True).start()

@app.route("/api/version")
def api_version():
    return jsonify({"version": VERSION, "active": ACTIVE, "strategy": STRATEGY})

@app.route("/api/lag")
def api_lag():
    now = int(time.time())
    out = {"local_time": now,
           "bars_ws": {"ok": BARS["ok"], "sym": BARS["sym"], "tf": BARS["tf"],
                       "msgs": BARS["n"], "err": BARS["err"]}}
    with LOCK:
        m = LIVE.get(FOCUS["symbol"], {}).get(FOCUS["tf"], {})
        out["ws_last"] = max(m) if m else None
        out["ws_age_sec"] = (now - max(m)) if m else None
    try:
        cs = live_candles(FOCUS["symbol"], FOCUS["tf"])
        out["chart_bars"] = len(cs)
        out["chart_last"] = cs[-1]["time"] if cs else None
        out["chart_age_sec"] = (now - cs[-1]["time"]) if cs else None
    except Exception as e:
        out["err"] = str(e)[:120]
    return jsonify(out)

@app.route("/api/meta")
def meta():
    return jsonify({"symbols": ACTIVE, "tf_names": TF_NAMES, "agg_tfs": AGG_TFS, "agg_names": AGG_NAMES,
                    "strategy": STRATEGY, "money": DEF_MONEY, "filters": DEF_FILT, "ema": EMA_PERIOD,
                    "version": VERSION})

@app.route("/api/focus", methods=["POST"])
def focus():
    d = request.get_json(force=True)
    if d.get("symbol") in ACTIVE: FOCUS["symbol"] = d["symbol"]
    try:
        tf = int(d.get("tf"))
        if tf in TFS: FOCUS["tf"] = tf
    except (TypeError, ValueError): pass
    bars_resub()
    return jsonify({"ok": True})

@app.route("/api/candles")
def candles():
    s = request.args.get("symbol", ACTIVE[0])
    try: tf = int(request.args.get("tf", 300))
    except ValueError: tf = 300
    return jsonify(live_candles(s, tf))

@app.route("/api/delta")
def delta():
    s = request.args.get("symbol", ACTIVE[0])
    try: tf = int(request.args.get("tf", 300))
    except ValueError: tf = 300
    with LOCK:
        bk = dict(DELTA.setdefault(s, new_state())["buckets"].get(tf, {}))
    return jsonify([{"time": k, "delta": v} for k, v in sorted(bk.items())])

@app.route("/api/status")
def status():
    s = FOCUS["symbol"]
    with LOCK:
        n = DELTA.get(s, {}).get("n", 0)
    q = AG["pos"]
    pos = None
    if q:
        pos = {"dir": q["dir"], "entry": q["entry"], "stop": q["stop"], "be": q["be"],
               "t1hit": q["t1hit"], "qty": q["qty"],
               "pnl": round(q["pnl"] - q["fees"], 0),
               "real": round((q["pnl"] - q["fees"]) / q["risk_rub"], 2) if q["risk_rub"] else 0}
    return jsonify({"ws": WSOK["connected"], "trades": n, "saved": WSOK["saved"],
                    "bars": {"ok": BARS["ok"], "n": BARS["n"], "err": BARS["err"]},
                    "agent": {"running": AG["running"], "symbol": AG["symbol"], "tf": AG["tf"],
                              "opened": AG["opened"], "closed": AG["closed"], "log": AG["log"][-12:],
                              "pending": AG["pending"], "error": AG["error"], "pos": pos}})

@app.route("/api/history/data")
def history_data():
    force = request.args.get("force") == "1"
    if force:
        HIST["ready"] = False; HIST["data"] = None; HIST["error"] = None
    ensure_hist(force)
    if not HIST["ready"]:
        return jsonify({"ready": False, "running": HIST["running"], "done": HIST["done"],
                        "total": HIST["total"], "log": HIST["log"][-6:], "error": HIST["error"]})
    a, b = hist_range()
    d = HIST["data"]
    dm = {}
    try:
        c = get_db()
        for code in set(d.get("sources", [])):
            for r in c.execute("SELECT time,delta FROM delta_bars WHERE symbol=? AND tf=? AND time BETWEEN ? AND ?",
                               (code, BASE_TF, a, b)).fetchall():
                dm[r["time"]] = r["delta"]
        c.close()
    except Exception: pass
    return jsonify({"ready": True, "symbol": d["symbol"], "candles": d["candles"], "rolls": d["rolls"],
                    "contracts": d["contracts"], "base_tf": BASE_TF,
                    "delta": [{"time": k, "delta": v} for k, v in sorted(dm.items())],
                    "from": datetime.fromtimestamp(a, MSK).strftime("%d.%m.%Y"),
                    "to": datetime.fromtimestamp(b, MSK).strftime("%d.%m.%Y")})

@app.route("/api/history/run", methods=["POST"])
def history_run():
    if not HIST["ready"] or not HIST["data"]:
        return jsonify({"error": "история ещё не загружена"}), 400
    d = request.get_json(force=True)
    p = dict(P0)
    M = dict(DEF_MONEY); M.update(d.get("money", {}))
    F = dict(DEF_FILT)
    fr = d.get("filters", {})
    F.update({k: v for k, v in fr.items() if k in ("max_stop", "adapt_stop")})
    F["ex_days"] = parse_int_list(fr.get("ex_days", F["ex_days"]), DEF_FILT["ex_days"])
    F["ex_hours"] = parse_int_list(fr.get("ex_hours", F["ex_hours"]), DEF_FILT["ex_hours"])
    setting("money", json.dumps(M)); setting("filters", json.dumps(F))
    res = backtest(HIST["data"]["candles"], p, M, F)
    return jsonify({"trades": res["trades"], "stats": stats_of(res["trades"]),
                    "money": res["money"], "bars": len(HIST["data"]["candles"]), "strategy": STRATEGY})

@app.route("/api/agent/start", methods=["POST"])
def agent_start():
    d = request.get_json(force=True)
    M = dict(DEF_MONEY); M.update(d.get("money", {}))
    F = dict(DEF_FILT)
    fr = d.get("filters", {})
    F.update({k: v for k, v in fr.items() if k in ("max_stop", "adapt_stop")})
    F["ex_days"] = parse_int_list(fr.get("ex_days", F["ex_days"]), DEF_FILT["ex_days"])
    F["ex_hours"] = parse_int_list(fr.get("ex_hours", F["ex_hours"]), DEF_FILT["ex_hours"])
    setting("money", json.dumps(M)); setting("filters", json.dumps(F))
    sym = d.get("symbol") if d.get("symbol") in ACTIVE else FOCUS["symbol"]
    AG.update(running=True, symbol=sym, tf=300, p=dict(P0), filt=F, cursor=0, pending=None, pos=None,
              opened=0, closed=0, error=None)
    AG["log"] = []
    ag_log("Тест1 запущена на %s (5м) · выходные и обед выкл · выход по EMA20" % sym)
    return jsonify({"ok": True})

@app.route("/api/agent/stop", methods=["POST"])
def agent_stop():
    AG["running"] = False
    ag_log("остановлена пользователем")
    return jsonify({"ok": True})

@app.route("/api/trades", methods=["GET"])
def trades_get():
    c = get_db(); rows = c.execute("SELECT * FROM trades ORDER BY id DESC").fetchall(); c.close()
    return jsonify([dict(r) for r in rows])

@app.route("/api/trades/<int:tid>/close", methods=["POST"])
def trades_close(tid):
    d = request.get_json(force=True); px = float(d.get("exit_price"))
    c = get_db(); r = c.execute("SELECT * FROM trades WHERE id=?", (tid,)).fetchone()
    if r:
        risk = abs(r["entry"] - r["stop"]) or 1
        rr = ((px - r["entry"]) if r["direction"] == "long" else (r["entry"] - px)) / risk
        c.execute("UPDATE trades SET status='closed', exit_price=?, result_r=? WHERE id=?", (px, round(rr, 2), tid))
        c.commit()
    c.close(); return jsonify({"ok": True})

@app.route("/api/trades/<int:tid>", methods=["DELETE"])
def trades_del(tid):
    c = get_db(); c.execute("DELETE FROM trades WHERE id=?", (tid,)); c.commit(); c.close()
    return jsonify({"ok": True})

@app.route("/api/trades/clear", methods=["POST"])
def trades_clear():
    c = get_db(); c.execute("DELETE FROM trades"); c.commit(); c.close()
    return jsonify({"ok": True})

APP_HTML = r"""<!DOCTYPE html>
<html lang="ru">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>MOEX Terminal · Тест1</title>
<script src="https://cdn.plot.ly/plotly-2.35.2.min.js"></script>
<style>
  :root{
    --paper:#fff; --surface:#fbfbfa; --sunken:#f2f2ef; --line:#c9c9c9; --grid:#ececec;
    --ink:#000; --muted:#5a5a5a; --chrome:#0b0b0d; --chrome2:#17171a; --chrome-line:#2c2c31; --chrome-ink:#f2f2f2;
    --up:#1e9e3e; --dn:#e02020; --accent:#2f9e44; --accent-hi:#37b451; --info:#1f77b4; --warn:#c8860d; --violet:#6c4bd8;
    --up-soft:#e5f6e9; --dn-soft:#fdeaea; --info-soft:#e8f1fb; --warn-soft:#fdf3e2; --violet-soft:#efeafc;
  }
  *{box-sizing:border-box}
  html,body{height:100%}
  body{margin:0;background:var(--paper);color:var(--ink);font-family:"Segoe UI",Arial,sans-serif;font-size:13px}
  ::-webkit-scrollbar{width:11px;height:11px}
  ::-webkit-scrollbar-track{background:var(--sunken);border-left:1px solid var(--line)}
  ::-webkit-scrollbar-thumb{background:linear-gradient(180deg,#9a9a9a,#6f6f6f);border:2px solid var(--sunken);border-radius:7px}
  ::-webkit-scrollbar-thumb:hover{background:linear-gradient(180deg,var(--accent-hi),var(--accent))}
  nav{position:sticky;top:0;z-index:60;display:flex;gap:6px;align-items:center;padding:7px 10px;background:var(--chrome);border-bottom:1px solid #000}
  nav .brand{color:#fff;font-weight:700;letter-spacing:.5px;margin-right:10px;font-size:13px;white-space:nowrap}
  nav .brand em{color:var(--accent-hi);font-style:normal}
  nav button{background:var(--chrome2);color:var(--chrome-ink);border:1px solid var(--chrome-line);border-radius:4px;padding:6px 14px;font-size:13px;cursor:pointer}
  nav button:hover{background:#232329}
  nav button.active{background:var(--accent);border-color:var(--accent);color:#fff;font-weight:600}
  nav .spacer{flex:1}
  nav .snd.off{color:#ff9d9d;border-color:#5a2b2b}
  nav .status{color:#9fd89f;font-size:12px;font-variant-numeric:tabular-nums;white-space:nowrap}
  nav .status.bad{color:#ff9d9d}
  header{display:flex;flex-wrap:wrap;gap:6px;align-items:center;padding:6px 10px;background:var(--chrome);border-bottom:1px solid #000}
  select,button,input{background:var(--chrome2);color:var(--chrome-ink);border:1px solid var(--chrome-line);border-radius:4px;padding:5px 9px;font-size:12px;font-family:inherit}
  header button{cursor:pointer}
  header button.on{background:var(--accent);border-color:var(--accent);color:#fff}
  header label{color:#bdbdbd;font-size:12px;display:flex;gap:4px;align-items:center;cursor:pointer}
  header input[type=checkbox]{accent-color:var(--accent)}
  #info{margin-left:auto;color:#e8e8e8;font-size:12px;font-variant-numeric:tabular-nums}
  .strip{display:flex;flex-wrap:wrap;gap:10px;align-items:center;padding:8px 10px;background:linear-gradient(90deg,#101014,#17171a 60%,#101014);border-bottom:1px solid #000}
  .strip .go{background:var(--accent);border-color:var(--accent);color:#fff;font-weight:700;padding:6px 14px;cursor:pointer}
  .strip .go:hover{background:var(--accent-hi)}
  .strip .stop{background:#2a1618;border-color:#5a2b2b;color:#ff9d9d;cursor:pointer;padding:6px 12px}
  .strip .tagname{color:#fff;font-weight:700;font-size:12px;padding:3px 9px;border:1px solid var(--accent);border-radius:11px;background:rgba(47,158,68,.16)}
  .strip .rule{color:#9a9a9a;font-size:11px}
  #chartWrap{position:relative;background:#fff}
  #chart{width:100%;height:calc(100vh - 120px);min-height:360px}
  .cross{position:absolute;inset:0;width:100%;height:100%;pointer-events:none;z-index:5}
  .ch-badge{position:absolute;pointer-events:none;z-index:6;background:#000;color:#fff;font-size:11px;padding:2px 6px;border-radius:2px;white-space:nowrap;display:none;font-variant-numeric:tabular-nums}
  .fsbtn{position:absolute;right:8px;bottom:8px;z-index:20;width:34px;height:34px;border-radius:9px;
   background:linear-gradient(160deg,#1b1b20,#0b0b0d);color:#f2f2f2;border:1px solid var(--chrome-line);
   cursor:pointer;font-size:15px;line-height:1;display:flex;align-items:center;justify-content:center;
   box-shadow:0 3px 10px rgba(0,0,0,.35);transition:transform .12s,border-color .15s,color .15s}
  .fsbtn:hover{border-color:var(--accent);color:var(--accent-hi);transform:scale(1.06)}
  .fsbtn:active{transform:scale(.94)}
  .axzone{position:absolute;z-index:14;background:transparent;transition:background .15s}
  .axzone:hover{background:rgba(47,158,68,.09)}
  .axzone.x{left:8px;right:78px;bottom:0;height:30px;cursor:ew-resize}
  .axzone.y{right:0;width:78px;top:26px;bottom:30px;cursor:ns-resize}
  #chartWrap:fullscreen,#chartWrap.maximized{background:#fff}
  #chartWrap:fullscreen #chart,#chartWrap.maximized #chart{height:100vh!important}
  .chartBox:fullscreen #hchart,.chartBox.maximized #hchart{height:100vh!important}
  .chartBox:fullscreen,.chartBox.maximized{border:0;border-radius:0}
  .maximized{position:fixed!important;inset:0!important;z-index:300;margin:0!important}
  body.noscroll{overflow:hidden}
  .wrap{padding:14px;max-width:1360px;margin:0 auto}
  .card{background:var(--paper);border:1px solid var(--line);border-radius:7px;padding:14px;margin-bottom:14px;box-shadow:0 1px 2px rgba(0,0,0,.06)}
  .card h3{margin:0 0 10px;font-size:14px;border-left:3px solid var(--accent);padding-left:8px;display:flex;align-items:center;gap:8px;flex-wrap:wrap}
  .card h3 .tag{font-size:11px;font-weight:600;color:var(--muted);background:var(--surface);border:1px solid var(--line);border-radius:10px;padding:1px 8px}
  .card h3 .grow{flex:1}
  .row{display:flex;flex-wrap:wrap;gap:10px;align-items:center}
  button.run{background:var(--accent);border-color:var(--accent);color:#fff;font-weight:700;padding:8px 18px;cursor:pointer}
  button.run:hover{background:var(--accent-hi)}
  button.run:disabled{opacity:.5;cursor:progress}
  button.ghost{background:#fff;color:#000;border:1px solid var(--line);cursor:pointer}
  button.ghost:hover{border-color:var(--accent);color:var(--accent)}
  button.ghost.on{background:var(--accent);border-color:var(--accent);color:#fff}
  button.mini{padding:4px 9px;font-size:11px}
  button.danger{background:#fff;color:var(--dn);border:1px solid var(--dn);cursor:pointer}
  button.danger:hover{background:var(--dn-soft)}
  table{width:100%;border-collapse:collapse;font-size:12px;font-variant-numeric:tabular-nums}
  th,td{padding:6px;border-bottom:1px solid var(--grid);text-align:right;white-space:nowrap}
  th:first-child,td:first-child{text-align:left}
  th{color:var(--muted);font-weight:600;background:var(--surface);position:sticky;top:0;z-index:2}
  #h_trades tbody tr{cursor:pointer}
  #h_trades tbody tr:hover{background:var(--info-soft)}
  #h_trades tbody tr.sel{background:var(--up-soft);box-shadow:inset 3px 0 0 var(--accent)}
  .win{color:var(--up);font-weight:600} .loss{color:var(--dn);font-weight:600}
  .stats{display:flex;flex-wrap:wrap;gap:12px;font-size:13px}
  .stats span{background:var(--surface);border:1px solid var(--line);border-radius:6px;padding:6px 10px}
  .stats b{font-size:15px}
  .grid-params{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:10px;margin-top:10px}
  .grid-params label{display:flex;flex-direction:column;gap:3px;font-size:12px;color:var(--muted)}
  .grid-params input,.grid-params select{background:#fff;color:#000;border:1px solid var(--line)}
  .grid-params label.chk{flex-direction:row;align-items:center;gap:6px;color:#000}
  .toggleline{display:flex;gap:16px;flex-wrap:wrap;margin-top:10px;align-items:center}
  .toggleline label{display:flex;gap:6px;align-items:center;font-size:12px;cursor:pointer}
  .toggleline input[type=checkbox]{accent-color:var(--accent)}
  .box{border:1px dashed var(--line);border-radius:6px;padding:10px;margin-top:10px;background:var(--surface);font-size:12px;color:var(--muted);white-space:pre-wrap;font-variant-numeric:tabular-nums}
  .box.err{border-color:var(--dn);background:var(--dn-soft);color:#8a1414}
  .box.ok{border-color:var(--up);background:var(--up-soft);color:#12602a}
  .box.warn{border-color:var(--warn);background:var(--warn-soft);color:#7a5106}
  .pill{display:inline-block;padding:2px 10px;border-radius:10px;font-size:11px;font-weight:600}
  .pill.on{background:var(--up-soft);color:var(--up);border:1px solid var(--up)}
  .pill.off{background:var(--dn-soft);color:var(--dn);border:1px solid var(--dn)}
  .pill.info{background:var(--info-soft);color:var(--info);border:1px solid var(--info)}
  .pill.warn{background:var(--warn-soft);color:var(--warn);border:1px solid var(--warn)}
  .pill.violet{background:var(--violet-soft);color:var(--violet);border:1px solid var(--violet)}
  .note{font-size:11px;color:var(--muted);margin-top:6px;line-height:1.55}
  .chartBox{position:relative;background:#fff;border:1px solid var(--line);border-radius:6px;overflow:hidden;margin-top:10px}
  #hchart{width:100%;height:62vh;min-height:400px}
  #hEquity,#hEquityRub{width:100%;height:190px}
  .chartbar{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin-bottom:8px}
  .chartbar .grow{flex:1}
  .tfbar{display:flex;gap:4px}
  .legend{display:flex;gap:14px;flex-wrap:wrap;font-size:11px;color:var(--muted);margin-top:8px}
  .legend span{display:flex;gap:5px;align-items:center}
  .sw{width:10px;height:10px;border-radius:2px;display:inline-block}
  .scroll{max-height:340px;overflow:auto;border:1px solid var(--line);border-radius:6px}
  .prog{height:9px;background:var(--sunken);border:1px solid var(--line);border-radius:5px;overflow:hidden;margin-top:8px}
  .prog i{display:block;height:100%;width:0;background:linear-gradient(90deg,var(--accent),var(--info),var(--violet));transition:width .3s}
  .poscard{display:flex;flex-wrap:wrap;gap:10px;margin-top:10px}
  .poscard div{background:var(--surface);border:1px solid var(--line);border-radius:6px;padding:6px 10px;font-size:12px}
  .poscard b{display:block;font-size:14px}
  .empty{padding:40px 18px;text-align:center;color:var(--muted)}
  .empty b{display:block;color:var(--ink);font-size:15px;margin-bottom:6px}
  .insp-ctrl{display:flex;flex-wrap:wrap;gap:14px;align-items:flex-start;padding:10px 12px;margin-bottom:12px;background:linear-gradient(135deg,#f7f9fc,#eef2f7);border:1px solid var(--line);border-radius:8px}
  .insp-cg{display:flex;flex-wrap:wrap;gap:10px;align-items:center}
  .insp-toggles{gap:8px}
  .insp-chk{display:flex;gap:5px;align-items:center;font-size:11.5px;cursor:pointer;color:#2c3138;background:#fff;border:1px solid var(--line);border-radius:14px;padding:3px 9px;transition:border-color .15s,box-shadow .15s}
  .insp-chk:hover{border-color:var(--info);box-shadow:0 0 0 2px rgba(31,119,180,.10)}
  .insp-chk input{accent-color:var(--info);margin:0}
  .insp-rng{display:flex;gap:7px;align-items:center;font-size:11.5px;color:#4a5058}
  .insp-rng input[type=range]{width:96px;accent-color:var(--violet);background:none;border:none;padding:0}
  .insp-rng b{min-width:30px;text-align:right;font-variant-numeric:tabular-nums;color:#1b1f24}
  .insp-sel{display:flex;gap:6px;align-items:center;font-size:11.5px;color:#4a5058}
  .insp-sel select{background:#fff;color:#000;border:1px solid var(--line);padding:3px 7px;font-size:11.5px}
  .insp-acts{margin-left:auto}
  .insp-grid{display:grid;grid-template-columns:360px 1fr;gap:16px;align-items:start}
  .insp-ladder{width:100%;height:auto;display:block}
  .insp-scroll{max-height:260px;overflow:auto;border:1px solid var(--line);border-radius:7px}
  .insp-scroll::-webkit-scrollbar{width:10px;height:10px}
  .insp-scroll::-webkit-scrollbar-track{background:#eef2f7;border-left:1px solid var(--line)}
  .insp-scroll::-webkit-scrollbar-thumb{background:linear-gradient(180deg,var(--info),var(--violet));border:2px solid #eef2f7;border-radius:6px}
  .insp-tbl{width:100%;border-collapse:collapse;font-size:12px;font-variant-numeric:tabular-nums}
  .insp-tbl th{background:#f4f7fa;color:#5a6068;font-weight:600;text-align:right;padding:6px 8px;position:sticky;top:0;z-index:2}
  .insp-tbl th:first-child,.insp-tbl td:first-child{text-align:left}
  .insp-tbl td{padding:7px 8px;border-bottom:1px solid var(--grid);text-align:right;white-space:nowrap}
  .insp-tbl td i{display:inline-block;width:9px;height:9px;border-radius:2px;margin-right:7px;vertical-align:middle}
  .insp-tbl tr.insp-off td{color:#9aa1a9}
  .insp-chips{display:flex;flex-wrap:wrap;gap:9px;margin-top:11px}
  .insp-chips span{background:var(--surface);border:1px solid var(--line);border-radius:6px;padding:5px 9px;font-size:11px;color:#5a6068}
  .insp-chips b{display:block;font-size:13.5px;color:#14181d;margin-top:2px}
  .insp-empty{padding:26px 16px;text-align:center;color:var(--muted);border:1px dashed var(--line);border-radius:8px;background:var(--surface)}
  .insp-empty b{display:block;color:var(--ink);font-size:14px;margin-bottom:6px}
  .insp-toast{position:fixed;left:50%;bottom:26px;transform:translate(-50%,14px);z-index:400;background:linear-gradient(135deg,#101418,#1d2430);color:#eaf2ff;border:1px solid var(--info);padding:9px 16px;border-radius:9px;font-size:12.5px;opacity:0;pointer-events:none;transition:opacity .2s,transform .2s;box-shadow:0 8px 26px rgba(0,0,0,.35)}
  .insp-toast.on{opacity:1;transform:translate(-50%,0)}
  @media (max-width:900px){.insp-grid{grid-template-columns:1fr}.insp-acts{margin-left:0}}
  @media (max-width:760px){
    nav{flex-wrap:wrap} nav .status{width:100%;order:9}
    #chart{height:calc(100vh - 200px)}
    #hchart{height:54vh;min-height:320px}
    .stats span{flex:1 1 44%}
  }
</style>
</head>
<body>
<nav>
  <span class="brand">MOEX <em>TERMINAL</em></span>
  <button id="tabChart" class="active">График</button>
  <button id="tabHistory">История</button>
  <button id="tabTrades">Сделки</button>
  <span class="spacer"></span>
  <button class="snd" id="sndBtn">🔔 Звук вкл</button>
  <span class="status" id="wsStatus">WS: …</span>
</nav>

<header id="chartControls">
  <select id="symbol"></select>
  <span id="tfs">
    <button data-tf="60">1м</button><button data-tf="300" class="on">5м</button>
    <button data-tf="3600">1ч</button><button data-tf="14400">4ч</button><button data-tf="86400">1д</button>
  </span>
  <span><button id="typeBar" class="on">Bars</button><button id="typeCandle">Candles</button></span>
  <label><input type="checkbox" id="auto" checked> auto</label>
  <span id="info"></span>
</header>

<div class="strip" id="agentStrip">
  <span class="tagname">Стратегия Тест1</span>
  <button class="go" id="agStart">▶ Запустить стратегию</button>
  <button class="stop" id="agStop">■ Стоп</button>
  <span class="pill off" id="agPill">остановлена</span>
  <span class="rule">выход: стоп → касание EMA20 (50%) → закрепление за EMA20 (остаток) · сб/вс и 13–15 МСК выключены</span>
</div>

<div id="chartWrap">
  <div id="chart"></div>
  <svg class="cross" id="crosshair">
    <line id="chV" stroke="#000" stroke-width="1" stroke-dasharray="4,3" visibility="hidden"></line>
    <line id="chH" stroke="#000" stroke-width="1" stroke-dasharray="4,3" visibility="hidden"></line>
  </svg>
  <div class="ch-badge" id="chPrice"></div><div class="ch-badge" id="chTime"></div>
  <div class="axzone x" id="axX" title="Тяни влево-вправо — масштаб времени. Двойной клик — весь диапазон"></div>
  <div class="axzone y" id="axY" title="Тяни вверх-вниз — масштаб шкалы. Двойной клик — автоскейл"></div>
  <button class="fsbtn" id="fsChart" title="Во весь экран">⛶</button>
</div>

<div id="agentPanel" class="wrap" style="padding-top:10px">
  <div class="card">
    <h3>Онлайн-сделки <span class="tag" id="agSym">—</span></h3>
    <div class="poscard" id="agPos"></div>
    <div class="box" id="agLog">Стратегия остановлена.</div>
  </div>
</div>

<div id="historyWrap" class="wrap" style="display:none">
  <div class="card">
    <h3>Стратегия Тест1 <span class="tag" id="h_runTag">не запущена</span> <span class="pill violet">EMA20 · сб/вс и обед выкл</span></h3>
    <div class="row">
      <button class="run" id="h_run">▶ Запуск</button>
      <button class="ghost" id="h_clear">Убрать сделки</button>
      <label style="display:flex;gap:6px;align-items:center;font-size:12px;cursor:pointer"><input type="checkbox" id="h_auto" checked> авто-пересчёт при изменении фильтров и капитала</label>
    </div>
    <h3 style="margin-top:14px">Фильтры</h3>
    <div class="grid-params">
      <label>Дни-исключения (0=Пн…6=Вс)<input type="text" id="f_days" value="5,6"></label>
      <label>Часы-исключения (МСК)<input type="text" id="f_hours" value="13,14,15"></label>
      <label>Макс. стоп, пунктов (0=выкл)<input type="number" id="f_maxstop" step="5" value="110"></label>
      <label>Макс. стоп × медианы 240 (0=выкл)<input type="number" id="f_adapt" step="0.1" value="0"></label>
    </div>
    <div class="note">Сигналы стратегии зафиксированы: перебой объёма, поглощение 1–4 баров, вход на тесте середины, стоп за экстремум. Выход: пока цена выше EMA20 (лонг) — держим; 50% на касании EMA20 и стоп в б/у; остаток когда цена закрылась за EMA20.</div>
    <h3 style="margin-top:14px">Капитал и риск <span class="tag">RTS: пункт ≈ 1,45 ₽, шаг 10 п.</span></h3>
    <div class="grid-params">
      <label>Капитал, ₽<input type="number" id="m_cap" step="1000" value="300000"></label>
      <label>Риск на сделку, %<input type="number" id="m_risk" step="0.1" value="2"></label>
      <label>Стоимость пункта, ₽<input type="number" id="m_pv" step="0.01" value="1.45"></label>
      <label>Шаг цены, пунктов<input type="number" id="m_tick" step="1" value="10"></label>
      <label>ГО за контракт, ₽<input type="number" id="m_go" step="100" value="15000"></label>
      <label>Комиссия брокера, ₽/контр.<input type="number" id="m_brk" step="0.01" value="0.1"></label>
      <label>Биржевой сбор тейкер, ₽<input type="number" id="m_exch" step="0.1" value="2"></label>
      <label>Проскальзывание, пунктов<input type="number" id="m_slip" step="1" value="0"></label>
      <label class="chk"><input type="checkbox" id="m_mkin" checked> вход мейкером (сбор 0)</label>
      <label class="chk"><input type="checkbox" id="m_mktg" checked> тейки мейкером (сбор 0)</label>
      <label class="chk"><input type="checkbox" id="m_comp" checked> сложный процент</label>
    </div>
  </div>

  <div class="card">
    <h3>RTS · вся история 2026 <span class="tag" id="h_range">—</span> <span class="tag" id="h_contracts">—</span> <span class="tag" id="h_tag">—</span></h3>
    <div class="chartbar">
      <span class="tfbar" id="h_tfs"></span>
      <span class="pill info" id="h_bars">баров: 0</span>
      <span class="pill warn" id="h_rolls">склеек: 0</span>
      <span class="grow"></span>
      <button class="ghost mini" data-zoom="all">Весь год</button>
      <button class="ghost mini" data-zoom="90">3 мес</button>
      <button class="ghost mini" data-zoom="30">1 мес</button>
      <button class="ghost mini" id="h_reload">↻ Обновить данные</button>
    </div>
    <div class="toggleline">
      <label><input type="checkbox" id="h_showRolls" checked> линии склейки контрактов</label>
      <label><input type="checkbox" id="h_showEma" checked> EMA20</label>
      <label><input type="checkbox" id="h_showAll" checked> все сделки на графике</label>
      <label><input type="checkbox" id="h_zoomSel" checked> приближать к выбранной сделке</label>
      <label><input type="checkbox" id="h_labels" checked> подписи ТВХ / ВЫХ</label>
      <button class="ghost mini" id="h_csv">⬇ CSV сделок</button>
    </div>
    <div class="prog"><i id="h_prog"></i></div>
    <div class="box" id="h_status">Загружаю историю RTS за 2026 год…</div>
    <div class="chartBox" id="hBox">
      <div id="hchart"></div>
      <svg class="cross" id="hcross">
        <line id="hchV" stroke="#000" stroke-width="1" stroke-dasharray="4,3" visibility="hidden"></line>
        <line id="hchH" stroke="#000" stroke-width="1" stroke-dasharray="4,3" visibility="hidden"></line>
      </svg>
      <div class="ch-badge" id="hchPrice"></div><div class="ch-badge" id="hchTime"></div>
      <div class="axzone x" id="haxX" title="Тяни влево-вправо — масштаб времени. Двойной клик — весь год"></div>
      <div class="axzone y" id="haxY" title="Тяни вверх-вниз — масштаб шкалы. Двойной клик — автоскейл"></div>
      <button class="fsbtn" id="fsHist" title="Во весь экран">⛶</button>
      <div class="empty" id="h_empty"><b>Идёт загрузка</b>Первый раз история качается с брокера, дальше хранится локально и открывается мгновенно.</div>
    </div>
    <div class="legend">
      <span><i class="sw" style="background:#000"></i>бары / объём</span>
      <span><i class="sw" style="background:var(--violet)"></i>EMA20</span>
      <span><i class="sw" style="background:var(--up)"></i>Long / прибыль</span>
      <span><i class="sw" style="background:var(--dn)"></i>Short / убыток</span>
      <span><i class="sw" style="background:var(--warn)"></i>склейка / стоп</span>
      <span><i class="sw" style="background:var(--info)"></i>выбранная сделка</span>
    </div>
  </div>

  <div class="card">
    <h3>Результаты стратегии <span class="tag" id="h_resTag">—</span></h3>
    <div class="box" id="h_runStatus">Нажми «Запуск» вверху — стратегия пройдёт по всему 2026 году.</div>
    <div class="stats" id="h_money" style="margin-top:12px"></div>
    <div class="stats" id="h_stats" style="margin-top:10px"></div>
    <div id="hEquityRub" style="margin-top:12px"></div>
    <div id="hEquity" style="margin-top:12px"></div>
    <div class="scroll" style="margin-top:12px">
      <table id="h_trades"><thead><tr><th>#</th><th>Вход</th><th>Напр.</th><th>Цена</th><th>Стоп</th><th>T1 EMA</th><th>T2 EMA</th><th>Выход</th><th>Баров</th><th>Контр.</th><th>₽</th><th>R</th></tr></thead><tbody></tbody></table>
    </div>
  </div>
</div>

<div id="tradesWrap" class="wrap" style="display:none">
  <div class="card"><h3>Статистика <span class="tag">онлайн-сделки стратегии Тест1</span></h3><div class="stats" id="j_stats"></div></div>
  <div class="card">
    <h3>Журнал сделок</h3>
    <div class="chartbar">
      <input type="text" id="j_search" placeholder="поиск по инструменту / заметке" style="background:#fff;color:#000;border:1px solid var(--line);min-width:220px">
      <select id="j_filter" style="background:#fff;color:#000;border:1px solid var(--line)">
        <option value="all">все</option><option value="open">открытые</option><option value="closed">закрытые</option>
        <option value="long">Long</option><option value="short">Short</option>
      </select>
      <select id="j_sort" style="background:#fff;color:#000;border:1px solid var(--line)">
        <option value="new">сначала новые</option><option value="old">сначала старые</option><option value="r">по результату R</option>
      </select>
      <span class="grow"></span>
      <button class="danger mini" id="j_clear">Очистить журнал</button>
    </div>
    <div class="scroll" style="max-height:520px">
      <table id="j_table"><thead><tr><th>Дата</th><th>Инстр.</th><th>Напр.</th><th>Вход</th><th>Стоп</th><th>Выход</th><th>Контр.</th><th>₽</th><th>R</th><th>Статус</th><th>Заметка</th><th></th></tr></thead><tbody></tbody></table>
    </div>
  </div>
</div>

<script>
const $=id=>document.getElementById(id);
const T=(id,v)=>{const e=document.getElementById(id);if(e)e.textContent=v;};
const UP="#1e9e3e",DN="#e02020",INK="#000",ACCENT="#2f9e44",INFO="#1f77b4",WARN="#c8860d",VIOLET="#6c4bd8";
const TFN={60:"1м",300:"5м",3600:"1ч",14400:"4ч",86400:"1д"};
const CFG={responsive:true,displayModeBar:false,scrollZoom:true,doubleClick:"reset"};
const MAXVIEW=2500,WINPAD=500;
let AGGN={300:"5м",900:"15м",1800:"30м",3600:"1ч",14400:"4ч",86400:"1д"},AGGT=[300,900,1800,3600,14400,86400];
let SYMBOLS=[],curSymbol="RIH7",curTf=300,curType="ohlc",curTab="chart";
let chartData=[],chartLabels=[],chartDelta=[],chartEma=[];
let mainAttached=false,histAttached=false,rangeLock=false,hRebuildT=null;
let sound=true,audioCtx=null,lastOpened=0,lastClosed=0;
let H_RUN=false,H_AUTO_T=null,JROWS=[];
const H={ready:false,base:[],rolls:[],contracts:[],tf:3600,data:[],labels:[],deltaBase:{},deltaAgg:{},ema:[],
         view:null,win:null,sd:[],sl:[],sdelta:[],sema:[],sidx:{},baseCount:3,overlayIdx:[],
         trades:[],stats:null,money:null,selected:-1,from:"",to:"",poll:null};

function beep(kind){
  if(!sound)return;
  try{
    if(!audioCtx)audioCtx=new (window.AudioContext||window.webkitAudioContext)();
    const t=audioCtx.currentTime,o=audioCtx.createOscillator(),g=audioCtx.createGain();
    o.connect(g);g.connect(audioCtx.destination);o.type="triangle";
    const f=kind==="open"?520:kind==="win"?740:300;
    o.frequency.setValueAtTime(f,t);
    o.frequency.exponentialRampToValueAtTime(kind==="win"?1180:kind==="open"?880:180,t+0.16);
    g.gain.setValueAtTime(0.0001,t);
    g.gain.exponentialRampToValueAtTime(0.16,t+0.02);
    g.gain.exponentialRampToValueAtTime(0.0001,t+0.3);
    o.start(t);o.stop(t+0.32);
  }catch(e){}
}
$("sndBtn").onclick=()=>{sound=!sound;
  $("sndBtn").textContent=sound?"🔔 Звук вкл":"🔇 Звук выкл";
  $("sndBtn").classList.toggle("off",!sound);
  if(sound)beep("open");};

function p2(n){return n<10?"0"+n:n;}
function fmtTs(ts,tf){const d=new Date(ts*1000);
 const dd=p2(d.getDate()),mm=p2(d.getMonth()+1),yy=String(d.getFullYear()).slice(2),hh=p2(d.getHours()),mi=p2(d.getMinutes());
 if(tf>=86400)return dd+"."+mm+"."+yy;
 if(tf>=3600)return dd+"."+mm+" "+hh+":00";
 return dd+"."+mm+" "+hh+":"+mi;}
function shortLabel(ts,tf){const d=new Date(ts*1000);
 if(tf>=86400)return p2(d.getDate())+"."+p2(d.getMonth()+1)+"."+String(d.getFullYear()).slice(2);
 if(tf>=3600)return p2(d.getDate())+"."+p2(d.getMonth()+1)+" "+p2(d.getHours())+":00";
 return p2(d.getHours())+":"+p2(d.getMinutes());}
function fmtNum(v){if(v==null||isNaN(v))return "—";
 return Math.abs(v)>=1000?v.toLocaleString("ru-RU",{maximumFractionDigits:0}):(+v).toFixed(Math.abs(v)<10?3:2);}
function money(v){return Math.round(v).toLocaleString("ru-RU");}
function setBox(id,t,k){const e=$(id);if(!e)return;e.className="box"+(k?" "+k:"");e.textContent=t;}
function bucket(t,tf){return tf>=86400?Math.floor((t+10800)/86400)*86400-10800:Math.floor(t/tf)*tf;}
function emaJS(vals,period){
 const k=2/(period+1),out=new Array(vals.length).fill(null);let e=null;
 for(let i=0;i<vals.length;i++){e=(e===null)?vals[i]:vals[i]*k+e*(1-k);if(i>=period-1)out[i]=e;}
 return out;}

function aggregate(bars,tf){
 if(tf===300)return bars;
 const m=new Map();
 for(const b of bars){const k=bucket(b.time,tf),c=m.get(k);
  if(!c)m.set(k,{time:k,open:b.open,high:b.high,low:b.low,close:b.close,volume:b.volume});
  else{c.high=Math.max(c.high,b.high);c.low=Math.min(c.low,b.low);c.close=b.close;c.volume+=b.volume;}}
 return [...m.keys()].sort((a,b)=>a-b).map(k=>m.get(k));}

function buildTicks(data,tf,i0,i1,w){
 const maxT=Math.max(4,Math.floor(w/85)),cand=[];let prev=null;
 for(let i=i0;i<=i1;i++){
  const d=new Date(data[i].time*1000),key=d.getFullYear()+"-"+d.getMonth()+"-"+d.getDate();
  const nd=key!==prev;prev=key;const hh=d.getHours(),mi=d.getMinutes();
  if(tf>=86400){if(nd&&d.getDate()===1)cand.push({i,t:(d.getMonth()+1)+"."+String(d.getFullYear()).slice(2)});}
  else if(tf>=3600){if(nd)cand.push({i,t:p2(d.getDate())+"."+p2(d.getMonth()+1)});else if(hh%6===0)cand.push({i,t:p2(hh)+":00"});}
  else{if(nd)cand.push({i,t:p2(d.getDate())+"."+p2(d.getMonth()+1)});else if(mi===0)cand.push({i,t:p2(hh)+":00"});}}
 if(cand.length<3){cand.length=0;const s=Math.max(1,Math.ceil((i1-i0+1)/6));
  for(let i=i0;i<=i1;i+=s)cand.push({i,t:shortLabel(data[i].time,tf)});}
 let out=cand;
 if(out.length>maxT){const s=Math.ceil(out.length/maxT);out=out.filter((_,k)=>k%s===0);}
 return{vals:out.map(c=>c.i),texts:out.map(c=>c.t)};}

function yRanges(data,delta,i0,i1){
 let pn=Infinity,px=-Infinity,vm=0,dm=0;
 for(let i=i0;i<=i1;i++){const c=data[i];pn=Math.min(pn,c.low);px=Math.max(px,c.high);vm=Math.max(vm,c.volume);
  const d=delta[i];if(d!=null)dm=Math.max(dm,Math.abs(d));}
 if(!isFinite(pn)){pn=0;px=1;}
 const pad=(px-pn)*0.06||1;
 return{price:[pn-pad,px+pad],vol:[0,(vm||1)*1.15],delta:[-(dm||1)*1.15,(dm||1)*1.15]};}

function baseTraces(data,labels,delta,type,name){
 return[
  {x:labels,open:data.map(c=>c.open),high:data.map(c=>c.high),low:data.map(c=>c.low),close:data.map(c=>c.close),
   type:type,increasing:{line:{color:INK,width:1}},decreasing:{line:{color:INK,width:1}},xaxis:"x",yaxis:"y",name:name,hoverinfo:"skip"},
  {x:labels,y:data.map(c=>c.volume),type:"bar",marker:{color:"#111"},xaxis:"x",yaxis:"y2",name:"Volume",hoverinfo:"skip"},
  {x:labels,y:delta,type:"bar",marker:{color:delta.map(v=>v==null?"#ddd":(v>=0?UP:DN))},xaxis:"x",yaxis:"y3",name:"Delta",hoverinfo:"skip"}];}

function emaTrace(labels,ema){
 return {x:labels,y:ema,type:"scatter",mode:"lines",line:{color:VIOLET,width:1.3},xaxis:"x",yaxis:"y",name:"EMA20",hoverinfo:"skip"};}

function baseDecor(data,labels,delta,title){
 const shapes=[],annotations=[];
 [0.40,0.21].forEach(y=>shapes.push({type:"line",xref:"paper",x0:0,x1:1,yref:"paper",y0:y,y1:y,line:{color:INK,width:1}}));
 shapes.push({type:"line",xref:"paper",x0:0,x1:1,yref:"y3",y0:0,y1:0,line:{color:DN,width:1,dash:"dash"}});
 annotations.push({xref:"paper",yref:"paper",x:0.004,y:0.372,xanchor:"left",yanchor:"top",text:"Total Volume_1",showarrow:false,font:{size:11,color:INK}});
 annotations.push({xref:"paper",yref:"paper",x:0.004,y:0.172,xanchor:"left",yanchor:"top",text:"Total Delta_1",showarrow:false,font:{size:11,color:INK}});
 const last=data[data.length-1],ld=delta[delta.length-1];
 annotations.push({xref:"paper",yref:"paper",x:0.004,y:0.995,xanchor:"left",yanchor:"top",text:title,showarrow:false,font:{size:11,color:INK}});
 annotations.push({xref:"paper",x:1,xanchor:"left",yref:"y",y:last.close,text:fmtNum(last.close),showarrow:false,bgcolor:"#9e9e9e",font:{size:11,color:INK},borderpad:3});
 annotations.push({xref:"paper",x:1,xanchor:"left",yref:"y2",y:last.volume,text:fmtNum(last.volume),showarrow:false,bgcolor:INK,font:{size:10,color:"#fff"},borderpad:3});
 annotations.push({xref:"paper",x:1,xanchor:"left",yref:"y3",y:(ld==null?0:ld),text:fmtNum(ld),showarrow:false,bgcolor:(ld==null?"#9e9e9e":(ld>=0?UP:DN)),font:{size:10,color:"#fff"},borderpad:3});
 return{shapes,annotations};}

function baseLayout(yr,tk,shapes,annotations,keep){
 return{paper_bgcolor:"#fff",plot_bgcolor:"#fff",font:{color:INK,family:"Segoe UI, Arial"},
  margin:{l:8,r:78,t:26,b:30},bargap:0.15,showlegend:false,hovermode:"closest",dragmode:"pan",
  xaxis:{type:"category",anchor:"y3",tickangle:0,gridcolor:"#ececec",tickfont:{size:10,color:INK},
   rangeslider:{visible:false},showspikes:false,linecolor:INK,ticks:"outside",tickcolor:INK,
   tickmode:"array",tickvals:tk.vals,ticktext:tk.texts,range:keep||undefined},
  yaxis:{domain:[0.42,1],anchor:"x",side:"right",gridcolor:"#ececec",tickfont:{size:11,color:INK},zeroline:false,showspikes:false,linecolor:INK,ticks:"outside",tickcolor:INK,range:yr.price},
  yaxis2:{domain:[0.24,0.38],anchor:"x",side:"right",gridcolor:"#ececec",tickfont:{size:9,color:INK},zeroline:false,showspikes:false,linecolor:INK,ticks:"outside",tickcolor:INK,range:yr.vol},
  yaxis3:{domain:[0,0.18],anchor:"x",side:"right",gridcolor:"#ececec",tickfont:{size:9,color:INK},zeroline:false,showspikes:false,linecolor:INK,ticks:"outside",tickcolor:INK,range:yr.delta},
  shapes,annotations};}

function marksTraces(list,labels,data,tf,prefix){
 const idx={};data.forEach((c,i)=>{idx[c.time]=i;});
 const at=t=>idx[bucket(t,tf)];
 const out=[];
 const L=list.filter(t=>t.direction==="long"&&at(t.entry_time)!==undefined);
 const S=list.filter(t=>t.direction==="short"&&at(t.entry_time)!==undefined);
 if(L.length)out.push({type:"scatter",mode:"markers",x:L.map(t=>labels[at(t.entry_time)]),y:L.map(t=>t.entry),
  marker:{symbol:"triangle-up",size:12,color:UP,line:{color:INK,width:1}},name:prefix+" Long",hoverinfo:"text",
  text:L.map(t=>"Long "+fmtNum(t.entry)+" · "+(t.qty||1)+" контр.<br>стоп "+fmtNum(t.stop)+"<br>"+(t.note||""))});
 if(S.length)out.push({type:"scatter",mode:"markers",x:S.map(t=>labels[at(t.entry_time)]),y:S.map(t=>t.entry),
  marker:{symbol:"triangle-down",size:12,color:DN,line:{color:INK,width:1}},name:prefix+" Short",hoverinfo:"text",
  text:S.map(t=>"Short "+fmtNum(t.entry)+" · "+(t.qty||1)+" контр.<br>стоп "+fmtNum(t.stop)+"<br>"+(t.note||""))});
 const E=list.filter(t=>t.exit_time&&at(t.exit_time)!==undefined);
 if(E.length)out.push({type:"scatter",mode:"markers",x:E.map(t=>labels[at(t.exit_time)]),y:E.map(t=>t.exit_price),
  marker:{symbol:"x",size:10,color:E.map(t=>t.result_r>0?UP:DN),line:{color:INK,width:1}},name:"Выход",hoverinfo:"text",
  text:E.map(t=>"Выход "+fmtNum(t.exit_price)+" ("+(t.result_r>0?"+":"")+t.result_r+"R)")});
 return out;}

function tradeLabels(list,labels,data,tf,selIdx,maxN,lo,hi){
 const idx={};data.forEach((c,i)=>{idx[c.time]=i;});
 let vis=[];
 list.forEach((t,i)=>{const ei=idx[bucket(t.entry_time,tf)];
  if(ei===undefined)return;
  if(lo!=null&&hi!=null&&(ei<lo||ei>hi))return;
  vis.push({t,i,ei});});
 if(maxN&&vis.length>maxN)vis=vis.filter(o=>o.i===selIdx);
 const out=[];
 vis.forEach(o=>{
  const t=o.t,sel=(o.i===selIdx),col=t.direction==="long"?UP:DN;
  out.push({xref:"x",x:labels[o.ei],yref:"y",y:t.entry,xanchor:"left",yanchor:"bottom",yshift:12,
   text:(sel?"#"+(o.i+1)+" ":"")+"ТВХ "+fmtNum(t.entry),showarrow:false,
   font:{size:10,color:col},bgcolor:"#fff",bordercolor:col,borderwidth:1,borderpad:2});
  if(t.exit_time!=null){
   const xi=idx[bucket(t.exit_time,tf)];
   if(xi!==undefined){
    const c2=(t.result_r||0)>0?UP:DN;
    out.push({xref:"x",x:labels[xi],yref:"y",y:t.exit_price,xanchor:"left",yanchor:"top",yshift:-12,
     text:"ВЫХ "+fmtNum(t.exit_price)+(t.result_r!=null?" ("+(t.result_r>0?"+":"")+t.result_r+"R)":""),
     showarrow:false,font:{size:10,color:c2},bgcolor:"#fff",bordercolor:c2,borderwidth:1,borderpad:2});
   }}
 });
 return out;}

function attachCross(cid,vid,hid,pid,tid,getLabels){
 const gd=$(cid),v=$(vid),h=$(hid),pb=$(pid),tb=$(tid);
 function hide(){v.setAttribute("visibility","hidden");h.setAttribute("visibility","hidden");pb.style.display="none";tb.style.display="none";}
 gd.addEventListener("mousemove",e=>{
  const fl=gd._fullLayout;if(!fl){hide();return;}
  const r=gd.getBoundingClientRect(),px=e.clientX-r.left,py=e.clientY-r.top;
  const L=fl.margin.l,Tp=fl.margin.t,W=fl.width,Hh=fl.height,R=fl.margin.r,B=fl.margin.b;
  if(px<L||px>W-R||py<Tp||py>Hh-B){hide();return;}
  v.setAttribute("x1",px);v.setAttribute("x2",px);v.setAttribute("y1",Tp);v.setAttribute("y2",Hh-B);
  h.setAttribute("y1",py);h.setAttribute("y2",py);h.setAttribute("x1",L);h.setAttribute("x2",W-R);
  v.setAttribute("visibility","visible");h.setAttribute("visibility","visible");
  const ph=Hh-Tp-B,fr=1-(py-Tp)/ph;
  let ax=fl.yaxis;if(fr<0.42&&fr>=0.24)ax=fl.yaxis2;else if(fr<0.24)ax=fl.yaxis3;
  pb.textContent=fmtNum(ax.p2c(py-Tp));pb.style.display="block";pb.style.left=(W-R+4)+"px";pb.style.top=(py-10)+"px";
  const labs=getLabels(),xi=Math.max(0,Math.min(labs.length-1,Math.round(fl.xaxis.p2c(px-L))));
  tb.textContent=labs[xi]||"";tb.style.display="block";
  tb.style.left=Math.max(L,Math.min(W-R-95,px-47))+"px";tb.style.top=(Hh-B+4)+"px";});
 gd.addEventListener("mouseleave",hide);return hide;}
const hideMain=attachCross("chart","chV","chH","chPrice","chTime",()=>chartLabels);
const hideHist=attachCross("hchart","hchV","hchH","hchPrice","hchTime",()=>H.sl);

function visRange(id){const gd=$(id),fl=gd&&gd._fullLayout;
 return (fl&&fl.xaxis&&Array.isArray(fl.xaxis.range))?fl.xaxis.range:null;}
function idxRange(r,n){if(!r)return[0,n-1];
 const a=Math.max(0,Math.min(n-1,Math.floor(r[0]))),b=Math.max(a,Math.min(n-1,Math.ceil(r[1])));return[a,b];}
function plotW(id){const gd=$(id),fl=gd&&gd._fullLayout;
 return fl?fl.width-fl.margin.l-fl.margin.r:(gd.clientWidth||1200)-90;}

function switchTab(t){curTab=t;
 ["Chart","History","Trades"].forEach(k=>$("tab"+k).classList.toggle("active",t===k.toLowerCase()));
 $("chartWrap").style.display=t==="chart"?"":"none";
 $("chartControls").style.display=t==="chart"?"":"none";
 $("agentStrip").style.display=t==="chart"?"":"none";
 $("agentPanel").style.display=t==="chart"?"":"none";
 $("historyWrap").style.display=t==="history"?"":"none";
 $("tradesWrap").style.display=t==="trades"?"":"none";
 hideMain();hideHist();
 if(t==="chart")loadChart();
 if(t==="history")startHistory(false);
 if(t==="trades")loadJournal();}
$("tabChart").onclick=()=>switchTab("chart");
$("tabHistory").onclick=()=>switchTab("history");
$("tabTrades").onclick=()=>switchTab("trades");

function setTf(tf){document.querySelectorAll("#tfs button").forEach(x=>x.classList.toggle("on",+x.dataset.tf===tf));}
document.querySelectorAll("#tfs button").forEach(b=>b.onclick=()=>{setTf(+b.dataset.tf);curTf=+b.dataset.tf;loadChart();});
$("typeBar").onclick=()=>setType("ohlc");
$("typeCandle").onclick=()=>setType("candlestick");
function setType(t){curType=t;$("typeBar").classList.toggle("on",t==="ohlc");$("typeCandle").classList.toggle("on",t==="candlestick");
 loadChart();if(H.ready)renderHistory(false);}

function onMainRelayout(){
 if(rangeLock||!chartData.length)return;
 const gd=$("chart"),fl=gd._fullLayout;if(!fl||!fl.xaxis)return;
 const rg=idxRange(Array.isArray(fl.xaxis.range)?fl.xaxis.range:null,chartData.length);
 const yr=yRanges(chartData,chartDelta,rg[0],rg[1]),tk=buildTicks(chartData,curTf,rg[0],rg[1],plotW("chart"));
 rangeLock=true;
 Plotly.relayout(gd,{"yaxis.range":yr.price,"yaxis2.range":yr.vol,"yaxis3.range":yr.delta,"xaxis.tickvals":tk.vals,"xaxis.ticktext":tk.texts});
 setTimeout(()=>{rangeLock=false;},60);}

async function loadChart(){
 fetch("/api/focus",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({symbol:curSymbol,tf:curTf})}).catch(()=>{});
 T("info","Загрузка…");
 try{
  const[rc,rd]=await Promise.all([fetch("/api/candles?symbol="+curSymbol+"&tf="+curTf),fetch("/api/delta?symbol="+curSymbol+"&tf="+curTf)]);
  if(!rc.ok){T("info","Ошибка "+rc.status);return;}
  const data=await rc.json();let dl=[];if(rd.ok)dl=await rd.json();
  if(!Array.isArray(data)||!data.length){T("info","Нет данных");return;}
  chartData=data;chartLabels=data.map(c=>fmtTs(c.time,curTf));
  chartEma=emaJS(data.map(c=>c.close),20);
  const dm={};dl.forEach(d=>dm[d.time]=d.delta);
  chartDelta=data.map(c=>dm[c.time]!==undefined?dm[c.time]:null);
  let keep=visRange("chart");
  if(keep){keep=[Math.max(0,Math.min(data.length-1,keep[0])),Math.max(0,Math.min(data.length-1,keep[1]))];if(keep[1]<=keep[0])keep=null;}
  const rg=idxRange(keep,data.length);
  const yr=yRanges(chartData,chartDelta,rg[0],rg[1]),tk=buildTicks(chartData,curTf,rg[0],rg[1],plotW("chart"));
  const dec=baseDecor(chartData,chartLabels,chartDelta,curSymbol+" ("+TFN[curTf]+"), "+chartLabels[0]+" - "+chartLabels[chartLabels.length-1]);
  const traces=baseTraces(chartData,chartLabels,chartDelta,curType,curSymbol);
  traces.push(emaTrace(chartLabels,chartEma));
  const gd=$("chart");
  await Plotly.react(gd,traces,baseLayout(yr,tk,dec.shapes,dec.annotations,keep),CFG);
  if(!mainAttached){gd.on("plotly_relayout",onMainRelayout);mainAttached=true;}
  const last=chartData[chartData.length-1],prev=chartData[chartData.length-2]||last,ld=chartDelta[chartDelta.length-1];
  const age=Math.max(0,Math.round(Date.now()/1000-last.time));
  T("info",curSymbol+": "+fmtNum(last.close)+" ("+((last.close-prev.close)/prev.close*100).toFixed(2)+"%) | "+(ld==null?"Δ: —":"Δ: "+(ld>=0?"+":"")+fmtNum(ld))+" | бар "+Math.floor(age/60)+"м "+(age%60)+"с назад");
 }catch(e){T("info","Ошибка: "+e);}}

function filtersParams(){return{ex_days:$("f_days").value,ex_hours:$("f_hours").value,
 max_stop:+$("f_maxstop").value,adapt_stop:+$("f_adapt").value};}
function moneyParams(){return{capital:+$("m_cap").value,risk_pct:+$("m_risk").value,
 point_value:+$("m_pv").value,tick:+$("m_tick").value,margin:+$("m_go").value,
 broker_fee:+$("m_brk").value,exchange_fee:+$("m_exch").value,slip:+$("m_slip").value,
 maker_entry:$("m_mkin").checked,maker_targets:$("m_mktg").checked,compound:$("m_comp").checked};}
$("agStart").onclick=async()=>{
 beep("open");
 await fetch("/api/agent/start",{method:"POST",headers:{"Content-Type":"application/json"},
  body:JSON.stringify({symbol:curSymbol,money:moneyParams(),filters:filtersParams()})});
 pollStatus();};
$("agStop").onclick=async()=>{await fetch("/api/agent/stop",{method:"POST"});pollStatus();};

async function pollStatus(){
 try{
  const j=await (await fetch("/api/status")).json();
  const ws=$("wsStatus");
  ws.textContent="WS: "+(j.ws?"ok":"off")+" | свечи: "+((j.bars&&j.bars.ok)?"live":"off")+" | сделок "+j.trades+" | Тест1: "+(j.agent.running?"вкл":"выкл");
  ws.classList.toggle("bad",!j.ws);
  const a=j.agent;
  $("agPill").className="pill "+(a.running?"on":"off");
  $("agPill").textContent=a.running?"работает":"остановлена";
  T("agSym",a.symbol+" · 5м · открыто "+a.opened+" / закрыто "+a.closed);
  const pc=$("agPos");
  if(a.pos){
   pc.innerHTML="<div>Направление<b class='"+(a.pos.dir==="long"?"win":"loss")+"'>"+(a.pos.dir==="long"?"Long":"Short")+"</b></div>"+
    "<div>Контрактов<b>"+a.pos.qty+"</b></div><div>Вход<b>"+fmtNum(a.pos.entry)+"</b></div>"+
    "<div>Стоп<b>"+fmtNum(a.pos.stop)+(a.pos.be?" (б/у)":"")+"</b></div>"+
    "<div>T1 EMA20<b>"+(a.pos.t1hit?"взят":"ждём касания")+"</b></div>"+
    "<div>Текущий результат<b class='"+(a.pos.pnl>=0?"win":"loss")+"'>"+(a.pos.pnl>=0?"+":"")+money(a.pos.pnl)+" ₽</b></div>";
  }else if(a.pending){
   pc.innerHTML="<div>Заявка<b class='"+(a.pending.dir==="long"?"win":"loss")+"'>"+(a.pending.dir==="long"?"Long":"Short")+"</b></div>"+
    "<div>Ждём тест середины<b>"+fmtNum(a.pending.mid)+"</b></div><div>Отмена за<b>"+fmtNum(a.pending.stop)+"</b></div>"+
    "<div>Осталось баров<b>"+a.pending.left+"</b></div>";
  }else{
   pc.innerHTML="<div>Состояние<b>"+(a.running?"ждём сигнал":"остановлена")+"</b></div><div>Открыто сделок<b>"+a.opened+"</b></div><div>Закрыто<b>"+a.closed+"</b></div>";
  }
  setBox("agLog",(a.error?"⚠ "+a.error+"\n":"")+(a.log.length?a.log.join("\n"):"Событий пока нет."),a.error?"err":(a.running?"ok":""));
  if(a.opened>lastOpened){lastOpened=a.opened;beep("open");}
  if(a.closed>lastClosed){lastClosed=a.closed;beep("win");}
  if(curTab==="chart")loadChart();
  if(curTab==="trades")loadJournal();
 }catch(e){}}

function hClampView(lo,hi){
 const n=H.data.length;
 lo=Math.max(0,Math.min(n-1,Math.round(lo)));
 hi=Math.max(lo,Math.min(n-1,Math.round(hi)));
 if(hi-lo+1>MAXVIEW)lo=Math.max(0,hi-MAXVIEW+1);
 return{lo,hi};}
function hBuildWindow(force){
 const n=H.data.length;
 if(!force&&H.win&&H.view&&H.view.lo>=H.win.lo+60&&H.view.hi<=H.win.hi-60)return false;
 const lo=Math.max(0,H.view.lo-WINPAD),hi=Math.min(n-1,H.view.hi+WINPAD);
 H.win={lo,hi};
 H.sd=H.data.slice(lo,hi+1);
 H.sl=H.sd.map(c=>fmtTs(c.time,H.tf));
 H.sdelta=H.sd.map(c=>{const v=H.deltaAgg[c.time];return v===undefined?null:v;});
 H.sema=H.ema.slice(lo,hi+1);
 H.sidx={};H.sd.forEach((c,i)=>{H.sidx[c.time]=i;});
 return true;}
function hLocalView(){return[Math.max(0,H.view.lo-H.win.lo),Math.max(0,H.view.hi-H.win.lo)];}
function hRelayoutView(){
 const v=hLocalView(),a=v[0],b=v[1];
 const yr=yRanges(H.sd,H.sdelta,a,b),tk=buildTicks(H.sd,H.tf,a,b,plotW("hchart"));
 rangeLock=true;
 Plotly.relayout("hchart",{"xaxis.range":[a-0.5,b+0.5],"yaxis.range":yr.price,"yaxis2.range":yr.vol,
  "yaxis3.range":yr.delta,"xaxis.tickvals":tk.vals,"xaxis.ticktext":tk.texts});
 setTimeout(()=>{rangeLock=false;},60);}
function zoomAbs(lo,hi){
 if(!H.ready||!H.data.length)return;
 H.view=hClampView(lo,hi);
 if(!H.win||H.view.lo<H.win.lo+40||H.view.hi>H.win.hi-40){hBuildWindow(true);renderHistory(false);}
 else hRelayoutView();}

/* ===== РАЗБОР СДЕЛКИ ===== */
const INSP_DEF={on:{entry:true,stop:true,t1:true,t2:true,exit:true,zones:true,labels:true},
                lw:2,fs:11,zo:0.10,ext:12,style:"both"};
let INSP=JSON.parse(JSON.stringify(INSP_DEF));
try{const s=localStorage.getItem("insp.v1");
    if(s){const o=JSON.parse(s);INSP=Object.assign(INSP,o);INSP.on=Object.assign({},INSP_DEF.on,o.on||{});}}catch(e){}
function inspSave(){try{localStorage.setItem("insp.v1",JSON.stringify(INSP));}catch(e){}}
const INSP_C={entry:"#1f77b4",stop:"#e02020",t1:"#37b451",t2:"#1e9e3e",exit:"#c8860d"};
const INSP_N={entry:"Вход",stop:"Стоп-лосс",t1:"Тейк 1 · 50%",t2:"Тейк 2 · остаток",exit:"Выход"};
const INSP_S={entry:"ТВХ",stop:"СТОП",t1:"Т1",t2:"Т2",exit:"ВЫХ"};

function inspPV(t){const r=Math.abs(t.entry-t.stop);
  return (t.qty&&r&&t.risk_rub)?(t.risk_rub/(t.qty*r)):1.45;}
function inspLevels(t){
  const long=t.direction==="long", risk=Math.abs(t.entry-t.stop)||1, pv=inspPV(t);
  const mk=(key,price,dash)=>{
    if(price==null||price===undefined||isNaN(price))return {key,price:null,dash,hit:false,pts:0,r:0,rub:0};
    const pts=long?(price-t.entry):(t.entry-price);
    return {key,price,pts,r:pts/risk,rub:pts*pv*t.qty,dash,hit:true};
  };
  return [mk("entry",t.entry,"solid"),mk("stop",t.stop,"dash"),
          mk("t1",t.target1,"dot"),mk("t2",t.target,"dashdot"),mk("exit",t.exit_price,"solid")];
}
function inspSpread(L){
  const hit=L.filter(o=>o.hit);
  if(hit.length<2){const m={};L.forEach(o=>m[o.key]=0);return m;}
  const ps=hit.map(o=>o.price), span=Math.max.apply(null,ps)-Math.min.apply(null,ps)||1;
  const out={}; const sorted=hit.slice().sort((a,b)=>a.price-b.price); let flip=0;
  for(let i=0;i<sorted.length;i++){
    const prev=sorted[i-1];
    if(prev&&Math.abs(sorted[i].price-prev.price)<span*0.07){flip=flip?0:1;out[sorted[i].key]=flip?11:-11;}
    else out[sorted[i].key]=0;
  }
  L.forEach(o=>{if(out[o.key]===undefined)out[o.key]=0;});
  return out;
}
function inspLadder(t,L){
  const hit=L.filter(o=>o.hit); if(!hit.length)return "";
  const ps=hit.map(o=>o.price);
  let lo=Math.min.apply(null,ps), hi=Math.max.apply(null,ps);
  const pad=(hi-lo)*0.16||20; lo-=pad; hi+=pad;
  const W=360,Hh=300,X0=104,X1=W-112;
  const y=p=>Hh-26-((p-lo)/(hi-lo))*(Hh-52);
  const en=L.find(o=>o.key==="entry"), st=L.find(o=>o.key==="stop"), t2=L.find(o=>o.key==="t2");
  let s='<svg viewBox="0 0 '+W+' '+Hh+'" class="insp-ladder" preserveAspectRatio="xMidYMid meet" role="img" aria-label="Лестница уровней сделки">';
  s+='<defs><linearGradient id="ilg" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#fbfcfe"/><stop offset="0.55" stop-color="#f1f4f8"/><stop offset="1" stop-color="#e7ebf1"/></linearGradient>'
   +'<linearGradient id="ilr" x1="0" y1="0" x2="1" y2="0"><stop offset="0" stop-color="#e02020" stop-opacity="'+(INSP.zo+0.04)+'"/><stop offset="1" stop-color="#e02020" stop-opacity="0.02"/></linearGradient>'
   +'<linearGradient id="ilp" x1="0" y1="0" x2="1" y2="0"><stop offset="0" stop-color="#1e9e3e" stop-opacity="'+(INSP.zo+0.04)+'"/><stop offset="1" stop-color="#1e9e3e" stop-opacity="0.02"/></linearGradient></defs>';
  s+='<rect x="0.5" y="0.5" width="'+(W-1)+'" height="'+(Hh-1)+'" rx="11" fill="url(#ilg)" stroke="#d5dae1"/>';
  if(INSP.on.zones&&en.hit&&st.hit){const a=y(en.price),b=y(st.price);
    s+='<rect x="'+X0+'" y="'+Math.min(a,b)+'" width="'+(X1-X0)+'" height="'+Math.abs(b-a)+'" fill="url(#ilr)"/>';}
  if(INSP.on.zones&&en.hit&&t2.hit){const a=y(en.price),b=y(t2.price);
    s+='<rect x="'+X0+'" y="'+Math.min(a,b)+'" width="'+(X1-X0)+'" height="'+Math.abs(b-a)+'" fill="url(#ilp)"/>';}
  const off=inspSpread(L);
  L.forEach(o=>{
    if(!o.hit||!INSP.on[o.key])return;
    const yy=y(o.price), c=INSP_C[o.key], ty=yy+(off[o.key]||0);
    const da=o.key==="stop"?' stroke-dasharray="7 4"':o.key==="t1"?' stroke-dasharray="2 3"':o.key==="t2"?' stroke-dasharray="9 3 2 3"':'';
    s+='<line x1="'+X0+'" y1="'+yy+'" x2="'+X1+'" y2="'+yy+'" stroke="'+c+'" stroke-width="'+(o.key==="entry"?Math.max(2,INSP.lw):INSP.lw)+'"'+da+' opacity="0.95"/>';
    s+='<circle cx="'+X0+'" cy="'+yy+'" r="4.6" fill="'+c+'" stroke="#fff" stroke-width="1.6"/>';
    if(Math.abs(ty-yy)>1)s+='<path d="M'+(X1+4)+' '+yy+' L'+(X1+10)+' '+ty+'" stroke="'+c+'" stroke-width="1" fill="none" opacity="0.6"/>';
    s+='<text x="'+(X0-12)+'" y="'+(ty+4)+'" text-anchor="end" font-size="10.5" fill="#4a5058">'+INSP_S[o.key]+'</text>';
    s+='<text x="'+(X1+14)+'" y="'+(ty+4)+'" font-size="'+(INSP.fs+0.5)+'" font-weight="700" fill="'+c+'">'+fmtNum(o.price)+'</text>';
  });
  s+='<text x="14" y="20" font-size="10" fill="#8a9099">лестница цен</text></svg>';
  return s;
}
function inspTable(t,L){
  let h='<div class="insp-scroll"><table class="insp-tbl"><thead><tr><th>Уровень</th><th>Цена</th><th>Пункты</th><th>R</th><th>₽ на '+t.qty+' контр.</th><th>Статус</th></tr></thead><tbody>';
  L.forEach(o=>{
    const c=INSP_C[o.key], nm=INSP_N[o.key];
    if(!o.hit){h+='<tr class="insp-off"><td><i style="background:'+c+'"></i>'+nm+'</td><td>—</td><td>—</td><td>—</td><td>—</td><td>не достигнут</td></tr>';return;}
    const cls=o.r>0.001?"win":o.r<-0.001?"loss":"";
    const st=o.key==="entry"?"точка входа":o.key==="exit"?"фактический выход":o.key==="stop"?((t.note||"").indexOf("б/у")>=0?"перенесён в б/у":"за экстремумом"):"исполнен";
    h+='<tr><td><i style="background:'+c+'"></i>'+nm+'</td><td><b>'+fmtNum(o.price)+'</b></td>'
     +'<td class="'+cls+'">'+(o.pts>0?"+":"")+Math.round(o.pts)+'</td>'
     +'<td class="'+cls+'">'+(o.r>0?"+":"")+o.r.toFixed(2)+'R</td>'
     +'<td class="'+cls+'">'+(o.rub>0?"+":"")+money(o.rub)+'</td><td>'+st+'</td></tr>';
  });
  return h+'</tbody></table></div>';
}
function inspChips(t,L){
  const pv=inspPV(t), risk=Math.abs(t.entry-t.stop);
  const t2=L.find(o=>o.key==="t2");
  const rr=(t2.hit&&risk)?(Math.abs(t2.price-t.entry)/risk):null;
  const mins=Math.round((t.exit_time-t.entry_time)/60);
  const c=[["Направление",(t.direction==="long"?"Long":"Short"),(t.direction==="long"?"win":"loss")],
           ["Контрактов",t.qty,""],["Стоп, пунктов",Math.round(risk),""],
           ["Риск",money(t.risk_rub||risk*pv*t.qty)+" ₽","loss"],
           ["Плечо тейка",rr?("1 : "+rr.toFixed(1)):"—",""],
           ["Результат",(t.pnl_rub>=0?"+":"")+money(t.pnl_rub)+" ₽",(t.pnl_rub>=0?"win":"loss")],
           ["Комиссии",money(t.fees_rub||0)+" ₽",""],
           ["В позиции",(t.bars_held||0)+" бар · "+mins+" мин",""]];
  return '<div class="insp-chips">'+c.map(o=>'<span>'+o[0]+'<b class="'+o[2]+'">'+o[1]+'</b></span>').join("")+'</div>';
}
function inspRender(){
  const box=$("inspBody"); if(!box)return;
  const t=(H.selected>=0&&H.trades[H.selected])?H.trades[H.selected]:null;
  const prev=$("inspPrev"), next=$("inspNext");
  if(prev)prev.disabled=!(H.selected>0);
  if(next)next.disabled=!(H.selected>=0&&H.selected<H.trades.length-1);
  if(!t){
    T("inspHead","сделка не выбрана");
    box.innerHTML='<div class="insp-empty"><b>Выбери сделку в таблице результатов</b>Здесь появится её разбор: цена входа, стоп-лосс, оба тейка и фактический выход — в пунктах, R и рублях на твой объём. Линии с ценами продублируются на графике.</div>';
    return;
  }
  const L=inspLevels(t);
  T("inspHead","#"+(H.selected+1)+" · "+fmtTs(t.entry_time,300)+" · "+(t.result_r>0?"+":"")+t.result_r+"R");
  box.innerHTML='<div class="insp-grid"><div class="insp-left">'+inspLadder(t,L)+'</div><div class="insp-right">'+inspTable(t,L)+inspChips(t,L)+'</div></div>';
}
function inspControlsHTML(){
  const cb=(k,label)=>'<label class="insp-chk"><input type="checkbox" data-on="'+k+'"'+(INSP.on[k]?" checked":"")+'><span>'+label+'</span></label>';
  const rg=(k,label,mn,mx,st)=>'<label class="insp-rng"><span>'+label+'</span><input type="range" min="'+mn+'" max="'+mx+'" step="'+st+'" data-rng="'+k+'" value="'+INSP[k]+'"><b data-out="'+k+'">'+INSP[k]+'</b></label>';
  return '<div class="insp-ctrl">'
   +'<div class="insp-cg insp-toggles">'+cb("entry","Вход")+cb("stop","Стоп")+cb("t1","Тейк 1")+cb("t2","Тейк 2")+cb("exit","Выход")+cb("zones","Зоны")+cb("labels","Цены")+'</div>'
   +'<div class="insp-cg">'+rg("lw","Толщина",1,5,0.5)+rg("fs","Шрифт",9,16,1)+rg("zo","Зоны",0,0.35,0.01)+rg("ext","Продлить, баров",0,60,1)
   +'<label class="insp-sel"><span>Вид</span><select data-sel="style"><option value="both">линии + цены</option><option value="lines">только линии</option><option value="labels">только цены</option></select></label></div>'
   +'<div class="insp-cg insp-acts"><button class="ghost mini" id="inspReset">Сброс</button><button class="ghost mini" id="inspCopy">Копировать уровни</button><button class="ghost mini" id="inspPng">PNG графика</button></div></div>';
}
function inspToast(msg){
  let el=$("inspToast");
  if(!el){el=document.createElement("div");el.id="inspToast";el.className="insp-toast";document.body.appendChild(el);}
  el.textContent=msg; el.classList.add("on");
  clearTimeout(el._t); el._t=setTimeout(()=>el.classList.remove("on"),1900);
}
function inspSyncControls(){
  document.querySelectorAll("#inspCard [data-on]").forEach(e=>{e.checked=!!INSP.on[e.dataset.on];});
  document.querySelectorAll("#inspCard [data-rng]").forEach(e=>{e.value=INSP[e.dataset.rng];});
  document.querySelectorAll("#inspCard [data-out]").forEach(e=>{e.textContent=INSP[e.dataset.out];});
  const s=document.querySelector("#inspCard [data-sel='style']"); if(s)s.value=INSP.style;
}
function inspApply(){inspSave();updateOverlays();inspRender();}
function tradeInspectorInit(){
  const res=$("h_runStatus"); if(!res)return;
  const card=res.closest(".card"); if(!card||$("inspCard"))return;
  card.insertAdjacentHTML("beforebegin",
    '<div class="card insp-card" id="inspCard"><h3>Разбор сделки <span class="tag" id="inspHead">сделка не выбрана</span><span class="grow"></span><button class="ghost mini" id="inspPrev">◀ Пред.</button><button class="ghost mini" id="inspNext">След. ▶</button></h3>'+inspControlsHTML()+'<div id="inspBody"></div></div>');
  const root=$("inspCard");
  root.addEventListener("change",e=>{
    const t=e.target;
    if(t.dataset&&t.dataset.on){INSP.on[t.dataset.on]=t.checked;inspApply();return;}
    if(t.dataset&&t.dataset.sel){INSP[t.dataset.sel]=t.value;inspApply();return;}
    if(t.dataset&&t.dataset.rng){INSP[t.dataset.rng]=+t.value;const o=root.querySelector("[data-out='"+t.dataset.rng+"']");if(o)o.textContent=t.value;inspApply();}
  });
  root.addEventListener("input",e=>{
    const t=e.target;
    if(t.dataset&&t.dataset.rng){INSP[t.dataset.rng]=+t.value;const o=root.querySelector("[data-out='"+t.dataset.rng+"']");if(o)o.textContent=t.value;inspApply();}
  });
  $("inspPrev").onclick=()=>{if(H.selected>0)selectTrade(H.selected-1);};
  $("inspNext").onclick=()=>{if(H.selected>=0&&H.selected<H.trades.length-1)selectTrade(H.selected+1);};
  $("inspReset").onclick=()=>{INSP=JSON.parse(JSON.stringify(INSP_DEF));inspSyncControls();inspApply();inspToast("Настройки разбора сброшены");};
  $("inspCopy").onclick=()=>{
    const t=(H.selected>=0)?H.trades[H.selected]:null;
    if(!t){inspToast("Сначала выбери сделку");return;}
    const L=inspLevels(t);
    const txt=["Сделка #"+(H.selected+1)+" "+(t.direction==="long"?"Long":"Short")+" · "+t.qty+" контр. · "+fmtTs(t.entry_time,300)]
      .concat(L.map(o=>INSP_N[o.key]+": "+(o.hit?fmtNum(o.price)+"  ("+(o.r>0?"+":"")+o.r.toFixed(2)+"R)"):"не достигнут")))
      .concat(["Итог: "+(t.result_r>0?"+":"")+t.result_r+"R · "+(t.pnl_rub>=0?"+":"")+money(t.pnl_rub)+" ₽"]).join("\n");
    const done=()=>inspToast("Уровни скопированы");
    const fb=()=>{const ta=document.createElement("textarea");ta.value=txt;document.body.appendChild(ta);ta.select();try{document.execCommand("copy");done();}catch(e){inspToast("Не удалось скопировать");}document.body.removeChild(ta);};
    if(navigator.clipboard&&navigator.clipboard.writeText){navigator.clipboard.writeText(txt).then(done,fb);}else fb();
  };
  $("inspPng").onclick=()=>{
    if(!H.ready||!H.sd.length){inspToast("График ещё не готов");return;}
    Plotly.downloadImage("hchart",{format:"png",filename:"trade_"+(H.selected>=0?H.selected+1:"chart"),width:1600,height:900,scale:2});
    inspToast("Сохраняю PNG графика");
  };
  document.addEventListener("keydown",e=>{
    if(curTab!=="history"||H.selected<0)return;
    const tag=(e.target.tagName||"").toLowerCase();
    if(tag==="input"||tag==="select"||tag==="textarea")return;
    if(e.key==="ArrowLeft"&&H.selected>0){e.preventDefault();selectTrade(H.selected-1);}
    if(e.key==="ArrowRight"&&H.selected<H.trades.length-1){e.preventDefault();selectTrade(H.selected+1);}
  });
  inspSyncControls();inspRender();
}

function histIdx(){return H.sidx||{};}
function historyDecor(){
 const dec=baseDecor(H.sd,H.sl,H.sdelta,"RTS ("+(AGGN[H.tf]||H.tf)+"), "+H.sl[0]+" - "+H.sl[H.sl.length-1]+(H.trades.length?"  |  сделок: "+H.trades.length:""));
 const idx=histIdx();
 if($("h_showRolls").checked)H.rolls.forEach(rl=>{
  const ri=idx[bucket(rl.time,H.tf)];if(ri===undefined)return;
  dec.shapes.push({type:"line",xref:"x",x0:H.sl[ri],x1:H.sl[ri],yref:"paper",y0:0,y1:1,line:{color:WARN,width:1.4,dash:"dash"}});
  dec.annotations.push({xref:"x",x:H.sl[ri],yref:"paper",y:0.985,xanchor:"left",yanchor:"top",
   text:"⟂ "+rl.from+"→"+rl.to,showarrow:false,font:{size:10,color:WARN},bgcolor:"#fff",borderpad:2});});
 const t=(H.selected>=0)?H.trades[H.selected]:null;
 if(t){
  const ei=idx[bucket(t.entry_time,H.tf)], xi=idx[bucket(t.exit_time,H.tf)];
  if(ei!==undefined){
   const a=ei, b=Math.min(H.sd.length-1,(xi!==undefined?xi:ei)+INSP.ext);
   const x0=H.sl[a], x1=H.sl[b];
   const L=inspLevels(t), off=inspSpread(L);
   const en=L.find(o=>o.key==="entry"), st=L.find(o=>o.key==="stop"), t1=L.find(o=>o.key==="t1"), t2=L.find(o=>o.key==="t2");
   const zone=(p,q,col)=>{if(!p.hit||!q.hit)return;
    dec.shapes.push({type:"rect",xref:"x",x0,x1,yref:"y",y0:Math.min(p.price,q.price),y1:Math.max(p.price,q.price),fillcolor:col,opacity:INSP.zo,line:{width:0},layer:"below"});};
   if(INSP.on.zones){zone(en,st,"#e02020");zone(en,t2.hit?t2:t1,"#1e9e3e");}
   L.forEach(o=>{
    if(!o.hit||!INSP.on[o.key])return;
    const c=INSP_C[o.key];
    if(INSP.style!=="labels")
     dec.shapes.push({type:"line",xref:"x",x0,x1,yref:"y",y0:o.price,y1:o.price,line:{color:c,width:(o.key==="entry"?INSP.lw+0.6:INSP.lw),dash:o.dash}});
    if(INSP.style!=="lines"&&INSP.on.labels){
     const rr=(o.r>0?"+":"")+o.r.toFixed(2)+"R";
     const txt=INSP_S[o.key]+" "+fmtNum(o.price)+(o.key==="entry"?"":"  "+rr);
     dec.annotations.push({xref:"x",x:x1,yref:"y",y:o.price,xanchor:"left",yanchor:"middle",yshift:(off[o.key]||0),text:txt,showarrow:false,font:{size:INSP.fs,color:"#fff"},bgcolor:c,bordercolor:c,borderwidth:1,borderpad:3});
    }
   });
   if(INSP.on.entry&&en.hit)
    dec.annotations.push({xref:"x",x:x0,yref:"y",y:en.price,xanchor:"right",yanchor:"bottom",text:(t.direction==="long"?"▲ Long":"▼ Short")+" · "+t.qty+" контр.",showarrow:false,font:{size:INSP.fs,color:INSP_C.entry},bgcolor:"#fff",bordercolor:INSP_C.entry,borderwidth:1,borderpad:3});
  }
 }
 if($("h_labels").checked&&H.selected<0){
  const lv=hLocalView();
  tradeLabels(H.trades,H.sl,H.sd,H.tf,H.selected,14,lv[0],lv[1]).forEach(x=>dec.annotations.push(x));}
 return dec;}
function overlayTraces(){
 const list=($("h_showAll").checked&&H.trades.length)?H.trades:[];
 const out=marksTraces(list,H.sl,H.sd,H.tf,"Тест1");
 if(H.selected>=0&&H.trades[H.selected]){
  const idx=histIdx(),t=H.trades[H.selected];
  const ei=idx[bucket(t.entry_time,H.tf)],xi=idx[bucket(t.exit_time,H.tf)];
  if(ei!==undefined){
   out.push({type:"scatter",mode:"markers",x:[H.sl[ei]],y:[t.entry],
    marker:{symbol:t.direction==="long"?"triangle-up":"triangle-down",size:17,color:INFO,line:{color:INK,width:1.5}},
    name:"Вход",hoverinfo:"text",
    text:["#"+(H.selected+1)+" "+(t.direction==="long"?"Long":"Short")+" "+fmtNum(t.entry)+" · "+t.qty+" контр.<br>"+(t.note||"")]});
   if(xi!==undefined)out.push({type:"scatter",mode:"markers",x:[H.sl[xi]],y:[t.exit_price],
    marker:{symbol:"x",size:15,color:t.result_r>0?UP:DN,line:{color:INFO,width:2}},
    name:"Выход",hoverinfo:"text",text:["Выход "+fmtNum(t.exit_price)+" ("+(t.result_r>0?"+":"")+t.result_r+"R)"]});
  }}
 return out;}
function renderHistory(reset){
 if(!H.ready||!H.data.length)return;
 const n=H.data.length;
 if(reset||!H.view){const span=Math.min(1200,n);H.view={lo:n-span,hi:n-1};}
 H.view=hClampView(H.view.lo,H.view.hi);
 hBuildWindow(true);
 const v=hLocalView(),a=v[0],b=v[1];
 const yr=yRanges(H.sd,H.sdelta,a,b),tk=buildTicks(H.sd,H.tf,a,b,plotW("hchart"));
 const dec=historyDecor();
 const traces=baseTraces(H.sd,H.sl,H.sdelta,curType,"RTS");
 if($("h_showEma").checked)traces.push(emaTrace(H.sl,H.sema));
 H.baseCount=traces.length;
 const ov=overlayTraces();ov.forEach(t=>traces.push(t));
 H.overlayIdx=ov.map((_,i)=>H.baseCount+i);
 const gd=$("hchart");
 Plotly.react(gd,traces,baseLayout(yr,tk,dec.shapes,dec.annotations,[a-0.5,b+0.5]),CFG);
 if(!histAttached){gd.on("plotly_relayout",onHistRelayout);histAttached=true;}
 T("h_bars","баров: "+n.toLocaleString("ru-RU")+" · в окне "+H.sd.length.toLocaleString("ru-RU"));}
function updateOverlays(){
 const gd=$("hchart");
 if(!H.ready||!H.sd.length)return;
 if(!gd._fullLayout){renderHistory(false);return;}
 rangeLock=true;
 try{
  if(H.overlayIdx&&H.overlayIdx.length)Plotly.deleteTraces(gd,H.overlayIdx);
  H.overlayIdx=[];
  const ov=overlayTraces();
  if(ov.length){Plotly.addTraces(gd,ov);H.overlayIdx=ov.map((_,i)=>H.baseCount+i);}
  const dec=historyDecor();
  Plotly.relayout(gd,{shapes:dec.shapes,annotations:dec.annotations});
 }catch(e){renderHistory(false);}
 setTimeout(()=>{rangeLock=false;},60);}
function onHistRelayout(ev){
 if(rangeLock||!H.ready||!H.win)return;
 if(ev&&ev["xaxis.range[0]"]===undefined&&ev["xaxis.range"]===undefined&&ev["xaxis.autorange"]===undefined)return;
 const gd=$("hchart"),fl=gd._fullLayout;if(!fl||!fl.xaxis)return;
 const r=Array.isArray(fl.xaxis.range)?fl.xaxis.range:null;if(!r)return;
 H.view=hClampView(Math.round(r[0]+H.win.lo),Math.round(r[1]+H.win.lo));
 if(H.view.lo<H.win.lo+60||H.view.hi>H.win.hi-60){
  clearTimeout(hRebuildT);
  hRebuildT=setTimeout(()=>{hBuildWindow(true);renderHistory(false);},70);
  return;}
 hRelayoutView();}

function buildTfBar(){
 const box=$("h_tfs");box.innerHTML="";
 AGGT.forEach(tf=>{const b=document.createElement("button");
  b.className="ghost mini"+(tf===H.tf?" on":"");b.textContent=AGGN[tf]||tf;
  b.onclick=()=>{H.tf=tf;applyTf(true);};box.appendChild(b);});}
function applyTf(keepView){
 if(!H.ready)return;
 let t0=null,t1=null;
 if(keepView&&H.view&&H.data.length){t0=H.data[H.view.lo].time;t1=H.data[H.view.hi].time;}
 H.data=aggregate(H.base,H.tf);
 H.labels=H.data.map(c=>fmtTs(c.time,H.tf));
 H.ema=emaJS(H.data.map(c=>c.close),20);
 H.deltaAgg={};
 Object.keys(H.deltaBase).forEach(k=>{const b=bucket(+k,H.tf);H.deltaAgg[b]=(H.deltaAgg[b]||0)+H.deltaBase[k];});
 H.win=null;H.view=null;
 buildTfBar();
 T("h_tag",AGGN[H.tf]||H.tf);
 if(t0!=null&&H.data.length){
  let lo=0,hi=H.data.length-1;
  for(let i=0;i<H.data.length;i++){if(H.data[i].time>=t0){lo=i;break;}}
  for(let i=H.data.length-1;i>=0;i--){if(H.data[i].time<=t1){hi=i;break;}}
  H.view=hClampView(lo,hi);}
 renderHistory(!H.view);}

async function startHistory(force){
 if(H.ready&&!force){renderHistory(false);if(H.trades.length){renderEquity();renderEquityRub();}return;}
 if(H.poll){clearInterval(H.poll);H.poll=null;}
 let first=true;
 const tick=async()=>{
  const url="/api/history/data"+((force&&first)?"?force=1":"");
  first=false;
  try{
   const j=await (await fetch(url)).json();
   if(j.ready){
    if(H.poll){clearInterval(H.poll);H.poll=null;}
    H.ready=true;H.base=j.candles;H.rolls=j.rolls||[];H.contracts=j.contracts||[];
    H.from=j.from;H.to=j.to;
    H.deltaBase={};(j.delta||[]).forEach(x=>H.deltaBase[x.time]=x.delta);
    T("h_range",j.from+" — "+j.to);
    T("h_contracts",H.contracts.join(" → "));
    T("h_rolls","склеек: "+H.rolls.length);
    $("h_empty").style.display="none";
    $("h_prog").style.width="100%";
    setBox("h_status","✅ История загружена: "+H.base.length.toLocaleString("ru-RU")+" пятиминутных баров, контракты "+H.contracts.join(" → ")+". Данные сохранены локально.","ok");
    applyTf(true);
    runHistory();
   }else{
    const pct=j.total?Math.round(j.done/j.total*100):0;
    $("h_prog").style.width=pct+"%";
    setBox("h_status","⏳ Качаю RTS 2026 с брокера: "+j.done+"/"+j.total+" ("+pct+"%)\n"+(j.log||[]).join("\n")+(j.error?("\n⚠ "+j.error):""),j.error?"err":"");
   }
  }catch(e){setBox("h_status","❌ "+e,"err");}
 };
 await tick();
 if(!H.ready)H.poll=setInterval(tick,1500);}
$("h_reload").onclick=()=>{
 if(H.poll){clearInterval(H.poll);H.poll=null;}
 H.ready=false;H.trades=[];H.stats=null;H.money=null;H.selected=-1;
 $("h_stats").innerHTML="";$("h_money").innerHTML="";$("h_prog").style.width="0%";
 Plotly.purge("hEquity");Plotly.purge("hEquityRub");
 startHistory(true);};
$("h_showRolls").onchange=()=>updateOverlays();
$("h_showAll").onchange=()=>updateOverlays();
$("h_showEma").onchange=()=>renderHistory(false);
$("h_labels").onchange=()=>updateOverlays();
document.querySelectorAll("[data-zoom]").forEach(b=>b.onclick=()=>{
 if(!H.ready||!H.data.length)return;
 const v=b.dataset.zoom;
 if(v==="all"){
  const span=H.base[H.base.length-1].time-H.base[0].time;
  let tf=H.tf;
  for(let i=0;i<AGGT.length;i++){if(Math.ceil(span/AGGT[i])<=MAXVIEW){tf=AGGT[i];break;}}
  if(tf!==H.tf){H.tf=tf;applyTf(false);}
  H.view=hClampView(0,H.data.length-1);
  hBuildWindow(true);renderHistory(false);
  return;}
 const days=+v,cut=H.data[H.data.length-1].time-days*86400;
 let lo=0;
 for(let i=0;i<H.data.length;i++){if(H.data[i].time>=cut){lo=i;break;}}
 zoomAbs(lo,H.data.length-1);});

async function runHistory(){
 if(!H.ready){setBox("h_runStatus","История ещё загружается.","warn");return;}
 if(H_RUN)return;
 H_RUN=true;
 const btn=$("h_run");btn.disabled=true;
 setBox("h_runStatus","⏳ Тест1 считает по "+H.base.length.toLocaleString("ru-RU")+" барам…");
 try{
  const r=await fetch("/api/history/run",{method:"POST",headers:{"Content-Type":"application/json"},
   body:JSON.stringify({money:moneyParams(),filters:filtersParams()})});
  const j=await r.json();
  if(!r.ok){setBox("h_runStatus","❌ "+(j.error||r.status),"err");return;}
  H.trades=j.trades;H.stats=j.stats;H.money=j.money;
  if(H.selected>=H.trades.length)H.selected=-1;
  T("h_runTag","Тест1 · "+j.stats.total+" сделок");
  T("h_resTag",j.stats.total+" сделок · "+money(j.money.final)+" ₽");
  renderHistStats(j);updateOverlays();renderEquity();renderEquityRub();inspRender();
  setBox("h_runStatus","✅ "+j.stats.total+" сделок · прибыль "+(j.money.profit>=0?"+":"")+money(j.money.profit)+" ₽ ("+(j.money.return_pct>=0?"+":"")+j.money.return_pct+"%) · пропущено: "+j.money.skipped+".","ok");
 }catch(e){setBox("h_runStatus","❌ "+e,"err");}
 finally{H_RUN=false;btn.disabled=false;}}
$("h_run").onclick=runHistory;
function scheduleRun(){
 const box=$("h_auto");
 if(!H.ready||!box||!box.checked)return;
 clearTimeout(H_AUTO_T);
 H_AUTO_T=setTimeout(()=>runHistory(),450);}
$("h_clear").onclick=()=>{
 H.trades=[];H.stats=null;H.money=null;H.selected=-1;
 T("h_runTag","не запущена");T("h_resTag","—");
 $("h_stats").innerHTML="";$("h_money").innerHTML="";
 document.querySelector("#h_trades tbody").innerHTML='<tr><td colspan="12" style="text-align:center;color:var(--muted)">Сделки убраны. Нажми «Запуск».</td></tr>';
 Plotly.purge("hEquity");Plotly.purge("hEquityRub");updateOverlays();inspRender();
 setBox("h_runStatus","Сделки убраны с графика.");};

function renderHistStats(j){
 const s=j.stats,m=j.money,rs=j.trades.map(t=>t.result_r);
 const exp=rs.length?rs.reduce((a,b)=>a+b,0)/rs.length:0;
 let st=0,mx=0;rs.forEach(r=>{if(r<=0){st++;mx=Math.max(mx,st);}else st=0;});
 const held=j.trades.length?Math.round(j.trades.reduce((a,t)=>a+(t.bars_held||0),0)/j.trades.length):0;
 const qs=j.trades.map(t=>t.qty||0);
 const qavg=qs.length?(qs.reduce((a,b)=>a+b,0)/qs.length).toFixed(1):"—";
 $("h_money").innerHTML="<span>Капитал старт: <b>"+money(m.capital)+" ₽</b></span>"+
  "<span>Итог: <b>"+money(m.final)+" ₽</b></span>"+
  "<span>Прибыль: <b class='"+(m.profit>=0?"win":"loss")+"'>"+(m.profit>=0?"+":"")+money(m.profit)+" ₽</b></span>"+
  "<span>Доходность: <b class='"+(m.return_pct>=0?"win":"loss")+"'>"+(m.return_pct>=0?"+":"")+m.return_pct+"%</b></span>"+
  "<span>Просадка: <b class='loss'>−"+money(m.maxdd)+" ₽ ("+m.maxdd_pct+"%)</b></span>"+
  "<span>Издержки: <b>"+money(m.fees)+" ₽</b></span>"+
  "<span>Средне контрактов: <b>"+qavg+"</b></span><span>Пропущено: <b>"+m.skipped+"</b></span>";
 $("h_stats").innerHTML="<span>Сделок: <b>"+s.total+"</b></span><span>Winrate: <b>"+s.winrate+"%</b></span>"+
  "<span>PF: <b>"+(s.pf!==null?s.pf:"—")+"</b></span><span>ΣR: <b class='"+(s.total_r>=0?"win":"loss")+"'>"+(s.total_r>=0?"+":"")+s.total_r+"</b></span>"+
  "<span>Ожидание: <b class='"+(exp>=0?"win":"loss")+"'>"+(exp>=0?"+":"")+exp.toFixed(2)+"R</b></span>"+
  "<span>Серия убытков: <b>"+mx+"</b></span><span>Удержание: <b>"+held+" бар.</b></span>";
 const tb=document.querySelector("#h_trades tbody");tb.innerHTML="";
 if(!j.trades.length){tb.innerHTML='<tr><td colspan="12" style="text-align:center;color:var(--muted)">Сделок нет — ослабь фильтры или увеличь капитал.</td></tr>';return;}
 j.trades.forEach((t,i)=>{const tr=document.createElement("tr");
  const dir=t.direction==="long"?"<span class='win'>Long</span>":"<span class='loss'>Short</span>";
  tr.innerHTML="<td>"+(i+1)+"</td><td>"+fmtTs(t.entry_time,300)+"</td><td style='text-align:left'>"+dir+"</td>"+
   "<td>"+fmtNum(t.entry)+"</td><td>"+fmtNum(t.stop)+"</td><td>"+fmtNum(t.target1)+"</td><td>"+fmtNum(t.target)+"</td>"+
   "<td>"+fmtTs(t.exit_time,300)+"</td><td>"+(t.bars_held||"—")+"</td><td>"+t.qty+"</td>"+
   "<td class='"+(t.pnl_rub>=0?"win":"loss")+"'>"+(t.pnl_rub>=0?"+":"")+money(t.pnl_rub)+"</td>"+
   "<td class='"+(t.result_r>0?"win":"loss")+"'>"+(t.result_r>0?"+":"")+t.result_r+"R</td>";
  tr.title=t.note||"";tr.onclick=()=>selectTrade(i);tb.appendChild(tr);});}

function selectTrade(i){
 H.selected=(H.selected===i?-1:i);
 document.querySelectorAll("#h_trades tbody tr").forEach((tr,k)=>tr.classList.toggle("sel",k===H.selected));
 updateOverlays();inspRender();
 if(H.selected>=0&&$("h_zoomSel").checked)zoomTrade();}
function zoomTrade(){
 if(H.selected<0||!H.trades[H.selected])return;
 const t=H.trades[H.selected];
 let a=0,b=H.data.length-1;
 for(let i=0;i<H.data.length;i++){if(H.data[i].time>=bucket(t.entry_time,H.tf)){a=i;break;}}
 for(let i=H.data.length-1;i>=0;i--){if(H.data[i].time<=bucket(t.exit_time,H.tf)){b=i;break;}}
 const pad=Math.max(14,Math.round((b-a)*0.9));
 zoomAbs(Math.max(0,a-pad),Math.min(H.data.length-1,b+pad));}

function renderEquity(){
 if(!H.trades.length){Plotly.purge("hEquity");return;}
 let c=0;const x=[],y=[],col=[];
 H.trades.forEach((t,i)=>{c+=t.result_r;x.push(i+1);y.push(+c.toFixed(2));col.push(t.result_r>0?UP:DN);});
 Plotly.react("hEquity",[{x,y,type:"scatter",mode:"lines+markers",line:{color:ACCENT,width:2},
  marker:{size:5,color:col,line:{color:INK,width:.4}},hovertemplate:"сделка %{x}<br>ΣR: %{y}<extra></extra>"}],
  {paper_bgcolor:"#fff",plot_bgcolor:"#fff",font:{color:INK,size:11},margin:{l:52,r:14,t:22,b:28},showlegend:false,
   title:{text:"Кривая результата в R",font:{size:12},x:0.01},
   xaxis:{title:{text:"№ сделки",font:{size:10}},gridcolor:"#ececec",linecolor:INK,zeroline:false},
   yaxis:{title:{text:"ΣR",font:{size:10}},gridcolor:"#ececec",linecolor:INK,zeroline:true,zerolinecolor:DN}},
  {responsive:true,displayModeBar:false});}
function renderEquityRub(){
 if(!H.trades.length||!H.money){Plotly.purge("hEquityRub");return;}
 const x=[0],y=[H.money.capital],col=[INFO],txt=["старт"];
 H.trades.forEach((t,i)=>{x.push(i+1);y.push(t.equity);col.push(t.pnl_rub>=0?UP:DN);
  txt.push("#"+(i+1)+" "+(t.direction==="long"?"Long":"Short")+" · "+t.qty+" контр.<br>"+(t.pnl_rub>=0?"+":"")+money(t.pnl_rub)+" ₽");});
 Plotly.react("hEquityRub",[{x,y,type:"scatter",mode:"lines+markers",line:{color:INFO,width:2},
  marker:{size:5,color:col,line:{color:INK,width:.4}},text:txt,hovertemplate:"%{text}<br>капитал: %{y:,.0f} ₽<extra></extra>"}],
  {paper_bgcolor:"#fff",plot_bgcolor:"#fff",font:{color:INK,size:11},margin:{l:74,r:14,t:22,b:28},showlegend:false,
   title:{text:"Изменение капитала, ₽",font:{size:12},x:0.01},
   xaxis:{title:{text:"№ сделки",font:{size:10}},gridcolor:"#ececec",linecolor:INK,zeroline:false},
   yaxis:{title:{text:"₽",font:{size:10}},gridcolor:"#ececec",linecolor:INK,tickformat:",.0f",zeroline:false}},
  {responsive:true,displayModeBar:false});}

$("h_csv").onclick=()=>{
 if(!H.trades.length){setBox("h_runStatus","Нет сделок для экспорта.","warn");return;}
 const head="n,direction,entry_time,entry,stop,t1_ema,t2_ema,exit_time,exit_price,result_r,bars_held,qty,pnl_rub,equity,note";
 const rows=H.trades.map((t,i)=>[i+1,t.direction,new Date(t.entry_time*1000).toISOString(),t.entry,t.stop,
  t.target1||"",t.target||"",new Date(t.exit_time*1000).toISOString(),t.exit_price,t.result_r,t.bars_held||"",
  t.qty,t.pnl_rub,t.equity,'"'+String(t.note||"").replace(/"/g,"'")+'"'].join(","));
 const blob=new Blob(["\ufeff"+head+"\n"+rows.join("\n")],{type:"text/csv;charset=utf-8"});
 const a=document.createElement("a");a.href=URL.createObjectURL(blob);a.download="test1_rts_2026.csv";
 document.body.appendChild(a);a.click();document.body.removeChild(a);
 setTimeout(()=>URL.revokeObjectURL(a.href),2000);};

async function loadJournal(){JROWS=await (await fetch("/api/trades")).json();renderJournal();}
function renderJournal(){
 const q=$("j_search").value.trim().toLowerCase(),f=$("j_filter").value,s=$("j_sort").value;
 let rows=JROWS.filter(t=>{
  if(q&&!((t.symbol||"").toLowerCase().includes(q)||(t.note||"").toLowerCase().includes(q)))return false;
  if(f==="open")return t.status==="open";
  if(f==="closed")return t.status==="closed";
  if(f==="long")return t.direction==="long";
  if(f==="short")return t.direction==="short";
  return true;});
 if(s==="old")rows=rows.slice().reverse();
 if(s==="r")rows=rows.slice().sort((a,b)=>(b.result_r||-99)-(a.result_r||-99));
 const tb=document.querySelector("#j_table tbody");tb.innerHTML="";
 if(!rows.length)tb.innerHTML='<tr><td colspan="12" style="text-align:center;color:var(--muted)">Сделок нет. Запусти стратегию Тест1 на вкладке «График».</td></tr>';
 rows.forEach(t=>{
  const tr=document.createElement("tr");
  const dir=t.direction==="long"?"<span class='win'>Long</span>":"<span class='loss'>Short</span>";
  const r=t.result_r;
  tr.innerHTML="<td>"+t.ts+"</td><td>"+t.symbol+"</td><td style='text-align:left'>"+dir+"</td>"+
   "<td>"+fmtNum(t.entry)+"</td><td>"+fmtNum(t.stop)+"</td>"+
   "<td>"+(t.exit_price!=null?fmtNum(t.exit_price):"—")+"</td><td>"+(t.qty||t.lots||1)+"</td>"+
   "<td class='"+(t.pnl_rub>0?"win":t.pnl_rub<0?"loss":"")+"'>"+(t.pnl_rub!=null?((t.pnl_rub>=0?"+":"")+money(t.pnl_rub)):"—")+"</td>"+
   "<td class='"+(r>0?"win":r<0?"loss":"")+"'>"+(r!=null?((r>0?"+":"")+r+"R"):"—")+"</td>"+
   "<td>"+(t.status==="open"?'<span class="pill on">открыта</span>':'<span class="pill info">закрыта</span>')+"</td>"+
   "<td style='text-align:left;max-width:260px;overflow:hidden;text-overflow:ellipsis'>"+(t.note||"")+"</td>"+
   "<td>"+(t.status==="open"?'<button class="ghost mini" data-close="'+t.id+'">Закрыть</button> ':"")+'<button class="danger mini" data-del="'+t.id+'">✕</button></td>';
  tb.appendChild(tr);});
 tb.querySelectorAll("[data-close]").forEach(b=>b.onclick=async()=>{
  const px=prompt("Цена выхода:");if(!px)return;
  await fetch("/api/trades/"+b.dataset.close+"/close",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({exit_price:+px})});
  loadJournal();});
 tb.querySelectorAll("[data-del]").forEach(b=>b.onclick=async()=>{
  if(!confirm("Удалить сделку из журнала?"))return;
  await fetch("/api/trades/"+b.dataset.del,{method:"DELETE"});loadJournal();});
 const cl=JROWS.filter(t=>t.status==="closed"&&t.result_r!=null);
 const w=cl.filter(t=>t.result_r>0),sum=cl.reduce((a,t)=>a+t.result_r,0);
 const rub=JROWS.reduce((a,t)=>a+(t.pnl_rub||0),0);
 const gw=w.reduce((a,t)=>a+t.result_r,0),gl=Math.abs(cl.filter(t=>t.result_r<=0).reduce((a,t)=>a+t.result_r,0));
 $("j_stats").innerHTML="<span>Всего: <b>"+JROWS.length+"</b></span><span>Открытых: <b>"+JROWS.filter(t=>t.status==="open").length+"</b></span>"+
  "<span>Закрытых: <b>"+cl.length+"</b></span><span>Winrate: <b>"+(cl.length?(w.length/cl.length*100).toFixed(0)+"%":"—")+"</b></span>"+
  "<span>PF: <b>"+(gl>0?(gw/gl).toFixed(2):"—")+"</b></span><span>ΣR: <b class='"+(sum>=0?"win":"loss")+"'>"+(sum>=0?"+":"")+sum.toFixed(2)+"</b></span>"+
  "<span>Итог ₽: <b class='"+(rub>=0?"win":"loss")+"'>"+(rub>=0?"+":"")+money(rub)+" ₽</b></span>";}
$("j_search").oninput=renderJournal;
$("j_filter").onchange=renderJournal;
$("j_sort").onchange=renderJournal;
$("j_clear").onclick=async()=>{
 if(!confirm("Удалить все сделки из журнала?"))return;
 await fetch("/api/trades/clear",{method:"POST"});loadJournal();};

function zoomX(cid,factor,frac,isHist){
 const gd=$(cid),fl=gd._fullLayout;if(!fl||!fl.xaxis)return;
 const r=Array.isArray(fl.xaxis.range)?fl.xaxis.range:null;if(!r)return;
 const off=isHist?(H.win?H.win.lo:0):0,n=isHist?H.data.length:chartData.length;
 if(!n)return;
 const A=r[0]+off,B=r[1]+off,anchor=A+(B-A)*frac;
 let na=anchor-(anchor-A)*factor,nb=anchor+(B-anchor)*factor;
 if(nb-na<10){const c=(na+nb)/2;na=c-5;nb=c+5;}
 na=Math.max(-0.5,na);nb=Math.min(n-0.5,nb);
 if(nb-na<10)return;
 if(isHist)zoomAbs(Math.round(na),Math.round(nb));
 else Plotly.relayout(gd,{"xaxis.range":[na,nb]});}
function zoomY(cid,factor,py){
 const gd=$(cid),fl=gd._fullLayout;if(!fl)return;
 const T=fl.margin.t,ph=fl.height-T-fl.margin.b;if(ph<=0)return;
 const frac=1-(py-T)/ph;
 let key="yaxis";if(frac<0.42&&frac>=0.24)key="yaxis2";else if(frac<0.24)key="yaxis3";
 const ax=fl[key];if(!ax||!Array.isArray(ax.range))return;
 const lo=ax.range[0],hi=ax.range[1],v=ax.p2c(py-T);
 let nlo=v-(v-lo)*factor,nhi=v+(hi-v)*factor;
 if(key==="yaxis2")nlo=Math.max(0,nlo);
 if(!(nhi>nlo))return;
 rangeLock=true;
 Plotly.relayout(gd,{[key+".range"]:[nlo,nhi]});
 setTimeout(()=>{rangeLock=false;},70);}
function attachAxis(cid,xid,yid,isHist){
 const xs=$(xid),ys=$(yid),gd=$(cid);
 if(!xs||!ys||!gd)return;
 const fracX=cx=>{const fl=gd._fullLayout;if(!fl)return .5;
  const r=gd.getBoundingClientRect(),L=fl.margin.l,W=fl.width,R=fl.margin.r;
  return Math.min(1,Math.max(0,(cx-r.left-L)/Math.max(1,W-L-R)));};
 let raf=0,acc=0,frac=.5,last=0,mode=null;
 const flush=()=>{raf=0;if(!mode)return;const d=acc;acc=0;
  if(mode==="x")zoomX(cid,Math.exp(-d/220),frac,isHist);
  else zoomY(cid,Math.exp(d/220),last-gd.getBoundingClientRect().top);};
 const move=e=>{
  if(mode==="x"){acc+=e.clientX-last;last=e.clientX;}
  else{acc+=e.clientY-last;last=e.clientY;}
  if(!raf)raf=requestAnimationFrame(flush);};
 const up=()=>{mode=null;document.removeEventListener("mousemove",move);
  document.removeEventListener("mouseup",up);document.body.style.cursor="";};
 const down=(e,m)=>{e.preventDefault();mode=m;last=(m==="x")?e.clientX:e.clientY;
  if(m==="x")frac=fracX(e.clientX);
  acc=0;document.body.style.cursor=(m==="x")?"ew-resize":"ns-resize";
  document.addEventListener("mousemove",move);document.addEventListener("mouseup",up);};
 xs.addEventListener("mousedown",e=>down(e,"x"));
 ys.addEventListener("mousedown",e=>down(e,"y"));
 xs.addEventListener("wheel",e=>{e.preventDefault();
  zoomX(cid,Math.exp(e.deltaY/600),fracX(e.clientX),isHist);},{passive:false});
 ys.addEventListener("wheel",e=>{e.preventDefault();
  zoomY(cid,Math.exp(e.deltaY/600),e.clientY-gd.getBoundingClientRect().top);},{passive:false});
 xs.addEventListener("dblclick",()=>{
  if(isHist){if(!H.ready)return;H.view=hClampView(0,H.data.length-1);hBuildWindow(true);renderHistory(false);}
  else{rangeLock=true;Plotly.relayout(gd,{"xaxis.autorange":true});
   setTimeout(()=>{rangeLock=false;onMainRelayout();},80);}});
 ys.addEventListener("dblclick",e=>{
  const fl=gd._fullLayout;if(!fl)return;
  const py=e.clientY-gd.getBoundingClientRect().top;
  const T=fl.margin.t,ph=fl.height-T-fl.margin.b,frac=1-(py-T)/ph;
  let key="yaxis";if(frac<0.42&&frac>=0.24)key="yaxis2";else if(frac<0.24)key="yaxis3";
  rangeLock=true;Plotly.relayout(gd,{[key+".autorange"]:true});
  setTimeout(()=>{rangeLock=false;},80);});}

let FS_EL=null;
function fsPaint(){
 const nat=document.fullscreenElement||document.webkitFullscreenElement||null;
 const cur=nat||FS_EL;
 [["chartWrap","fsChart"],["hBox","fsHist"]].forEach(p=>{
  const el=$(p[0]),btn=$(p[1]);if(!el||!btn)return;
  const on=(cur===el);
  btn.textContent=on?"✕":"⛶";
  btn.title=on?"Выйти из полного экрана (Esc)":"Во весь экран";});}
function fsResize(){
 setTimeout(()=>{
  if(chartData.length){Plotly.Plots.resize("chart");onMainRelayout();}
  if(H.ready&&H.data.length){Plotly.Plots.resize("hchart");hRelayoutView();}
 },140);}
function fsToggle(id){
 const el=$(id);if(!el)return;
 const nat=document.fullscreenElement||document.webkitFullscreenElement;
 if(nat){const ex=document.exitFullscreen||document.webkitExitFullscreen;if(ex)ex.call(document);return;}
 if(FS_EL===el){el.classList.remove("maximized");document.body.classList.remove("noscroll");
  FS_EL=null;fsPaint();fsResize();return;}
 const fb=()=>{el.classList.add("maximized");document.body.classList.add("noscroll");
  FS_EL=el;fsPaint();fsResize();};
 const req=el.requestFullscreen||el.webkitRequestFullscreen;
 if(req){try{const p=req.call(el);if(p&&p.catch)p.catch(fb);}catch(e){fb();}}
 else fb();}
document.addEventListener("fullscreenchange",()=>{fsPaint();fsResize();});
document.addEventListener("webkitfullscreenchange",()=>{fsPaint();fsResize();});
document.addEventListener("keydown",e=>{
 if(e.key==="Escape"&&FS_EL){FS_EL.classList.remove("maximized");
  document.body.classList.remove("noscroll");FS_EL=null;fsPaint();fsResize();}});

window.addEventListener("resize",()=>{
 if(curTab==="chart"&&chartData.length)Plotly.Plots.resize("chart");
 if(curTab==="history"&&H.ready){Plotly.Plots.resize("hchart");
  if(H.trades.length){Plotly.Plots.resize("hEquity");Plotly.Plots.resize("hEquityRub");}}});

async function init(){
 try{const m=await (await fetch("/api/meta")).json();
  SYMBOLS=m.symbols||["RIH7"];AGGT=m.agg_tfs||AGGT;AGGN=m.agg_names||AGGN;}
 catch(e){SYMBOLS=["RIH7"];}
 SYMBOLS.forEach(s=>$("symbol").appendChild(new Option(s,s)));
 curSymbol=SYMBOLS[0];$("symbol").value=curSymbol;
 $("symbol").onchange=()=>{curSymbol=$("symbol").value;loadChart();};
 buildTfBar();
 document.querySelectorAll("#historyWrap .grid-params input").forEach(el=>{
  el.addEventListener("input",scheduleRun);el.addEventListener("change",scheduleRun);});
 const hb=$("h_auto");
 if(hb)hb.addEventListener("change",()=>{if(hb.checked)scheduleRun();});
 attachAxis("chart","axX","axY",false);
 attachAxis("hchart","haxX","haxY",true);
 $("fsChart").onclick=()=>fsToggle("chartWrap");
 $("fsHist").onclick=()=>fsToggle("hBox");
 fsPaint();
 tradeInspectorInit();
 loadChart();pollStatus();
 setInterval(pollStatus,15000);
 setInterval(()=>{if(curTab==="chart"&&$("auto").checked)loadChart();},30000);}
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
