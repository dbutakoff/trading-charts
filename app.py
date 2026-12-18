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
VERSION = "test1-v13"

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

DB_DIR = "/data" if os.path.isdir("/data") else "."
DB_PATH = os.path.join(DB_DIR, "trades.db")

def get_db():
    c = sqlite3.connect(DB_PATH, timeout=30)
    c.row_factory = sqlite3.Row
    c.execute("""CREATE TABLE IF NOT EXISTS trades (
        id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT, symbol TEXT, direction TEXT,
        entry REAL, stop REAL, target REAL, lots REAL, point_value REAL, note TEXT,
        status TEXT DEFAULT 'open', exit_price REAL, result_r REAL)""")
    c.execute("""CREATE TABLE IF NOT EXISTS hist_bars (
        symbol TEXT, time INTEGER, o REAL, h REAL, l REAL, c REAL, v REAL,
        PRIMARY KEY (symbol, time))""")
    c.execute("""CREATE TABLE IF NOT EXISTS delta_bars (
        symbol TEXT, tf INTEGER, time INTEGER, delta REAL, PRIMARY KEY (symbol, tf, time))""")
    c.execute("""CREATE TABLE IF NOT EXISTS settings (k TEXT PRIMARY KEY, v TEXT)""")
    try:
        c.execute("ALTER TABLE trades ADD COLUMN result_r REAL")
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
                out.append((exp.timestamp(), fam + letter + str(y)[2:], int(life.timestamp())))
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
        return {"candles": [], "rolls": [], "contracts": [], "symbol": label}
    order = [c for c in codes if c in data]
    if len(order) == 1:
        code = order[0]
        return {"candles": data[code], "rolls": [], "contracts": [code], "symbol": label}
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
    candles = []; rolls = []
    for k, (code, bars) in enumerate(segs):
        off = offs[k]
        if k > 0:
            rolls.append({"time": bars[0]["time"], "from": segs[k - 1][0], "to": code})
        for bar in bars:
            candles.append({"time": bar["time"], "open": bar["open"] + off, "high": bar["high"] + off,
                            "low": bar["low"] + off, "close": bar["close"] + off, "volume": bar["volume"]})
    return {"candles": candles, "rolls": rolls, "contracts": [s[0] for s in segs], "symbol": label}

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
                time.sleep(0.5)
                r = requests.get(BASE_URL, headers=HEADERS,
                                 params={"symbol": symbol, "exchange": "MOEX", "from": cur, "to": to, "tf": tf}, timeout=20)
            if r.status_code == 200:
                h = r.json().get("history", [])
                if h: got.extend(h)
        except Exception as e:
            print("fetch:", e)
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
print("=== TERMINAL", VERSION, "| ACTIVE:", ACTIVE, "===")

# ---------- live ----------
LOCK = threading.Lock()
DELTA = {}
GUID = {}
WSOK = {"connected": False, "errors": [], "trades": 0, "saved": 0}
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

def on_open(ws):
    WSOK["connected"] = True; GUID.clear()
    tok = WSOK.get("jwt") or TOKEN_ALOR
    for s in ACTIVE:
        g = str(uuid.uuid4()); GUID[g] = s
        ws.send(json.dumps({"opcode": "AllTradesGetAndSubscribe", "guid": g, "token": tok, "code": s,
                            "exchange": "MOEX", "instrumentGroup": "RFUD", "format": "Simple"}))

def on_msg(ws, m):
    try: msg = json.loads(m)
    except Exception: return
    if msg.get("httpCode") not in (None, 200): return
    s = GUID.get(msg.get("guid")); d = msg.get("data")
    if not s or d is None: return
    for it in (d if isinstance(d, list) else [d]):
        if isinstance(it, dict): ingest_trade(s, it)

def on_err(ws, e):
    WSOK["connected"] = False
    WSOK["errors"] = (WSOK["errors"] + [str(e)[:80]])[-5:]

def on_close(ws, a, b): WSOK["connected"] = False

def ws_loop():
    while True:
        t = jwt(); WSOK["jwt"] = t
        try:
            w = websocket.WebSocketApp(WS_URL, on_open=on_open, on_message=on_msg, on_error=on_err, on_close=on_close)
            w.run_forever(ping_interval=30, ping_timeout=15)
        except Exception as e:
            WSOK["errors"] = (WSOK["errors"] + [str(e)[:80]])[-5:]
        time.sleep(5)

def candle_ping():
    tok = WSOK.get("jwt") or jwt()
    if not tok: return
    s = FOCUS["symbol"]; tf = FOCUS["tf"]; g = str(uuid.uuid4())
    def op(w):
        w.send(json.dumps({"opcode": "CandlesGetAndSubscribe", "guid": g, "token": tok, "code": s,
                           "exchange": "MOEX", "instrumentGroup": "RFUD", "tf": tf, "format": "Simple"}))
    def ms(w, m):
        try: msg = json.loads(m)
        except Exception: return
        if msg.get("guid") != g: return
        d = msg.get("data")
        if d is None: return
        for it in (d if isinstance(d, list) else [d]):
            if isinstance(it, dict) and "open" in it: ingest_candle(s, tf, it)
    w = websocket.WebSocketApp(WS_URL, on_open=op, on_message=ms)
    t = threading.Timer(4.0, lambda: w.close()); t.daemon = True; t.start()
    try: w.run_forever()
    except Exception: pass
    t.cancel()

def candle_loop():
    while True:
        candle_ping(); time.sleep(5)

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
            print("flush:", e)

with LOCK:
    for s in ACTIVE: DELTA.setdefault(s, new_state())
threading.Thread(target=ws_loop, daemon=True).start()
threading.Thread(target=candle_loop, daemon=True).start()
threading.Thread(target=flush_loop, daemon=True).start()

def live_candles(sym, tf):
    now = int(time.time())
    with LOCK:
        m = LIVE.get(sym, {}).get(tf, {})
        if m and now - max(m) < 1800:
            return sorted(m.values(), key=lambda c: c["time"])
    return fetch_range(sym, tf, now - CHART_DAYS.get(tf, 12) * 86400, now)

# ---------- strategy Тест1 ----------
P0 = {"sess_from": "07:20", "sess_to": "22:00", "sess_mult": 1.0, "bar_mult": 2.0, "range_mult": 1.0,
      "close_pct": 15.0, "eng_min": 1, "eng_max": 4, "eng_vol": 0.30, "narrow_r": 0.5, "narrow_m": 3.0,
      "retest": 12, "buf": 0.0, "r1": 2.0, "r2": 4.0, "reverse": True, "hold": 240}

def mins(s):
    try:
        h, m = str(s).strip().split(":"); return int(h) * 60 + int(m)
    except Exception: return None

class Ctx:
    def __init__(self, cs, p):
        self.cs = cs; self.p = p
        self.sf = mins(p["sess_from"]) or 440
        self.st = mins(p["sess_to"]) or 1320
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
        return {"i": i, "time": c["time"], "dir": d, "mid": (hi + lo) / 2.0, "stop": stop, "ne": ne}

def backtest(cs, p):
    ctx = Ctx(cs, p); n = len(cs)
    sigs = []; by = {}
    for i in range(31, n):
        s = ctx.signal(i)
        if s: sigs.append(s); by[i] = s
    r1 = float(p["r1"]); r2 = float(p["r2"]); retest = max(1, int(p["retest"]))
    rev = bool(p["reverse"]); hold = max(1, int(p["hold"]))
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
        t1 = entry + r1 * risk if d == "long" else entry - r1 * risk
        t2 = entry + r2 * risk if d == "long" else entry - r2 * risk
        p1 = p2 = 0.5; real = 0.0; cur = stop0; t1ok = False; be = False; ex = []; fi = ei
        for j in range(ei, min(ei + hold, n)):
            b = cs[j]
            hit = (b["low"] <= cur) if d == "long" else (b["high"] >= cur)
            if hit:
                w = p1 + p2
                if w > 0:
                    real += w * ((cur - entry) / risk if d == "long" else (entry - cur) / risk); ex.append((w, cur))
                p1 = p2 = 0.0; fi = j; break
            if p1 > 0 and ((b["high"] >= t1) if d == "long" else (b["low"] <= t1)):
                real += p1 * r1; ex.append((p1, t1)); p1 = 0.0; t1ok = True; cur = entry; be = True
            if p2 > 0 and ((b["high"] >= t2) if d == "long" else (b["low"] <= t2)):
                real += p2 * r2; ex.append((p2, t2)); p2 = 0.0; fi = j; break
            if rev and j > i:
                rs = by.get(j)
                if rs and rs["dir"] != d:
                    w = p1 + p2
                    if w > 0:
                        px = b["close"]
                        real += w * ((px - entry) / risk if d == "long" else (entry - px) / risk); ex.append((w, px))
                    p1 = p2 = 0.0; fi = j; break
            fi = j
        if p1 + p2 > 0:
            px = cs[fi]["close"]; w = p1 + p2
            real += w * ((px - entry) / risk if d == "long" else (entry - px) / risk); ex.append((w, px))
        until = fi
        wsum = sum(w for w, _ in ex) or 1.0
        avg = sum(w * px for w, px in ex) / wsum
        note = "сигнал %s | поглощ. %d | T1 %s%s" % (
            datetime.fromtimestamp(cs[i]["time"], MSK).strftime("%d.%m.%y %H:%M"),
            s["ne"], "взят" if t1ok else "нет", " | б/у" if be else "")
        trades.append({"entry_time": cs[ei]["time"], "entry": round(entry, 6), "stop": round(stop0, 6),
                       "target": round(t2, 6), "target1": round(t1, 6), "direction": d,
                       "exit_time": cs[fi]["time"], "exit_price": round(avg, 6),
                       "result_r": round(real, 2), "bars_held": fi - ei, "note": note})
    return trades

def stats_of(trades):
    w = [t for t in trades if t["result_r"] > 0]; l = [t for t in trades if t["result_r"] <= 0]
    tot = sum(t["result_r"] for t in trades)
    pw = sum(t["result_r"] for t in w); pl = abs(sum(t["result_r"] for t in l))
    return {"total": len(trades), "wins": len(w), "losses": len(l),
            "winrate": round(len(w) / len(trades) * 100, 1) if trades else 0,
            "pf": round(pw / pl, 2) if pl > 0 else None, "total_r": round(tot, 2)}

# ---------- history job ----------
HIST = {"ready": False, "running": False, "done": 0, "total": 0, "log": [], "error": None, "data": None}

def hist_range():
    a = int(datetime(2026, 1, 1, tzinfo=MSK).timestamp())
    b = min(int(time.time()), int(datetime(2026, 12, 31, 23, 59, 59, tzinfo=MSK).timestamp()))
    return a, b

def hist_job(force=False):
    if HIST["running"]: return
    HIST.update(running=True, done=0, total=0, log=[], error=None)
    a, b = hist_range()
    try:
        parts = contracts_for("RI", a, b)
        jobs = []
        for p in parts:
            aa = max(a, p["life"]); bb = min(b, p["exp"] + 86400)
            if bb <= aa: continue
            chunk = BASE_TF * 500; cur = aa
            while cur < bb:
                to = min(cur + chunk, bb); jobs.append((p["code"], cur, to)); cur = to
        HIST["total"] = len(jobs)
        if not force and setting("hist2026") == "1":
            HIST["done"] = len(jobs)
            HIST["log"].append("данные уже в локальной базе — пропускаю загрузку")
        else:
            for code, aa, bb in jobs:
                try:
                    r = requests.get(BASE_URL, headers=HEADERS,
                                     params={"symbol": code, "exchange": "MOEX", "from": aa, "to": bb, "tf": BASE_TF}, timeout=25)
                    if r.status_code == 200:
                        store_put(code, r.json().get("history", []))
                    else:
                        HIST["log"].append("%s: HTTP %d" % (code, r.status_code))
                except Exception as e:
                    HIST["log"].append("%s: %s" % (code, str(e)[:60]))
                HIST["done"] += 1
            setting("hist2026", "1")
        series = build_series("RI", a, b, True)
        HIST["data"] = series
        HIST["ready"] = bool(series["candles"])
        if not HIST["ready"]: HIST["error"] = "по RTS за 2026 год данных не получено"
        HIST["log"].append("готово: %d баров, контракты %s" % (len(series["candles"]), " → ".join(series["contracts"])))
    except Exception as e:
        HIST["error"] = str(e)[:160]
    finally:
        HIST["running"] = False

def ensure_hist(force=False):
    if HIST["ready"] and not force: return
    if HIST["running"]: return
    threading.Thread(target=hist_job, args=(force,), daemon=True).start()

# ---------- online agent ----------
AG = {"running": False, "symbol": ACTIVE[0], "tf": 300, "p": dict(P0), "cursor": 0,
      "pending": None, "pos": None, "log": [], "opened": 0, "closed": 0, "last": 0, "error": None}

def journal_open(sym, d, entry, stop, target, note):
    c = get_db()
    cur = c.execute("INSERT INTO trades (ts,symbol,direction,entry,stop,target,lots,point_value,note,status) VALUES (?,?,?,?,?,?,?,?,?,'open')",
                    (time.strftime("%Y-%m-%d %H:%M"), sym, d, entry, stop, target, 1, 10, note))
    c.commit(); tid = cur.lastrowid; c.close(); return tid

def journal_close(tid, px, r, note):
    c = get_db()
    c.execute("UPDATE trades SET status='closed', exit_price=?, result_r=?, note=? WHERE id=?", (px, r, note, tid))
    c.commit(); c.close()

def ag_log(s):
    AG["log"] = (AG["log"] + [time.strftime("%H:%M:%S") + " " + s])[-40:]

def ag_close(px, ts, why):
    q = AG["pos"]
    if not q: return
    r = (px - q["entry"]) / q["risk"] if q["dir"] == "long" else (q["entry"] - px) / q["risk"]
    rem = q["p1"] + q["p2"]
    if rem > 0: q["real"] += rem * r
    q["p1"] = q["p2"] = 0.0
    note = "Тест1 · онлайн · %s · T1 %s%s · %.2fR" % (why, "взят" if q["t1"] else "нет", " · б/у" if q["be"] else "", q["real"])
    if q.getjid if False else q.get("jid"):
        journal_close(q["jid"], round(px, 6), round(q["real"], 2), note)
    AG["closed"] += 1
    ag_log("закрыта %s @ %s (%.2fR, %s)" % (q["dir"], round(px, 2), q["real"], why))
    AG["pos"] = None

def ag_step():
    sym = AG["symbol"]; tf = AG["tf"]; p = AG["p"]
    cs = live_candles(sym, tf)
    if len(cs) < 60: return
    ctx = Ctx(cs, p)
    sig = {}
    for i in range(max(31, len(cs) - 400), len(cs) - 1):
        s = ctx.signal(i)
        if s: sig[cs[i]["time"]] = s
    start = 0
    if AG["cursor"]:
        for i, c in enumerate(cs):
            if c["time"] > AG["cursor"]: start = i; break
        else:
            return
    start = max(start, 32)
    r1 = float(p["r1"]); r2 = float(p["r2"]); retest = max(1, int(p["retest"]))
    for i in range(start, len(cs) - 1):
        b = cs[i]; prev_t = cs[i - 1]["time"]
        q = AG["pos"]
        if q:
            hit = (b["low"] <= q["stop"]) if q["dir"] == "long" else (b["high"] >= q["stop"])
            if hit:
                ag_close(q["stop"], b["time"], "стоп" if not q["be"] else "б/у")
            else:
                if q["p1"] > 0 and ((b["high"] >= q["t1"]) if q["dir"] == "long" else (b["low"] <= q["t1"])):
                    q["real"] += q["p1"] * r1; q["p1"] = 0.0; q["t1"] = True; q["stop"] = q["entry"]; q["be"] = True
                    ag_log("T1 2R взят, стоп в б/у")
                if q["p2"] > 0 and ((b["high"] >= q["t2"]) if q["dir"] == "long" else (b["low"] <= q["t2"])):
                    q["real"] += q["p2"] * r2; q["p2"] = 0.0
                    ag_close(q["t2"], b["time"], "тейк 4R")
                elif p["reverse"]:
                    rs = sig.get(prev_t)
                    if rs and rs["dir"] != q["dir"]:
                        ag_close(b["close"], b["time"], "обратный сигнал")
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
                    if risk > 0:
                        t1 = entry + r1 * risk if pd["dir"] == "long" else entry - r1 * risk
                        t2 = entry + r2 * risk if pd["dir"] == "long" else entry - r2 * risk
                        jid = journal_open(sym, pd["dir"], round(entry, 6), round(stop, 6), round(t2, 6),
                                           "Тест1 · онлайн · вход по тесту середины")
                        AG["pos"] = {"dir": pd["dir"], "entry": entry, "stop": stop, "t1": t1, "t2": t2,
                                     "risk": risk, "p1": 0.5, "p2": 0.5, "real": 0.0, "t1": False,
                                     "be": False, "jid": jid, "time": b["time"]}
                        AG["opened"] += 1
                        ag_log("ВХОД %s @ %s, стоп %s" % (pd["dir"], round(entry, 2), round(stop, 2)))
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
    AG["last"] = int(time.time())

def ag_loop():
    while True:
        if AG["running"]:
            try:
                ag_step(); AG["error"] = None
            except Exception as e:
                AG["error"] = str(e)[:160]
        time.sleep(15)

threading.Thread(target=ag_loop, daemon=True).start()

# ---------- api ----------
@app.route("/api/meta")
def meta():
    return jsonify({"symbols": ACTIVE, "tf_names": TF_NAMES, "agg_tfs": AGG_TFS, "agg_names": AGG_NAMES,
                    "strategy": STRATEGY, "params": P0, "version": VERSION})

@app.route("/api/focus", methods=["POST"])
def focus():
    d = request.get_json(force=True)
    if d.get("symbol") in ACTIVE: FOCUS["symbol"] = d["symbol"]
    try:
        tf = int(d.get("tf"))
        if tf in TFS: FOCUS["tf"] = tf
    except (TypeError, ValueError): pass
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
    return jsonify({"ws": WSOK["connected"], "trades": n, "saved": WSOK["saved"],
                    "agent": {"running": AG["running"], "symbol": AG["symbol"], "tf": AG["tf"],
                              "opened": AG["opened"], "closed": AG["closed"], "log": AG["log"][-12:],
                              "pending": AG["pending"], "error": AG["error"],
                              "pos": ({"dir": AG["pos"]["dir"], "entry": AG["pos"]["entry"],
                                       "stop": AG["pos"]["stop"], "t1": AG["pos"]["t1"], "t2": AG["pos"]["t2"],
                                       "be": AG["pos"]["be"], "t1hit": AG["pos"]["t1"],
                                       "real": round(AG["pos"]["real"], 2)} if AG["pos"] else None)}})

@app.route("/api/history/data")
def history_data():
    force = request.args.get("force") == "1"
    if force:
        HIST["ready"] = False; HIST["data"] = None
    ensure_hist(force)
    if not HIST["ready"]:
        return jsonify({"ready": False, "running": HIST["running"], "done": HIST["done"],
                        "total": HIST["total"], "log": HIST["log"][-6:], "error": HIST["error"]})
    a, b = hist_range()
    d = HIST["data"]
    return jsonify({"ready": True, "symbol": d["symbol"], "candles": d["candles"], "rolls": d["rolls"],
                    "contracts": d["contracts"], "base_tf": BASE_TF,
                    "from": datetime.fromtimestamp(a, MSK).strftime("%d.%m.%Y"),
                    "to": datetime.fromtimestamp(b, MSK).strftime("%d.%m.%Y")})

@app.route("/api/history/run", methods=["POST"])
def history_run():
    if not HIST["ready"] or not HIST["data"]:
        return jsonify({"error": "история ещё не загружена"}), 400
    p = dict(P0); p.update(request.get_json(force=True).get("params", {}))
    cs = HIST["data"]["candles"]
    trades = backtest(cs, p)
    return jsonify({"trades": trades, "stats": stats_of(trades), "bars": len(cs), "strategy": STRATEGY})

@app.route("/api/agent/start", methods=["POST"])
def agent_start():
    d = request.get_json(force=True)
    p = dict(P0); p.update(d.get("params", {}))
    sym = d.get("symbol") if d.get("symbol") in ACTIVE else FOCUS["symbol"]
    AG.update(running=True, symbol=sym, tf=300, p=p, cursor=0, pending=None, pos=None,
              opened=0, closed=0, error=None)
    AG["log"] = []
    ag_log("стратегия Тест1 запущена на %s (5м)" % sym)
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
  nav button{background:var(--chrome2);color:var(--chrome-ink);border:1px solid var(--chrome-line);border-radius:4px;padding:6px 14px;font-size:13px;cursor:pointer;transition:background .15s,transform .1s}
  nav button:hover{background:#232329}
  nav button:active{transform:translateY(1px)}
  nav button.active{background:var(--accent);border-color:var(--accent);color:#fff;font-weight:600}
  nav .spacer{flex:1}
  nav .snd{padding:6px 10px}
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
  .strip .grp{display:flex;align-items:center;gap:5px}
  .strip .grp span{color:#9a9a9a;font-size:11px;white-space:nowrap}
  .strip input,.strip select{width:74px;padding:4px 6px;font-size:11px}
  .strip input[type=time]{width:88px}
  .strip .go{background:var(--accent);border-color:var(--accent);color:#fff;font-weight:700;padding:6px 14px;cursor:pointer}
  .strip .go:hover{background:var(--accent-hi)}
  .strip .stop{background:#2a1618;border-color:#5a2b2b;color:#ff9d9d;cursor:pointer;padding:6px 12px}
  .strip .tagname{color:#fff;font-weight:700;font-size:12px;padding:3px 9px;border:1px solid var(--accent);border-radius:11px;background:rgba(47,158,68,.16)}
  #chartWrap{position:relative;background:#fff}
  #chart{width:100%;height:calc(100vh - 148px);min-height:380px}
  .cross{position:absolute;inset:0;width:100%;height:100%;pointer-events:none;z-index:5}
  .ch-badge{position:absolute;pointer-events:none;z-index:6;background:#000;color:#fff;font-size:11px;padding:2px 6px;border-radius:2px;white-space:nowrap;display:none;font-variant-numeric:tabular-nums}
  .wrap{padding:14px;max-width:1360px;margin:0 auto}
  .card{background:var(--paper);border:1px solid var(--line);border-radius:7px;padding:14px;margin-bottom:14px;box-shadow:0 1px 2px rgba(0,0,0,.06)}
  .card h3{margin:0 0 10px;font-size:14px;border-left:3px solid var(--accent);padding-left:8px;display:flex;align-items:center;gap:8px;flex-wrap:wrap}
  .card h3 .tag{font-size:11px;font-weight:600;color:var(--muted);background:var(--surface);border:1px solid var(--line);border-radius:10px;padding:1px 8px}
  .row{display:flex;flex-wrap:wrap;gap:10px;align-items:end}
  .row div{display:flex;flex-direction:column;gap:3px}
  .row small{color:var(--muted)}
  .row select,.row input,.row button{background:#fff;color:#000;border:1px solid var(--line)}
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
  #h_trades tbody tr{cursor:pointer;transition:background .12s}
  #h_trades tbody tr:hover{background:var(--info-soft)}
  #h_trades tbody tr.sel{background:var(--up-soft);box-shadow:inset 3px 0 0 var(--accent)}
  .win{color:var(--up)} .loss{color:var(--dn)}
  .stats{display:flex;flex-wrap:wrap;gap:12px;font-size:13px}
  .stats span{background:var(--surface);border:1px solid var(--line);border-radius:6px;padding:6px 10px}
  .stats b{font-size:15px}
  .grid-params{display:grid;grid-template-columns:repeat(auto-fit,minmax(146px,1fr));gap:10px;margin-top:10px}
  .grid-params label{display:flex;flex-direction:column;gap:3px;font-size:12px;color:var(--muted)}
  .grid-params input,.grid-params select{background:#fff;color:#000;border:1px solid var(--line)}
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
  .chartBox{position:relative;background:#fff;border:1px solid var(--line);border-radius:6px;overflow:hidden}
  #hchart{width:100%;height:64vh;min-height:420px}
  #hEquity{width:100%;height:180px}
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
  @media (max-width:760px){
    nav{flex-wrap:wrap} nav .status{width:100%;order:9}
    #chart{height:calc(100vh - 210px)}
    #hchart{height:56vh;min-height:330px}
    .stats span{flex:1 1 44%}
    .strip input,.strip select{width:64px}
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
  <button class="snd" id="sndBtn" title="Звуковые оповещения о сделках">🔔 Звук вкл</button>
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
  <div class="grp"><span>объём×</span><input type="number" id="a_bar" step="0.1" value="2"></div>
  <div class="grp"><span>закрытие%</span><input type="number" id="a_close" step="1" value="15"></div>
  <div class="grp"><span>погл. доля</span><input type="number" id="a_eng" step="0.05" value="0.3"></div>
  <div class="grp"><span>тест, баров</span><input type="number" id="a_retest" value="12"></div>
  <div class="grp"><span>T1 R</span><input type="number" id="a_r1" step="0.5" value="2"></div>
  <div class="grp"><span>T2 R</span><input type="number" id="a_r2" step="0.5" value="4"></div>
  <div class="grp"><span>сессия</span><input type="time" id="a_from" value="07:20"><input type="time" id="a_to" value="22:00"></div>
  <div class="grp"><span>обратный выход</span><input type="checkbox" id="a_rev" checked style="width:auto"></div>
</div>

<div id="chartWrap">
  <div id="chart"></div>
  <svg class="cross" id="crosshair">
    <line id="chV" stroke="#000" stroke-width="1" stroke-dasharray="4,3" visibility="hidden"></line>
    <line id="chH" stroke="#000" stroke-width="1" stroke-dasharray="4,3" visibility="hidden"></line>
  </svg>
  <div class="ch-badge" id="chPrice"></div><div class="ch-badge" id="chTime"></div>
</div>

<div id="agentPanel" class="wrap" style="display:none;padding-top:10px">
  <div class="card">
    <h3>Онлайн-сделки <span class="tag" id="agSym">—</span></h3>
    <div class="poscard" id="agPos"></div>
    <div class="box" id="agLog">Стратегия остановлена.</div>
  </div>
</div>

<div id="historyWrap" class="wrap" style="display:none">
  <div class="card">
    <h3>RTS · вся история 2026 <span class="tag" id="h_range">—</span> <span class="tag" id="h_contracts">—</span></h3>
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
      <label><input type="checkbox" id="h_showAll" checked> все сделки на графике</label>
      <label><input type="checkbox" id="h_zoomSel" checked> приближать к выбранной сделке</label>
      <button class="ghost mini" id="h_csv">⬇ CSV сделок</button>
    </div>
    <div class="prog" id="h_progWrap"><i id="h_prog"></i></div>
    <div class="box" id="h_status">Загружаю историю RTS за 2026 год…</div>
  </div>

  <div class="card">
    <h3>График истории <span class="tag" id="h_tag">—</span></h3>
    <div class="chartBox">
      <div id="hchart"></div>
      <svg class="cross" id="hcross">
        <line id="hchV" stroke="#000" stroke-width="1" stroke-dasharray="4,3" visibility="hidden"></line>
        <line id="hchH" stroke="#000" stroke-width="1" stroke-dasharray="4,3" visibility="hidden"></line>
      </svg>
      <div class="ch-badge" id="hchPrice"></div><div class="ch-badge" id="hchTime"></div>
      <div class="empty" id="h_empty"><b>Идёт загрузка</b>Первый раз история качается с брокера, дальше она хранится локально и открывается мгновенно.</div>
    </div>
    <div class="legend">
      <span><i class="sw" style="background:#000"></i>бары / объём</span>
      <span><i class="sw" style="background:var(--up)"></i>лонг / прибыль</span>
      <span><i class="sw" style="background:var(--dn)"></i>шорт / убыток</span>
      <span><i class="sw" style="background:var(--warn)"></i>склейка / стоп</span>
      <span><i class="sw" style="background:var(--info)"></i>выбранная сделка</span>
    </div>
  </div>

  <div class="card">
    <h3>Стратегия Тест1 на истории <span class="tag" id="h_runTag">не запущена</span></h3>
    <div class="row">
      <button class="run" id="h_run">▶ Запуск</button>
      <button class="ghost" id="h_clear">Убрать сделки</button>
      <span class="note" style="margin:0">Сигналы считаются на 5 минутках. ТФ графика можно менять — сделки останутся на своих местах.</span>
    </div>
    <div class="grid-params">
      <label>Сессия с (МСК)<input type="time" id="p_from" value="07:20"></label>
      <label>Сессия по (МСК)<input type="time" id="p_to" value="22:00"></label>
      <label>Объём &gt; ср. 2 сессий ×<input type="number" id="p_sess" step="0.1" value="1"></label>
      <label>Объём &gt; ср. 30 баров ×<input type="number" id="p_bar" step="0.1" value="2"></label>
      <label>Размер бара &gt; ср. 30 ×<input type="number" id="p_range" step="0.1" value="1"></label>
      <label>Закрытие в крайних, %<input type="number" id="p_close" step="1" value="15"></label>
      <label>Поглощение, мин баров<input type="number" id="p_emin" value="1"></label>
      <label>Поглощение, макс баров<input type="number" id="p_emax" value="4"></label>
      <label>Объём поглощения, доля<input type="number" id="p_evol" step="0.05" value="0.3"></label>
      <label>Узкий бар: диапазон &lt;<input type="number" id="p_nr" step="0.1" value="0.5"></label>
      <label>Узкий бар: множитель ×<input type="number" id="p_nm" step="0.5" value="3"></label>
      <label>Окно теста середины<input type="number" id="p_retest" value="12"></label>
      <label>Отступ стопа, пункты<input type="number" id="p_buf" step="0.01" value="0"></label>
      <label>Тейк 1 (R), 50%<input type="number" id="p_r1" step="0.5" value="2"></label>
      <label>Тейк 2 (R), остаток<input type="number" id="p_r2" step="0.5" value="4"></label>
      <label>Макс. удержание, баров<input type="number" id="p_hold" value="240"></label>
      <label style="flex-direction:row;align-items:center;gap:6px;color:#000"><input type="checkbox" id="p_rev" checked> выход по обратному сигналу</label>
    </div>
    <div class="box" id="h_runStatus">Нажми «Запуск» — стратегия пройдёт по всему 2026 году и покажет каждую сделку.</div>
    <div class="stats" id="h_stats" style="margin-top:12px"></div>
    <div id="hEquity" style="margin-top:12px"></div>
    <div class="scroll" style="margin-top:12px">
      <table id="h_trades"><thead><tr><th>#</th><th>Вход</th><th>Напр.</th><th>Цена</th><th>Стоп</th><th>T1</th><th>T2</th><th>Выход</th><th>Баров</th><th>R</th></tr></thead><tbody></tbody></table>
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
        <option value="long">лонги</option><option value="short">шорты</option>
      </select>
      <select id="j_sort" style="background:#fff;color:#000;border:1px solid var(--line)">
        <option value="new">сначала новые</option><option value="old">сначала старые</option>
        <option value="r">по результату R</option>
      </select>
      <span class="grow"></span>
      <button class="danger mini" id="j_clear">Очистить журнал</button>
    </div>
    <div class="scroll" style="max-height:520px">
      <table id="j_table"><thead><tr><th>Дата</th><th>Инстр.</th><th>Напр.</th><th>Вход</th><th>Стоп</th><th>Тейк</th><th>Выход</th><th>R</th><th>Статус</th><th>Заметка</th><th></th></tr></thead><tbody></tbody></table>
    </div>
  </div>
</div>

<script>
const $=id=>document.getElementById(id);
const UP="#1e9e3e",DN="#e02020",INK="#000",ACCENT="#2f9e44",INFO="#1f77b4",WARN="#c8860d",VIOLET="#6c4bd8";
const TFN={60:"1м",300:"5м",3600:"1ч",14400:"4ч",86400:"1д"};
let AGGN={300:"5м",900:"15м",1800:"30м",3600:"1ч",14400:"4ч",86400:"1д"},AGGT=[300,900,1800,3600,14400,86400];
let SYMBOLS=[],curSymbol="RIH7",curTf=300,curType="ohlc",curTab="chart";
let chartData=[],chartLabels=[],chartDelta=[],agentMarks=[],agentPos=null;
let mainAttached=false,histAttached=false,rangeLock=false;
let sound=true,audioCtx=null,lastOpened=0,lastClosed=0;
const H={ready:false,base:[],rolls:[],contracts:[],tf:3600,data:[],labels:[],delta:[],
         trades:[],stats:null,selected:-1,from:"",to:"",poll:null};

function beep(kind){
  if(!sound)return;
  try{
    if(!audioCtx)audioCtx=new (window.AudioContext||window.webkitAudioContext)();
    const t=audioCtx.currentTime,o=audioCtx.createOscillator(),g=audioCtx.createGain();
    o.connect(g);g.connect(audioCtx.destination);
    o.type="triangle";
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
function setBox(id,t,k){const e=$(id);e.className="box"+(k?" "+k:"");e.textContent=t;}
function bucket(t,tf){return tf>=86400?Math.floor((t+10800)/86400)*86400-10800:Math.floor(t/tf)*tf;}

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
  marker:{symbol:"triangle-up",size:12,color:UP,line:{color:INK,width:1}},name:prefix+" лонг",hoverinfo:"text",
  text:L.map(t=>"Лонг "+fmtNum(t.entry)+"<br>стоп "+fmtNum(t.stop)+"<br>"+(t.note||""))});
 if(S.length)out.push({type:"scatter",mode:"markers",x:S.map(t=>labels[at(t.entry_time)]),y:S.map(t=>t.entry),
  marker:{symbol:"triangle-down",size:12,color:DN,line:{color:INK,width:1}},name:prefix+" шорт",hoverinfo:"text",
  text:S.map(t=>"Шорт "+fmtNum(t.entry)+"<br>стоп "+fmtNum(t.stop)+"<br>"+(t.note||""))});
 const E=list.filter(t=>t.exit_time&&at(t.exit_time)!==undefined);
 if(E.length)out.push({type:"scatter",mode:"markers",x:E.map(t=>labels[at(t.exit_time)]),y:E.map(t=>t.exit_price),
  marker:{symbol:"x",size:10,color:E.map(t=>t.result_r>0?UP:DN),line:{color:INK,width:1}},name:"Выход",hoverinfo:"text",
  text:E.map(t=>"Выход "+fmtNum(t.exit_price)+" ("+(t.result_r>0?"+":"")+t.result_r+"R)")});
 return out;}

function attachCross(cid,vid,hid,pid,tid,getLabels){
 const gd=$(cid),v=$(vid),h=$(hid),pb=$(pid),tb=$(tid);
 function hide(){v.setAttribute("visibility","hidden");h.setAttribute("visibility","hidden");pb.style.display="none";tb.style.display="none";}
 gd.addEventListener("mousemove",e=>{
  const fl=gd._fullLayout;if(!fl){hide();return;}
  const r=gd.getBoundingClientRect(),px=e.clientX-r.left,py=e.clientY-r.top;
  const L=fl.margin.l,T=fl.margin.t,W=fl.width,Hh=fl.height,R=fl.margin.r,B=fl.margin.b;
  if(px<L||px>W-R||py<T||py>Hh-B){hide();return;}
  v.setAttribute("x1",px);v.setAttribute("x2",px);v.setAttribute("y1",T);v.setAttribute("y2",Hh-B);
  h.setAttribute("y1",py);h.setAttribute("y2",py);h.setAttribute("x1",L);h.setAttribute("x2",W-R);
  v.setAttribute("visibility","visible");h.setAttribute("visibility","visible");
  const ph=Hh-T-B,fr=1-(py-T)/ph;
  let ax=fl.yaxis;if(fr<0.42&&fr>=0.24)ax=fl.yaxis2;else if(fr<0.24)ax=fl.yaxis3;
  pb.textContent=fmtNum(ax.p2c(py-T));pb.style.display="block";pb.style.left=(W-R+4)+"px";pb.style.top=(py-10)+"px";
  const labs=getLabels(),xi=Math.max(0,Math.min(labs.length-1,Math.round(fl.xaxis.p2c(px-L))));
  tb.textContent=labs[xi]||"";tb.style.display="block";
  tb.style.left=Math.max(L,Math.min(W-R-95,px-47))+"px";tb.style.top=(Hh-B+4)+"px";});
 gd.addEventListener("mouseleave",hide);return hide;}
const hideMain=attachCross("chart","chV","chH","chPrice","chTime",()=>chartLabels);
const hideHist=attachCross("hchart","hchV","hchH","hchPrice","hchTime",()=>H.labels);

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
 if(t==="history")startHistory();
 if(t==="trades")loadJournal();}
$("tabChart").onclick=()=>switchTab("chart");
$("tabHistory").onclick=()=>switchTab("history");
$("tabTrades").onclick=()=>switchTab("trades");

function setTf(tf){document.querySelectorAll("#tfs button").forEach(x=>x.classList.toggle("on",+x.dataset.tf===tf));}
document.querySelectorAll("#tfs button").forEach(b=>b.onclick=()=>{setTf(+b.dataset.tf);curTf=+b.dataset.tf;loadChart();});
$("typeBar").onclick=()=>setType("ohlc");$("typeCandle").onclick=()=>setType("candlestick");
function setType(t){curType=t;$("typeBar").classList.toggle("on",t==="ohlc");$("typeCandle").classList.toggle("on",t==="candlestick");
 loadChart();if(H.ready)renderHistory();}

function onMainRelayout(){
 if(rangeLock||!chartData.length)return;
 const gd=$("chart"),fl=gd._fullLayout;if(!fl||!fl.xaxis)return;
 const[i0,i1]=idxRange(Array.isArray(fl.xaxis.range)?fl.xaxis.range:null,chartData.length);
 const yr=yRanges(chartData,chartDelta,i0,i1),tk=buildTicks(chartData,curTf,i0,i1,plotW("chart"));
 rangeLock=true;
 Plotly.relayout(gd,{"yaxis.range":yr.price,"yaxis2.range":yr.vol,"yaxis3.range":yr.delta,"xaxis.tickvals":tk.vals,"xaxis.ticktext":tk.texts});
 setTimeout(()=>{rangeLock=false;},60);}
function onHistRelayout(ev){
 if(rangeLock||!H.ready)return;
 if(ev&&ev["xaxis.range[0]"]===undefined&&ev["xaxis.autorange"]===undefined&&ev["xaxis.range"]===undefined)return;
 const gd=$("hchart"),fl=gd._fullLayout;if(!fl||!fl.xaxis)return;
 const[i0,i1]=idxRange(Array.isArray(fl.xaxis.range)?fl.xaxis.range:null,H.data.length);
 const yr=yRanges(H.data,H.delta,i0,i1),tk=buildTicks(H.data,H.tf,i0,i1,plotW("hchart"));
 rangeLock=true;
 Plotly.relayout(gd,{"yaxis.range":yr.price,"yaxis2.range":yr.vol,"yaxis3.range":yr.delta,"xaxis.tickvals":tk.vals,"xaxis.ticktext":tk.texts});
 setTimeout(()=>{rangeLock=false;},60);}

async function loadChart(){
 fetch("/api/focus",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({symbol:curSymbol,tf:curTf})}).catch(()=>{});
 const info=$("info");info.textContent="Загрузка…";
 try{
  const[rc,rd]=await Promise.all([fetch("/api/candles?symbol="+curSymbol+"&tf="+curTf),fetch("/api/delta?symbol="+curSymbol+"&tf="+curTf)]);
  if(!rc.ok){info.textContent="Ошибка "+rc.status;return;}
  const data=await rc.json();let dl=[];if(rd.ok)dl=await rd.json();
  if(!Array.isArray(data)||!data.length){info.textContent="Нет данных";return;}
  chartData=data;chartLabels=data.map(c=>fmtTs(c.time,curTf));
  const dm={};dl.forEach(d=>dm[d.time]=d.delta);
  chartDelta=data.map(c=>dm[c.time]!==undefined?dm[c.time]:null);
  let keep=visRange("chart");
  if(keep){keep=[Math.max(0,Math.min(data.length-1,keep[0])),Math.max(0,Math.min(data.length-1,keep[1]))];if(keep[1]<=keep[0])keep=null;}
  const[i0,i1]=idxRange(keep,data.length),yr=yRanges(chartData,chartDelta,i0,i1),tk=buildTicks(chartData,curTf,i0,i1,plotW("chart"));
  const dec=baseDecor(chartData,chartLabels,chartDelta,curSymbol+" ("+TFN[curTf]+"), "+chartLabels[0]+" - "+chartLabels[chartLabels.length-1]);
  const traces=baseTraces(chartData,chartLabels,chartDelta,curType,curSymbol);
  if(agentMarks.length)marksTraces(agentMarks,chartLabels,chartData,curTf,"Тест1").forEach(t=>traces.push(t));
  if(agentPos){
   dec.shapes.push({type:"line",xref:"paper",x0:0,x1:1,yref:"y",y0:agentPos.stop,y1:agentPos.stop,line:{color:WARN,width:1.5,dash:"dash"}});
   dec.shapes.push({type:"line",xref:"paper",x0:0,x1:1,yref:"y",y0:agentPos.t2,y1:agentPos.t2,line:{color:UP,width:1.5,dash:"dash"}});
   if(!agentPos.t1hit)dec.shapes.push({type:"line",xref:"paper",x0:0,x1:1,yref:"y",y0:agentPos.t1,y1:agentPos.t1,line:{color:ACCENT,width:1.2,dash:"dot"}});
   dec.annotations.push({xref:"paper",x:0.004,yref:"y",y:agentPos.stop,xanchor:"left",text:"STOP "+fmtNum(agentPos.stop),showarrow:false,font:{size:10,color:WARN},bgcolor:"#fff",borderpad:2});
   dec.annotations.push({xref:"paper",x:0.004,yref:"y",y:agentPos.t2,xanchor:"left",text:"T2 "+fmtNum(agentPos.t2),showarrow:false,font:{size:10,color:UP},bgcolor:"#fff",borderpad:2});}
  const gd=$("chart");
  await Plotly.react(gd,traces,baseLayout(yr,tk,dec.shapes,dec.annotations,keep),{responsive:true,displayModeBar:false,scrollZoom:true,doubleClick:"reset"});
  if(!mainAttached){gd.on("plotly_relayout",onMainRelayout);mainAttached=true;}
  const last=chartData[chartData.length-1],prev=chartData[chartData.length-2]||last,ld=chartDelta[chartDelta.length-1];
  info.textContent=curSymbol+": "+fmtNum(last.close)+" ("+((last.close-prev.close)/prev.close*100).toFixed(2)+"%) | "+(ld==null?"Δ: —":"Δ: "+(ld>=0?"+":"")+fmtNum(ld));
 }catch(e){info.textContent="Ошибка: "+e;}}

function agentParams(){return{bar_mult:+$("a_bar").value,close_pct:+$("a_close").value,eng_vol:+$("a_eng").value,
 retest:+$("a_retest").value,r1:+$("a_r1").value,r2:+$("a_r2").value,sess_from:$("a_from").value,
 sess_to:$("a_to").value,reverse:$("a_rev").checked};}
$("agStart").onclick=async()=>{
 beep("open");
 const r=await fetch("/api/agent/start",{method:"POST",headers:{"Content-Type":"application/json"},
  body:JSON.stringify({symbol:curSymbol,params:agentParams()})});
 if(r.ok){$("agPill").className="pill on";$("agPill").textContent="работает";}
 pollStatus();};
$("agStop").onclick=async()=>{await fetch("/api/agent/stop",{method:"POST"});pollStatus();};

async function pollStatus(){
 try{
  const j=await (await fetch("/api/status")).json();
  const ws=$("wsStatus");
  ws.textContent="WS: "+(j.ws?"ok":"off")+" | сделок "+j.trades+" | Тест1: "+(j.agent.running?"вкл":"выкл");
  ws.classList.toggle("bad",!j.ws);
  const a=j.agent;
  $("agPill").className="pill "+(a.running?"on":"off");
  $("agPill").textContent=a.running?"работает":"остановлена";
  $("agSym").textContent=a.symbol+" · 5м · открыто "+a.opened+" / закрыто "+a.closed;
  agentPos=a.pos;
  const pc=$("agPos");
  if(a.pos){
   pc.innerHTML="<div>Направление<b class='"+(a.pos.dir==="long"?"win":"loss")+"'>"+(a.pos.dir==="long"?"ЛОНГ":"ШОРТ")+"</b></div>"+
    "<div>Вход<b>"+fmtNum(a.pos.entry)+"</b></div><div>Стоп<b>"+fmtNum(a.pos.stop)+(a.pos.be?" (б/у)":"")+"</b></div>"+
    "<div>T1 2R<b>"+fmtNum(a.pos.t1)+(a.pos.t1hit?" ✓":"")+"</b></div><div>T2 4R<b>"+fmtNum(a.pos.t2)+"</b></div>"+
    "<div>Накоплено<b class='"+(a.pos.real>=0?"win":"loss")+"'>"+(a.pos.real>=0?"+":"")+a.pos.real+"R</b></div>";
  }else if(a.pending){
   pc.innerHTML="<div>Заявка<b class='"+(a.pending.dir==="long"?"win":"loss")+"'>"+(a.pending.dir==="long"?"ЛОНГ":"ШОРТ")+"</b></div>"+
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

// ---------- history ----------
function buildTfBar(){
 const box=$("h_tfs");box.innerHTML="";
 AGGT.forEach(tf=>{const b=document.createElement("button");
  b.className="ghost mini"+(tf===H.tf?" on":"");b.textContent=AGGN[tf]||tf;
  b.onclick=()=>{H.tf=tf;applyTf(true);};box.appendChild(b);});}

function applyTf(autoZoom){
 if(!H.ready)return;
 H.data=aggregate(H.base,H.tf);
 H.labels=H.data.map(c=>fmtTs(c.time,H.tf));
 H.delta=H.data.map(()=>null);
 buildTfBar();
 $("h_bars").textContent="баров: "+H.data.length.toLocaleString("ru-RU");
 $("h_tag").textContent="RTS · "+(AGGN[H.tf]||H.tf)+" · "+H.from+" — "+H.to;
 renderHistory(autoZoom);}

async function startHistory(force){
 if(H.ready&&!force){renderHistory();if(H.trades.length)renderEquity();return;}
 if(H.poll)return;
 const url="/api/history/data"+(force?"?force=1":"");
 const tick=async()=>{
  try{
   const j=await (await fetch(url)).json();
   if(j.ready){
    clearInterval(H.poll);H.poll=null;
    H.ready=true;H.base=j.candles;H.rolls=j.rolls||[];H.contracts=j.contracts||[];
    H.from=j.from;H.to=j.to;
    $("h_range").textContent=j.from+" — "+j.to;
    $("h_contracts").textContent=H.contracts.join(" → ");
    $("h_rolls").textContent="склеек: "+H.rolls.length;
    $("h_empty").style.display="none";
    $("h_prog").style.width="100%";
    setBox("h_status","✅ История загружена: "+H.base.length.toLocaleString("ru-RU")+" пятиминутных баров, контракты "+H.contracts.join(" → ")+". Данные сохранены локально — следующий раз откроется мгновенно.","ok");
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

$("h_reload").onclick=()=>{H.ready=false;H.trades=[];H.stats=null;H.selected=-1;
 $("h_stats").innerHTML="";Plotly.purge("hEquity");startHistory(true);};
$("h_showRolls").onchange=()=>renderHistory();
$("h_showAll").onchange=()=>renderHistory();
document.querySelectorAll("[data-zoom]").forEach(b=>b.onclick=()=>{
 if(!H.ready)return;
 const v=b.dataset.zoom;
 if(v==="all"){rangeLock=true;Plotly.relayout("hchart",{"xaxis.autorange":true});setTimeout(()=>{rangeLock=false;renderHistory(true);},90);return;}
 const days=+v,per=Math.max(1,Math.round(days*24*3600/H.tf*0.42));
 const hi=H.data.length-1,lo=Math.max(0,hi-per);
 zoomRange(lo,hi);});

function zoomRange(lo,hi){
 const yr=yRanges(H.data,H.delta,lo,hi),tk=buildTicks(H.data,H.tf,lo,hi,plotW("hchart"));
 rangeLock=true;
 Plotly.relayout("hchart",{"xaxis.range":[lo-0.5,hi+0.5],"yaxis.range":yr.price,"yaxis2.range":yr.vol,
  "yaxis3.range":yr.delta,"xaxis.tickvals":tk.vals,"xaxis.ticktext":tk.texts});
 setTimeout(()=>{rangeLock=false;},80);}

function renderHistory(reset){
 if(!H.ready||!H.data.length)return;
 let keep=reset?null:visRange("hchart");
 if(reset&&H.data.length>4000)keep=[H.data.length-4000,H.data.length-1];
 const[i0,i1]=idxRange(keep,H.data.length);
 const yr=yRanges(H.data,H.delta,i0,i1),tk=buildTicks(H.data,H.tf,i0,i1,plotW("hchart"));
 const dec=baseDecor(H.data,H.labels,H.delta,"RTS ("+(AGGN[H.tf]||H.tf)+"), "+H.labels[0]+" - "+H.labels[H.labels.length-1]+(H.trades.length?"  |  сделок: "+H.trades.length:""));
 const traces=baseTraces(H.data,H.labels,H.delta,curType,"RTS");
 const idx={};H.data.forEach((c,i)=>{idx[c.time]=i;});
 if($("h_showRolls").checked)H.rolls.forEach(rl=>{
  const ri=idx[bucket(rl.time,H.tf)];if(ri===undefined)return;
  dec.shapes.push({type:"line",xref:"x",x0:H.labels[ri],x1:H.labels[ri],yref:"paper",y0:0,y1:1,line:{color:WARN,width:1.4,dash:"dash"}});
  dec.annotations.push({xref:"x",x:H.labels[ri],yref:"paper",y:0.985,xanchor:"left",yanchor:"top",
   text:"⟂ "+rl.from+"→"+rl.to,showarrow:false,font:{size:10,color:WARN},bgcolor:"#fff",borderpad:2});});
 if($("h_showAll").checked&&H.trades.length)marksTraces(H.trades,H.labels,H.data,H.tf,"Тест1").forEach(t=>traces.push(t));
 if(H.selected>=0&&H.trades[H.selected]){
  const t=H.trades[H.selected],ei=idx[bucket(t.entry_time,H.tf)],xi=idx[bucket(t.exit_time,H.tf)];
  if(ei!==undefined){
   const x0=H.labels[ei],x1=(xi!==undefined?H.labels[xi]:H.labels[Math.min(H.data.length-1,ei+1)]);
   dec.shapes.push({type:"rect",xref:"x",x0,x1,yref:"y",y0:Math.min(t.stop,t.target),y1:Math.max(t.stop,t.target),fillcolor:"rgba(31,119,180,0.07)",line:{width:0},layer:"below"});
   dec.shapes.push({type:"line",xref:"x",x0,x1,yref:"y",y0:t.stop,y1:t.stop,line:{color:WARN,width:1.6,dash:"dash"}});
   dec.shapes.push({type:"line",xref:"x",x0,x1,yref:"y",y0:t.target,y1:t.target,line:{color:UP,width:1.6,dash:"dash"}});
   dec.shapes.push({type:"line",xref:"x",x0,x1,yref:"y",y0:t.target1,y1:t.target1,line:{color:ACCENT,width:1.2,dash:"dot"}});
   dec.annotations.push({xref:"x",x:x0,yref:"y",y:t.stop,xanchor:"left",text:"STOP "+fmtNum(t.stop),showarrow:false,font:{size:10,color:WARN},bgcolor:"#fff",borderpad:2});
   dec.annotations.push({xref:"x",x:x0,yref:"y",y:t.target1,xanchor:"left",text:"T1 50% "+fmtNum(t.target1),showarrow:false,font:{size:10,color:ACCENT},bgcolor:"#fff",borderpad:2});
   dec.annotations.push({xref:"x",x:x0,yref:"y",y:t.target,xanchor:"left",text:"T2 "+fmtNum(t.target),showarrow:false,font:{size:10,color:UP},bgcolor:"#fff",borderpad:2});
   traces.push({type:"scatter",mode:"markers",x:[x0],y:[t.entry],marker:{symbol:t.direction==="long"?"triangle-up":"triangle-down",size:17,color:INFO,line:{color:INK,width:1.5}},name:"Вход",hoverinfo:"text",text:["#"+(H.selected+1)+" "+(t.direction==="long"?"ЛОНГ":"ШОРТ")+" "+fmtNum(t.entry)+"<br>"+(t.note||"")]});
   if(xi!==undefined)traces.push({type:"scatter",mode:"markers",x:[H.labels[xi]],y:[t.exit_price],marker:{symbol:"x",size:15,color:t.result_r>0?UP:DN,line:{color:INFO,width:2}},name:"Выход",hoverinfo:"text",text:["Выход "+fmtNum(t.exit_price)+" ("+(t.result_r>0?"+":"")+t.result_r+"R)"]});}}
 const gd=$("hchart");
 Plotly.react(gd,traces,baseLayout(yr,tk,dec.shapes,dec.annotations,keep),{responsive:true,displayModeBar:false,scrollZoom:true,doubleClick:"reset"});
 if(!histAttached){gd.on("plotly_relayout",onHistRelayout);histAttached=true;}}

function histParams(){return{sess_from:$("p_from").value,sess_to:$("p_to").value,sess_mult:+$("p_sess").value,
 bar_mult:+$("p_bar").value,range_mult:+$("p_range").value,close_pct:+$("p_close").value,
 eng_min:+$("p_emin").value,eng_max:+$("p_emax").value,eng_vol:+$("p_evol").value,
 narrow_r:+$("p_nr").value,narrow_m:+$("p_nm").value,retest:+$("p_retest").value,buf:+$("p_buf").value,
 r1:+$("p_r1").value,r2:+$("p_r2").value,hold:+$("p_hold").value,reverse:$("p_rev").checked};}

async function runHistory(){
 if(!H.ready){setBox("h_runStatus","История ещё загружается.","warn");return;}
 const btn=$("h_run");btn.disabled=true;
 setBox("h_runStatus","⏳ Тест1 проходит по "+H.base.length.toLocaleString("ru-RU")+" барам…");
 try{
  const r=await fetch("/api/history/run",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({params:histParams()})});
  const j=await r.json();btn.disabled=false;
  if(!r.ok){setBox("h_runStatus","❌ "+(j.error||r.status),"err");return;}
  H.trades=j.trades;H.stats=j.stats;H.selected=-1;
  $("h_runTag").textContent="Тест1 · "+j.stats.total+" сделок";
  renderHistStats(j);renderHistory();renderEquity();
  setBox("h_runStatus","✅ Готово: "+j.stats.total+" сделок на всём 2026 году. Клик по строке таблицы — подсветка входа, стопа, T1 и T2 на графике.","ok");
 }catch(e){btn.disabled=false;setBox("h_runStatus","❌ "+e,"err");}}
$("h_run").onclick=runHistory;
$("h_clear").onclick=()=>{H.trades=[];H.stats=null;H.selected=-1;
 $("h_runTag").textContent="не запущена";$("h_stats").innerHTML="";
 document.querySelector("#h_trades tbody").innerHTML='<tr><td colspan="10" style="text-align:center;color:var(--muted)">Сделки убраны. Нажми «Запуск».</td></tr>';
 Plotly.purge("hEquity");renderHistory();setBox("h_runStatus","Сделки убраны с графика.");};

function renderHistStats(j){
 const s=j.stats,rs=j.trades.map(t=>t.result_r);
 const exp=rs.length?rs.reduce((a,b)=>a+b,0)/rs.length:0;
 let st=0,mx=0;rs.forEach(r=>{if(r<=0){st++;mx=Math.max(mx,st);}else st=0;});
 const held=j.trades.length?Math.round(j.trades.reduce((a,t)=>a+(t.bars_held||0),0)/j.trades.length):0;
 $("h_stats").innerHTML="<span>Сделок: <b>"+s.total+"</b></span><span>Winrate: <b>"+s.winrate+"%</b></span>"+
  "<span>PF: <b>"+(s.pf!==null?s.pf:"—")+"</b></span><span>ΣR: <b class='"+(s.total_r>=0?"win":"loss")+"'>"+(s.total_r>=0?"+":"")+s.total_r+"</b></span>"+
  "<span>Ожидание: <b class='"+(exp>=0?"win":"loss")+"'>"+(exp>=0?"+":"")+exp.toFixed(2)+"R</b></span>"+
  "<span>Серия убытков: <b>"+mx+"</b></span><span>Удержание: <b>"+held+" бар.</b></span>";
 const tb=document.querySelector("#h_trades tbody");tb.innerHTML="";
 if(!j.trades.length){tb.innerHTML='<tr><td colspan="10" style="text-align:center;color:var(--muted)">Сделок нет — ослабь параметры.</td></tr>';return;}
 j.trades.forEach((t,i)=>{const tr=document.createElement("tr");
  tr.innerHTML="<td>"+(i+1)+"</td><td>"+fmtTs(t.entry_time,300)+"</td><td>"+(t.direction==="long"?"🟢":"🔴")+"</td>"+
   "<td>"+fmtNum(t.entry)+"</td><td>"+fmtNum(t.stop)+"</td><td>"+fmtNum(t.target1)+"</td><td>"+fmtNum(t.target)+"</td>"+
   "<td>"+fmtTs(t.exit_time,300)+"</td><td>"+(t.bars_held||"—")+"</td>"+
   "<td class='"+(t.result_r>0?"win":"loss")+"'>"+(t.result_r>0?"+":"")+t.result_r+"R</td>";
  tr.title=t.note||"";tr.onclick=()=>selectTrade(i);tb.appendChild(tr);});}

function selectTrade(i){
 H.selected=(H.selected===i?-1:i);
 document.querySelectorAll("#h_trades tbody tr").forEach((tr,k)=>tr.classList.toggle("sel",k===H.selected));
 renderHistory();
 if(H.selected>=0&&$("h_zoomSel").checked){
  const t=H.trades[H.selected],idx={};H.data.forEach((c,i)=>{idx[c.time]=i;});
  const a=idx[bucket(t.entry_time,H.tf)]??0,b=idx[bucket(t.exit_time,H.tf)]??a+1;
  const pad=Math.max(14,Math.round((b-a)*0.9));
  zoomRange(Math.max(0,a-pad),Math.min(H.data.length-1,b+pad));}}

function renderEquity(){
 if(!H.trades.length){Plotly.purge("hEquity");return;}
 let c=0;const x=[],y=[],col=[];
 H.trades.forEach((t,i)=>{c+=t.result_r;x.push(i+1);y.push(+c.toFixed(2));col.push(t.result_r>0?UP:DN);});
 Plotly.react("hEquity",[{x,y,type:"scatter",mode:"lines+markers",line:{color:ACCENT,width:2},
  marker:{size:5,color:col,line:{color:INK,width:.4}},hovertemplate:"сделка %{x}<br>ΣR: %{y}<extra></extra>"}],
  {paper_bgcolor:"#fff",plot_bgcolor:"#fff",font:{color:INK,size:11},margin:{l:44,r:14,t:22,b:28},showlegend:false,
   title:{text:"Кривая результата Тест1 (ΣR)",font:{size:12},x:0.01},
   xaxis:{title:{text:"№ сделки",font:{size:10}},gridcolor:"#ececec",linecolor:INK,zeroline:false},
   yaxis:{title:{text:"ΣR",font:{size:10}},gridcolor:"#ececec",linecolor:INK,zeroline:true,zerolinecolor:DN}},
  {responsive:true,displayModeBar:false});}

$("h_csv").onclick=()=>{
 if(!H.trades.length){setBox("h_runStatus","Нет сделок для экспорта.","warn");return;}
 const head="n,direction,entry_time,entry,stop,target1,target2,exit_time,exit_price,result_r,bars_held,note";
 const rows=H.trades.map((t,i)=>[i+1,t.direction,new Date(t.entry_time*1000).toISOString(),t.entry,t.stop,
  t.target1,t.target,new Date(t.exit_time*1000).toISOString(),t.exit_price,t.result_r,t.bars_held||"",
  '"'+String(t.note||"").replace(/"/g,"'")+'"'].join(","));
 const blob=new Blob(["\ufeff"+head+"\n"+rows.join("\n")],{type:"text/csv;charset=utf-8"});
 const a=document.createElement("a");a.href=URL.createObjectURL(blob);a.download="test1_rts_2026.csv";
 document.body.appendChild(a);a.click();document.body.removeChild(a);
 setTimeout(()=>URL.revokeObjectURL(a.href),2000);};

// ---------- journal ----------
let JROWS=[];
async function loadJournal(){
 JROWS=await (await fetch("/api/trades")).json();
 renderJournal();}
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
 if(!rows.length){tb.innerHTML='<tr><td colspan="11" style="text-align:center;color:var(--muted)">Сделок нет. Запусти стратегию Тест1 на вкладке «График» — сделки появятся здесь автоматически.</td></tr>';}
 rows.forEach(t=>{
  const tr=document.createElement("tr");
  const r=t.result_r;
  tr.innerHTML="<td>"+t.ts+"</td><td>"+t.symbol+"</td><td>"+(t.direction==="long"?"🟢 лонг":"🔴 шорт")+"</td>"+
   "<td>"+fmtNum(t.entry)+"</td><td>"+fmtNum(t.stop)+"</td><td>"+fmtNum(t.target)+"</td>"+
   "<td>"+(t.exit_price!=null?fmtNum(t.exit_price):"—")+"</td>"+
   "<td class='"+(r>0?"win":r<0?"loss":"")+"'>"+(r!=null?((r>0?"+":"")+r+"R"):"—")+"</td>"+
   "<td>"+(t.status==="open"?'<span class="pill on">открыта</span>':'<span class="pill info">закрыта</span>')+"</td>"+
   "<td style='text-align:left;max-width:280px;overflow:hidden;text-overflow:ellipsis'>"+(t.note||"")+"</td>"+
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
 const gw=w.reduce((a,t)=>a+t.result_r,0),gl=Math.abs(cl.filter(t=>t.result_r<=0).reduce((a,t)=>a+t.result_r,0));
 $("j_stats").innerHTML="<span>Всего: <b>"+JROWS.length+"</b></span><span>Открытых: <b>"+JROWS.filter(t=>t.status==="open").length+"</b></span>"+
  "<span>Закрытых: <b>"+cl.length+"</b></span><span>Winrate: <b>"+(cl.length?(w.length/cl.length*100).toFixed(0)+"%":"—")+"</b></span>"+
  "<span>PF: <b>"+(gl>0?(gw/gl).toFixed(2):"—")+"</b></span><span>ΣR: <b class='"+(sum>=0?"win":"loss")+"'>"+(sum>=0?"+":"")+sum.toFixed(2)+"</b></span>";}
$("j_search").oninput=renderJournal;
$("j_filter").onchange=renderJournal;
$("j_sort").onchange=renderJournal;
$("j_clear").onclick=async()=>{
 if(!confirm("Удалить все сделки из журнала?"))return;
 await fetch("/api/trades/clear",{method:"POST"});loadJournal();};

window.addEventListener("resize",()=>{
 if(curTab==="chart"&&chartData.length)Plotly.Plots.resize("chart");
 if(curTab==="history"&&H.ready){Plotly.Plots.resize("hchart");if(H.trades.length)Plotly.Plots.resize("hEquity");}});

async function init(){
 try{const m=await (await fetch("/api/meta")).json();
  SYMBOLS=m.symbols||["RIH7"];AGGT=m.agg_tfs||AGGT;AGGN=m.agg_names||AGGN;}
 catch(e){SYMBOLS=["RIH7"];}
 SYMBOLS.forEach(s=>$("symbol").appendChild(new Option(s,s)));
 curSymbol=SYMBOLS[0];$("symbol").value=curSymbol;
 $("symbol").onchange=()=>{curSymbol=$("symbol").value;loadChart();};
 buildTfBar();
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
