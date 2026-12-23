import os, time, json, uuid, sqlite3, threading, statistics, atexit
import requests, websocket
from datetime import datetime, timezone, timedelta
from flask import Flask, request, jsonify, Response

app = Flask(__name__)
VERSION = "terminal-v54"

def _clean_tok(s):
    s = s.replace("\ufeff", "").replace("\u200b", "").replace("\u00a0", " ")
    return "".join(s.strip().strip('"').strip("'").split())

TOKEN_META = {"bom": False, "raw_len": 0, "clean_len": 0, "src": "none"}

def _load_token():
    t = _clean_tok(os.getenv("TOKEN_ALOR", ""))
    if t:
        TOKEN_META.update(bom=False, raw_len=len(t), clean_len=len(t), src="env"); return t
    try:
        p = os.path.join(os.path.dirname(os.path.abspath(__file__)), "alor_token.txt")
        raw = open(p, "rb").read(); bom = raw[:3] == b"\xef\xbb\xbf"
        t = _clean_tok(raw.decode("utf-8-sig", "ignore"))
        TOKEN_META.update(bom=bom, raw_len=len(raw), clean_len=len(t), src="file")
        if t: return t
    except Exception: pass
    TOKEN_META["src"] = "missing"; return ""

TOKEN_ALOR = _load_token()
BASE_URL = "https://api.alor.ru/md/history"
WS_URL = "wss://api.alor.ru/ws"
HEADERS = {"Authorization": "Bearer " + TOKEN_ALOR}
BASE_TF = 300
TFS = [60, 300, 600, 1800, 3600, 14400, 86400]
TF_NAMES = {60: "1м", 300: "5м", 600: "10м", 900: "15м", 1800: "30м", 3600: "1ч", 14400: "4ч", 86400: "1д"}
AGG_TFS = [300, 900, 1800, 3600, 14400, 86400]
SYMBOLS = ["RIH7", "MXH7", "BRF7", "NGZ6", "GDH7", "SVH7", "SRH7"]
CONT_NAMES = {"RI": "RTS", "MX": "MOEX", "BR": "Brent", "NG": "Gas", "GD": "Gold", "SV": "Silver", "SR": "SR"}
QUARTERS = [("H", 3), ("M", 6), ("U", 9), ("Z", 12)]
MSK = timezone(timedelta(hours=3))
CHART_DAYS = {60: 2, 300: 14, 600: 8, 1800: 24, 3600: 60, 14400: 240, 86400: 500}
EMA_PERIOD = 20
SAFE_HOLD = 5760
SESS_OPEN_M = 540
SESS_CLOSE_M = 105
DB_DIR = "/data" if os.path.isdir("/data") else "."
DB_PATH = os.path.join(DB_DIR, "trades.db")

def sess_key(ts):
    d = datetime.fromtimestamp(ts, MSK)
    if d.hour * 60 + d.minute < SESS_CLOSE_M: return (d - timedelta(days=1)).date()
    return d.date()

def sess_start(key):
    return int(datetime(key.year, key.month, key.day, 9, 0, tzinfo=MSK).timestamp())

def sess_stamp(ts):
    return sess_start(sess_key(ts))

SPEC_SEED = [
    {"fam": "RI", "name": "RTS · индекс РТС", "tick": 10, "tick_value": 17, "margin": 27200, "verified": 1},
    {"fam": "MX", "name": "MIX · индекс МосБиржи", "tick": 25, "tick_value": 25, "margin": 0, "verified": 0},
    {"fam": "BR", "name": "Brent", "tick": 0, "tick_value": 0, "margin": 0, "verified": 0},
    {"fam": "NG", "name": "Natural Gas", "tick": 0, "tick_value": 0, "margin": 0, "verified": 0},
    {"fam": "GD", "name": "Gold", "tick": 0, "tick_value": 0, "margin": 0, "verified": 0},
    {"fam": "SV", "name": "Silver", "tick": 0, "tick_value": 0, "margin": 0, "verified": 0},
    {"fam": "SR", "name": "SR", "tick": 0, "tick_value": 0, "margin": 0, "verified": 0},
]

def get_db():
    c = sqlite3.connect(DB_PATH, timeout=30); c.row_factory = sqlite3.Row
    c.execute("CREATE TABLE IF NOT EXISTS trades (id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT, symbol TEXT, direction TEXT, entry REAL, stop REAL, target REAL, lots REAL, point_value REAL, note TEXT, status TEXT DEFAULT 'open', exit_price REAL, result_r REAL, qty INTEGER, pnl_rub REAL)")
    c.execute("CREATE TABLE IF NOT EXISTS hist_bars (symbol TEXT, time INTEGER, o REAL, h REAL, l REAL, c REAL, v REAL, PRIMARY KEY (symbol,time))")
    c.execute("CREATE TABLE IF NOT EXISTS delta_bars (symbol TEXT, tf INTEGER, time INTEGER, delta REAL, PRIMARY KEY (symbol,tf,time))")
    c.execute("CREATE TABLE IF NOT EXISTS settings (k TEXT PRIMARY KEY, v TEXT)")
    c.execute("CREATE TABLE IF NOT EXISTS specs (fam TEXT PRIMARY KEY, name TEXT, tick REAL, tick_value REAL, margin REAL, verified INTEGER DEFAULT 0)")
    for col, typ in (("result_r", "REAL"), ("qty", "INTEGER"), ("pnl_rub", "REAL")):
        try: c.execute("ALTER TABLE trades ADD COLUMN %s %s" % (col, typ))
        except Exception: pass
    for col, typ in (("symbol", "TEXT"), ("source", "TEXT"), ("updated", "INTEGER")):
        try: c.execute("ALTER TABLE specs ADD COLUMN %s %s" % (col, typ))
        except Exception: pass
    c.commit(); return c

def specs_seed():
    c = get_db()
    for s in SPEC_SEED:
        c.execute("INSERT OR IGNORE INTO specs (fam,name,tick,tick_value,margin,verified) VALUES (?,?,?,?,?,?)",
                  (s["fam"], s["name"], s["tick"], s["tick_value"], s["margin"], s["verified"]))
    c.commit(); c.close()

def spec_get(fam):
    c = get_db(); r = c.execute("SELECT * FROM specs WHERE fam=?", (fam,)).fetchone(); c.close()
    return dict(r) if r else None

def spec_ok(s):
    return bool(s) and float(s["tick"]) > 0 and float(s["tick_value"]) > 0 and float(s["margin"]) > 0

def store_put(symbol, bars):
    if not bars: return 0
    rows = [(symbol, int(b["time"]), float(b["open"]), float(b["high"]), float(b["low"]), float(b["close"]), float(b.get("volume", 0))) for b in bars]
    c = get_db(); c.executemany("INSERT OR REPLACE INTO hist_bars (symbol,time,o,h,l,c,v) VALUES (?,?,?,?,?,?,?)", rows); c.commit(); c.close(); return len(rows)

def store_get(symbol, a, b):
    c = get_db()
    rows = c.execute("SELECT time,o,h,l,c,v FROM hist_bars WHERE symbol=? AND time BETWEEN ? AND ? ORDER BY time", (symbol, a, b)).fetchall(); c.close()
    return [{"time": r["time"], "open": r["o"], "high": r["h"], "low": r["l"], "close": r["c"], "volume": r["v"]} for r in rows]

def agg(bars, tf):
    if tf == BASE_TF: return bars
    out = {}
    for b in bars:
        t = b["time"]
        k = sess_stamp(t) if tf >= 86400 else (t // tf) * tf
        c = out.get(k)
        if c is None:
            out[k] = {"time": k, "open": b["open"], "high": b["high"], "low": b["low"], "close": b["close"], "volume": b["volume"]}
        else:
            c["high"] = max(c["high"], b["high"]); c["low"] = min(c["low"], b["low"])
            c["close"] = b["close"]; c["volume"] += b["volume"]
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
    s = datetime.fromtimestamp(a, MSK); e = datetime.fromtimestamp(b, MSK); out = []
    for y in range(s.year - 1, e.year + 2):
        for letter, m in QUARTERS:
            exp = third_thursday(y, m); life = exp - timedelta(days=110)
            if exp.timestamp() >= a - 86400 and life.timestamp() <= b + 86400:
                out.append((exp.timestamp(), fam + letter + str(y % 10), int(life.timestamp())))
    out.sort(key=lambda x: x[0]); seen = set(); res = []
    for exp, code, life in out:
        if code not in seen: seen.add(code); res.append({"code": code, "life": life, "exp": int(exp)})
    return res

def build_series(fam, a, b, adjust=True):
    parts = contracts_for(fam, a, b); codes = [p["code"] for p in parts]; data = {}
    for code in codes:
        bars = store_get(code, a, b)
        if bars: data[code] = bars
    label = CONT_NAMES.get(fam, fam)
    if not data: return {"candles": [], "rolls": [], "contracts": [], "symbol": label}
    order = [c for c in codes if c in data]
    if len(order) == 1: return {"candles": data[order[0]], "rolls": [], "contracts": [order[0]], "symbol": label}
    dv = {}; db_ = {}
    for code in order:
        for bar in data[code]:
            d = sess_key(bar["time"])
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
        code = active[d]; bars = sorted(db_[d].get(code, []), key=lambda x: x["time"])
        if not bars: continue
        if segs and segs[-1][0] == code: segs[-1][1].extend(bars)
        else: segs.append([code, list(bars)])
    gaps = [segs[k + 1][1][0]["open"] - segs[k][1][-1]["close"] for k in range(len(segs) - 1)]
    offs = [0.0] * len(segs)
    if adjust:
        acc = 0.0
        for k in range(len(segs) - 2, -1, -1): acc += gaps[k]; offs[k] = acc
    candles = []; rolls = []
    for k, (code, bars) in enumerate(segs):
        off = offs[k]
        if k > 0: rolls.append({"time": bars[0]["time"], "from": segs[k - 1][0], "to": code, "gap": round(gaps[k - 1], 2)})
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
            r = requests.get(BASE_URL, headers=HEADERS, params={"symbol": symbol, "exchange": "MOEX", "from": cur, "to": to, "tf": tf}, timeout=20)
            if r.status_code == 200:
                h = r.json().get("history", [])
                if h: got.extend(h)
        except Exception as e:
            print("fetch:", e, flush=True)
        cur = to; time.sleep(0.02)
    return dedupe_sort(got)

def validate():
    act = []; now = int(time.time())
    for s in SYMBOLS:
        try:
            if fetch_range(s, 300, now - 3 * 86400, now): act.append(s)
        except Exception: pass
    return act or ["RIH7"]

ACTIVE = validate()
specs_seed()
print("=== TERMINAL", VERSION, "| ACTIVE:", ACTIVE, "===", flush=True)

LOCK = threading.Lock()
DELTA = {}; GUID = {}
WSOK = {"connected": False, "trades": 0, "jwt": None, "errors": [], "last_trade": 0, "last_msg": 0, "rejected": 0, "http": {}, "app": None}
LIVE = {s: {tf: {} for tf in TFS} for s in SYMBOLS}
FOCUS = {"symbol": ACTIVE[0], "tf": 300}
BARS = {"app": None, "guid": None, "sym": None, "tf": None, "ok": False, "n": 0, "err": None}
HISTC = {}; DELTA_DIRTY = {}
DELTA_CTL = {"paused": False, "interval": 20, "mem": 8000, "keep": 12000}
DSTAT = {"restored": 0, "flushed": 0, "last": 0, "writes": 0, "errors": []}
OAUTH_HOSTS = ["https://oauth.alor.ru", "https://oauthdev.alor.ru"]
TOKDIAG = []

def jwt():
    global TOKDIAG
    res = []
    if not TOKEN_ALOR:
        TOKDIAG = [{"url": "-", "mode": "-", "status": None, "body": "alor_token.txt пуст или не найден"}]; return None
    for host in OAUTH_HOSTS:
        for mode in ("param", "json"):
            url = host + "/refresh"
            try:
                r = (requests.post(url, params={"token": TOKEN_ALOR}, timeout=12) if mode == "param"
                     else requests.post(url, json={"token": TOKEN_ALOR}, timeout=12))
                res.append({"url": url, "mode": mode, "status": r.status_code, "body": (r.text or "")[:220].replace("\n", " ")})
                if r.status_code == 200:
                    try: d = r.json()
                    except Exception: d = {}
                    t = d.get("AccessToken") or d.get("accessToken") or d.get("token")
                    if t:
                        TOKDIAG = res; return t
            except Exception as e:
                res.append({"url": url, "mode": mode, "status": None, "body": str(e)[:180]})
    TOKDIAG = res; return None

TOK = {"jwt": None, "ts": 0, "ok": False, "err": None, "fails": 0}

def get_jwt(force=False):
    now = int(time.time())
    if not force and TOK["jwt"] and now - TOK["ts"] < 600: return TOK["jwt"]
    if not force and not TOK["jwt"] and TOK["ts"] and now - TOK["ts"] < 180: return None
    t = jwt()
    if t: TOK.update(jwt=t, ts=now, ok=True, err=None, fails=0); WSOK["jwt"] = t
    else:
        TOK["fails"] += 1
        TOK.update(jwt=None, ts=now, ok=False, err="Обмен refresh-токена не удался. Выпиши новый токен и вставь его в поле ниже.")
    return TOK["jwt"]

def _tok(): return get_jwt()

def new_state(): return {"seen": set(), "n": 0, "buckets": {tf: {} for tf in TFS}}

def delta_seed(sym, tf, b):
    try:
        c = get_db(); r = c.execute("SELECT delta FROM delta_bars WHERE symbol=? AND tf=? AND time=?", (sym, tf, b)).fetchone(); c.close()
        return float(r["delta"]) if r else 0.0
    except Exception: return 0.0

def ingest_trade(sym, tr):
    if DELTA_CTL["paused"]: return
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
        st["seen"].add(key); st["n"] += 1; WSOK["trades"] += 1; WSOK["last_trade"] = ts
        for tf in TFS:
            b = sess_stamp(ts) if tf >= 86400 else (ts // tf) * tf
            bk = st["buckets"][tf]
            if b not in bk: bk[b] = delta_seed(sym, tf, b)
            bk[b] += sign * qty
            DELTA_DIRTY.setdefault((sym, tf), set()).add(b)
        if len(st["seen"]) > 300000: st["seen"].clear()

def ingest_candle(sym, tf, bar):
    try:
        rec = {"time": int(bar["time"]), "open": float(bar["open"]), "high": float(bar["high"]),
               "low": float(bar["low"]), "close": float(bar["close"]), "volume": float(bar.get("volume", 0))}
    except (KeyError, ValueError, TypeError): return
    with LOCK:
        if sym in LIVE:
            if tf >= 86400:
                k = sess_stamp(rec["time"]); m = LIVE[sym][tf]
                cur = m.get(k)
                if cur is None: m[k] = dict(rec, time=k)
                else:
                    cur["high"] = max(cur["high"], rec["high"]); cur["low"] = min(cur["low"], rec["low"])
                    cur["close"] = rec["close"]; cur["volume"] += rec["volume"]
            else:
                LIVE[sym][tf][rec["time"]] = rec

def ws_on_open(ws):
    WSOK["connected"] = True; GUID.clear()
    tok = get_jwt()
    if not tok:
        WSOK["connected"] = False; return
    for s in ACTIVE:
        g = str(uuid.uuid4()); GUID[g] = s
        ws.send(json.dumps({"opcode": "AllTradesGetAndSubscribe", "guid": g, "token": tok, "code": s,
                            "exchange": "MOEX", "instrumentGroup": "RFUD", "format": "Simple"}))

def ws_on_message(ws, m):
    try: msg = json.loads(m)
    except Exception: return
    code = msg.get("httpCode")
    WSOK["last_msg"] = int(time.time())
    if code is not None:
        k = str(code); WSOK["http"][k] = WSOK["http"].get(k, 0) + 1
    if code is not None and code >= 400:
        WSOK["rejected"] += 1
        WSOK["errors"] = (WSOK["errors"] + [str(code) + " " + str(msg.get("message"))[:70]])[-5:]
        if code == 401:
            TOK["jwt"] = None; TOK["ok"] = False
            TOK["err"] = "Токен отвергнут (401). Выпиши новый и вставь в поле ниже."
            try: ws.close()
            except Exception: pass
        return
    s = GUID.get(msg.get("guid")); d = msg.get("data")
    if not s or d is None: return
    for it in (d if isinstance(d, list) else [d]):
        if isinstance(it, dict): ingest_trade(s, it)

def ws_on_error(ws, e):
    WSOK["connected"] = False; WSOK["errors"] = (WSOK["errors"] + [str(e)[:80]])[-5:]

def ws_on_close(ws, a, b): WSOK["connected"] = False

def ws_run():
    while True:
        if not get_jwt(force=True):
            time.sleep(60); continue
        try:
            w = websocket.WebSocketApp(WS_URL, on_open=ws_on_open, on_message=ws_on_message, on_error=ws_on_error, on_close=ws_on_close)
            WSOK["app"] = w
            w.run_forever(ping_interval=30, ping_timeout=15)
        except Exception as e:
            WSOK["errors"] = (WSOK["errors"] + [str(e)[:80]])[-5:]
        time.sleep(5 if TOK["ok"] else 60)

def bars_sub(ws, sym, tf):
    old = BARS.get("guid")
    if old:
        try: ws.send(json.dumps({"opcode": "unsubscribe", "guid": old, "token": _tok()}))
        except Exception: pass
    g = str(uuid.uuid4()); BARS.update(guid=g, sym=sym, tf=tf, ok=False)
    frm = int(time.time()) - min(3 * 86400, 700 * tf)
    ws.send(json.dumps({"opcode": "BarsGetAndSubscribe", "guid": g, "token": _tok(), "code": sym,
                        "exchange": "MOEX", "instrumentGroup": "RFUD", "tf": str(tf), "from": frm,
                        "skipHistory": False, "splitAdjust": False, "format": "Simple", "frequency": 250}))

def bars_on_open(ws):
    BARS["app"] = ws; BARS["err"] = None; bars_sub(ws, FOCUS["symbol"], FOCUS["tf"])

def bars_on_message(ws, m):
    try: msg = json.loads(m)
    except Exception: return
    code = msg.get("httpCode")
    if code == 200: BARS["ok"] = True; return
    if code not in (None, 100):
        BARS["ok"] = False; BARS["err"] = str(msg.get("message"))[:120]
        if code == 401:
            TOK["jwt"] = None
            try: ws.close()
            except Exception: pass
        return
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
        if not get_jwt():
            BARS["err"] = "нет access-токена"; time.sleep(60); continue
        try:
            w = websocket.WebSocketApp(WS_URL, on_open=bars_on_open, on_message=bars_on_message, on_error=bars_on_error, on_close=bars_on_close)
            w.run_forever(ping_interval=30, ping_timeout=15)
        except Exception as e:
            BARS["err"] = str(e)[:120]
        time.sleep(back); back = 2 if BARS.get("ok") else min(30, back * 2)

def http_bars(sym, tf):
    key = (sym, tf); now = int(time.time())
    with LOCK:
        c = HISTC.get(key)
        if c and now - c["ts"] < 90: return c["bars"]
    src = 300 if tf >= 86400 else tf
    bars = fetch_range(sym, src, now - CHART_DAYS.get(tf, 14) * 86400, now)
    if tf >= 86400: bars = agg(bars, 86400)
    with LOCK: HISTC[key] = {"ts": now, "bars": bars}
    return bars

def live_candles(sym, tf):
    base = http_bars(sym, tf)
    with LOCK:
        m = LIVE.get(sym, {}).get(tf, {})
        tail = sorted(m.values(), key=lambda c: c["time"]) if m else []
    if not tail: return base
    cut = tail[0]["time"]
    return dedupe_sort([c for c in base if c["time"] < cut] + tail)

def delta_flush():
    with LOCK:
        if not DELTA_DIRTY: return 0
        jobs = []
        for (s, tf), times in list(DELTA_DIRTY.items()):
            bk = DELTA.get(s, {}).get("buckets", {}).get(tf, {})
            for t in list(times):
                if t in bk: jobs.append((s, tf, t, bk[t]))
            DELTA_DIRTY[(s, tf)] = set()
    if not jobs: return 0
    try:
        c = get_db()
        c.executemany("INSERT INTO delta_bars (symbol,tf,time,delta) VALUES (?,?,?,?) ON CONFLICT(symbol,tf,time) DO UPDATE SET delta=excluded.delta", jobs)
        c.commit(); c.close()
        DSTAT["flushed"] += len(jobs); DSTAT["writes"] += 1; DSTAT["last"] = int(time.time())
        return len(jobs)
    except Exception as e:
        DSTAT["errors"] = (DSTAT["errors"] + ["flush: " + str(e)[:80]])[-5:]; return 0

def delta_restore():
    n = 0
    try:
        c = get_db()
        for s in ACTIVE:
            for tf in TFS:
                rows = c.execute("SELECT time,delta FROM delta_bars WHERE symbol=? AND tf=? ORDER BY time DESC LIMIT ?", (s, tf, DELTA_CTL["mem"])).fetchall()
                if not rows: continue
                with LOCK:
                    bk = DELTA.setdefault(s, new_state())["buckets"][tf]
                    for r in rows: bk[int(r["time"])] = float(r["delta"]); n += 1
        c.close()
    except Exception as e:
        DSTAT["errors"] = (DSTAT["errors"] + ["restore: " + str(e)[:80]])[-5:]
    DSTAT["restored"] = n
    print("delta restored buckets:", n, flush=True)

def flush_loop():
    last = time.time()
    while True:
        time.sleep(max(3, DELTA_CTL["interval"]))
        delta_flush()
        if time.time() - last > 600:
            with LOCK:
                for s, st in DELTA.items():
                    for tf, bk in st["buckets"].items():
                        if len(bk) > DELTA_CTL["keep"]:
                            for t in sorted(bk)[:len(bk) - DELTA_CTL["mem"]]: bk.pop(t, None)
            last = time.time()

try:
    _c = get_db(); _c.execute("PRAGMA journal_mode=WAL"); _c.close()
except Exception: pass
with LOCK:
    for s in ACTIVE: DELTA.setdefault(s, new_state())
delta_restore()
atexit.register(delta_flush)
threading.Thread(target=ws_run, daemon=True).start()
threading.Thread(target=bars_run, daemon=True).start()
threading.Thread(target=flush_loop, daemon=True).start()

P0 = {"sess_from": "09:00", "sess_to": "23:50", "sess_mult": 1.0, "bar_mult": 2.0, "range_mult": 1.0,
      "close_pct": 15.0, "eng_min": 1, "eng_max": 4, "eng_vol": 0.30, "narrow_r": 0.5, "narrow_m": 3.0,
      "retest": 12, "buf": 0.0}
DEF_FILT = {"ex_days": [5, 6], "ex_hours": [13, 14, 15], "max_stop": 110}
DEF_MONEY = {"capital": 300000, "risk_pct": 2.0, "broker_fee": 0.1, "exchange_fee": 2.0, "slip": 0,
             "maker_entry": True, "maker_targets": True, "compound": True}

def mins(s):
    try:
        h, m = str(s).strip().split(":"); return int(h) * 60 + int(m)
    except Exception: return None

def parse_int_list(s, default):
    try: return [int(x) for x in str(s).replace(";", ",").split(",") if x.strip() != ""]
    except Exception: return list(default)

def rnd_tick(px, tick):
    try:
        t = float(tick)
        if t <= 0: return float(px)
        return round(float(px) / t) * t
    except Exception: return float(px)

def pnl_rub(q, px, entry, d, tick, tickval):
    diff = (px - entry) if d == "long" else (entry - px)
    return q * (diff / tick) * tickval

def risk_steps(q, px, entry, d, risk_price, tick):
    diff = (px - entry) if d == "long" else (entry - px)
    return q * diff / risk_price if risk_price else 0.0

def _msk_parts(ts):
    d = datetime.fromtimestamp(ts, MSK)
    return d.date(), d.hour * 60 + d.minute

def _in_vol_window(ts):
    _, m = _msk_parts(ts)
    return (540 <= m < 780) or (840 <= m < 1140)

def _t1_sess_avg(cs, keys, i, nsess=5):
    d = keys[i]; seen = []; vols = []
    for j in range(i - 1, -1, -1):
        dj = keys[j]
        if dj == d: continue
        if dj.weekday() >= 5: continue
        if dj not in seen:
            if len(seen) >= nsess: break
            seen.append(dj)
        if _in_vol_window(cs[j]["time"]): vols.append(cs[j]["volume"])
    if not vols: return None
    return sum(vols) / float(len(vols))

def detect_t1_new(cs, vol_mult=1.2, outstanding=1.5, wait_bars=3, limit_frac=0.25,
                  stop_buf=2, nsess=5, tick=10):
    out = []
    if len(cs) < 60: return out
    keys = [sess_key(c["time"]) for c in cs]
    for i in range(31, len(cs) - 1):
        b = cs[i]
        if b["volume"] <= 0: continue
        av = _t1_sess_avg(cs, keys, i, nsess)
        if not av or av <= 0: continue
        if b["volume"] < av * vol_mult: continue
        sell = b["close"] < b["open"]; buy = b["close"] > b["open"]
        if not (sell or buy): continue
        d = "long" if sell else "short"
        hi = b["high"]; lo = b["low"]; rng = hi - lo
        if rng <= 0: continue
        bi = None
        for j in range(i + 1, min(i + 1 + int(wait_bars), len(cs))):
            c2 = cs[j]
            if d == "long" and c2["close"] > hi: bi = j; break
            if d == "short" and c2["close"] < lo: bi = j; break
        if bi is None: continue
        seg = cs[i:bi + 1]
        if d == "long":
            ext = min(x["low"] for x in seg); stop = rnd_tick(ext - stop_buf * tick, tick)
            entry = rnd_tick(hi - limit_frac * rng, tick)
        else:
            ext = max(x["high"] for x in seg); stop = rnd_tick(ext + stop_buf * tick, tick)
            entry = rnd_tick(lo + limit_frac * rng, tick)
        risk = abs(entry - stop)
        if risk <= 0: continue
        out.append({"i": i, "bi": bi, "time": b["time"], "break_time": cs[bi]["time"],
                    "dir": d, "hi": hi, "lo": lo, "entry": entry, "stop": stop, "risk": risk,
                    "vol_ratio": round(b["volume"] / av, 2),
                    "outstanding": bool(b["volume"] / av >= outstanding)})
    return out

def backtest_new(cs, spec, signals, money=None, p=None):
    M = dict(DEF_MONEY); M.update(money or {})
    P = {"wait_bars": 3, "limit_frac": 0.25, "stop_buf": 2, "t1_r": 2.0, "t2_r": 4.0,
         "t1_frac": 0.5, "limit_wait": 24, "sess_end": "01:45", "close_before": 1.0}
    P.update(p or {})
    tick = float(spec["tick"]); tickval = float(spec["tick_value"]); margin = float(spec["margin"])
    cap0 = float(M["capital"]); rp = float(M["risk_pct"])
    broker = float(M["broker_fee"]); exch = float(M["exchange_fee"]); slip = float(M["slip"])
    comp = bool(M["compound"]); mk_in = bool(M["maker_entry"]); mk_tg = bool(M["maker_targets"])
    eq = cap0; peak = cap0; maxdd = 0.0; skipped = 0; cancelled = 0; expired = 0; fees_all = 0.0
    n = len(cs); trades = []; until = -1
    endm = mins(P["sess_end"])
    if endm is None: endm = 105
    close_m = endm - int(float(P["close_before"]) * 60)
    for s in signals:
        i = s["i"]; bi = s["bi"]
        if bi <= until: continue
        d = s["dir"]; entry = s["entry"]; stop0 = s["stop"]; risk = s["risk"]
        t1px = rnd_tick(entry + (risk * float(P["t1_r"]) if d == "long" else -risk * float(P["t1_r"])), tick)
        t2px = rnd_tick(entry + (risk * float(P["t2_r"]) if d == "long" else -risk * float(P["t2_r"])), tick)
        risk1 = (risk + 2 * slip * tick) / tick * tickval
        base_eq = eq if comp else cap0
        qty = int((base_eq * rp / 100.0) // risk1) if risk1 > 0 else 0
        if margin > 0 and qty > 0: qty = min(qty, int(base_eq // margin))
        if qty < 1: skipped += 1; until = bi; continue
        q1 = 0 if qty == 1 else max(1, min(qty - 1, int(round(qty * float(P["t1_frac"])))))
        q2 = qty - q1
        ei = None
        for j in range(bi + 1, min(i + 1 + int(P["limit_wait"]), n)):
            b = cs[j]
            if d == "long":
                if b["low"] <= stop0: break
                if b["low"] <= entry: ei = j; break
            else:
                if b["high"] >= stop0: break
                if b["high"] >= entry: ei = j; break
        if ei is None:
            nb = cs[min(bi + 1, n - 1)]
            if (d == "long" and nb["low"] <= stop0) or (d == "short" and nb["high"] >= stop0): cancelled += 1
            else: expired += 1
            until = bi; continue
        rem1, rem2 = q1, q2; cur = stop0; be = False; t1ok = False; t1fill = None; t2fill = None
        fi = ei; gross = 0.0; fees = qty * (broker + (0 if mk_in else exch)); rw = 0.0; ex = []
        for j in range(ei + 1, n):
            b = cs[j]; _, m = _msk_parts(b["time"])
            hit = (b["low"] <= cur) if d == "long" else (b["high"] >= cur)
            if hit:
                q = rem1 + rem2
                if q > 0:
                    gross += pnl_rub(q, cur, entry, d, tick, tickval); fees += q * (broker + exch)
                    rw += risk_steps(q, cur, entry, d, risk, tick); ex.append((q, cur))
                rem1 = rem2 = 0; fi = j; break
            if not t1ok:
                touch1 = (b["high"] >= t1px) if d == "long" else (b["low"] <= t1px)
                if touch1 and rem1 > 0:
                    gross += pnl_rub(rem1, t1px, entry, d, tick, tickval); fees += rem1 * (broker + (0 if mk_tg else exch))
                    rw += risk_steps(rem1, t1px, entry, d, risk, tick); ex.append((rem1, t1px))
                    t1fill = t1px; rem1 = 0; t1ok = True; cur = entry; be = True
            if t1ok and rem2 > 0:
                touch2 = (b["high"] >= t2px) if d == "long" else (b["low"] <= t2px)
                if touch2:
                    gross += pnl_rub(rem2, t2px, entry, d, tick, tickval); fees += rem2 * (broker + (0 if mk_tg else exch))
                    rw += risk_steps(rem2, t2px, entry, d, risk, tick); ex.append((rem2, t2px))
                    t2fill = t2px; rem2 = 0; fi = j; break
            near_close = (m >= close_m) if close_m >= 0 else (m <= close_m % 1440)
            if near_close and (rem1 + rem2) > 0:
                q = rem1 + rem2; px = rnd_tick(b["close"], tick)
                gross += pnl_rub(q, px, entry, d, tick, tickval); fees += q * (broker + exch)
                rw += risk_steps(q, px, entry, d, risk, tick); ex.append((q, px))
                rem1 = rem2 = 0; fi = j; break
            fi = j
        if rem1 + rem2 > 0:
            q = rem1 + rem2; px = rnd_tick(cs[fi]["close"], tick)
            gross += pnl_rub(q, px, entry, d, tick, tickval); fees += q * (broker + exch)
            rw += risk_steps(q, px, entry, d, risk, tick); ex.append((q, px))
        slip_cost = qty * 2 * slip * tickval; net = gross - fees - slip_cost
        fees_all += fees + slip_cost; eq += net
        peak = max(peak, eq); maxdd = max(maxdd, peak - eq); until = fi
        wsum = sum(q for q, _ in ex) or 1; avg = rnd_tick(sum(q * px for q, px in ex) / wsum, tick)
        steps = round(abs(avg - entry) / tick) * (1 if ((avg - entry) > 0) == (d == "long") else -1)
        note = "неправота %s | пробой %s | %d контр. | %d шагов | T1 %s | T2 %s%s" % (
            datetime.fromtimestamp(cs[i]["time"], MSK).strftime("%d.%m.%y %H:%M"),
            datetime.fromtimestamp(cs[bi]["time"], MSK).strftime("%H:%M"), qty, steps,
            "2R" if t1fill else "нет", "4R" if t2fill else "нет", " | б/у" if be else "")
        trades.append({"entry_time": cs[ei]["time"], "entry": round(entry, 6), "stop": round(stop0, 6),
                       "target": round(t2fill, 6) if t2fill else None, "target1": round(t1fill, 6) if t1fill else None,
                       "direction": d, "exit_time": cs[fi]["time"], "exit_price": round(avg, 6),
                       "result_r": round(rw / wsum, 2), "bars_held": fi - ei, "note": note, "qty": qty,
                       "steps": steps, "pnl_rub": round(net, 2), "fees_rub": round(fees + slip_cost, 2),
                       "risk_rub": round(risk1 * qty, 2), "equity": round(eq, 2)})
    ms = {"capital": round(cap0, 2), "final": round(eq, 2), "profit": round(eq - cap0, 2),
          "return_pct": round((eq / cap0 - 1) * 100, 2) if cap0 else 0, "maxdd": round(maxdd, 2),
          "maxdd_pct": round(maxdd / peak * 100, 2) if peak else 0, "skipped": skipped,
          "cancelled": cancelled, "expired": expired, "fees": round(fees_all, 2),
          "tick": tick, "tick_value": tickval, "margin": margin, "mode": "new"}
    return {"trades": trades, "money": ms}

class Ctx:
    def __init__(self, cs, p, filt=None):
        self.cs = cs; self.p = p
        f = dict(DEF_FILT); f.update(filt or {})
        self.ex_days = set(f["ex_days"]); self.ex_hours = set(f["ex_hours"]); self.max_stop = float(f["max_stop"])
        self.sf = mins(p["sess_from"]); self.st = mins(p["sess_to"])
        if self.sf is None: self.sf = 540
        if self.st is None: self.st = 1430
        self.dates = []; self.uniq = []; self.pos = {}; self.vs = {}; self.cn = {}
        for c in cs:
            d = sess_key(c["time"]); self.dates.append(d)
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
        if self.dates[i].weekday() in self.ex_days: return None
        dt = datetime.fromtimestamp(c["time"], MSK)
        if dt.hour in self.ex_hours: return None
        w = cs[i - 30:i]
        av = sum(x["volume"] for x in w) / 30.0
        ar = sum(x["high"] - x["low"] for x in w) / 30.0
        k = self.pos[self.dates[i]]; prev = self.uniq[max(0, k - 2):k]; sa = None
        if len(prev) >= 2:
            tv = sum(self.vs[d] for d in prev); tc = sum(self.cn[d] for d in prev)
            if tc > 0: sa = tv / tc
        if not ((sa is not None and c["volume"] > sa * float(p["sess_mult"])) or c["volume"] > av * float(p["bar_mult"])): return None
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
        seg = cs[i - ne:i]; vseg = sum(x["volume"] for x in seg); arseg = sum(x["high"] - x["low"] for x in seg) / ne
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
        return {"i": i, "time": c["time"], "dir": d, "mid": (hi + lo) / 2.0, "stop": stop, "ne": ne}

def backtest(cs, p, spec, money=None, filt=None, honest=False):
    M = dict(DEF_MONEY); M.update(money or {})
    tick = float(spec["tick"]); tickval = float(spec["tick_value"]); margin = float(spec["margin"])
    cap0 = float(M["capital"]); rp = float(M["risk_pct"])
    broker = float(M["broker_fee"]); exch = float(M["exchange_fee"]); slip = float(M["slip"])
    comp = bool(M["compound"]); mk_in = bool(M["maker_entry"]); mk_tg = bool(M["maker_targets"])
    eq = cap0; peak = cap0; maxdd = 0.0; skipped = 0; side_skip = 0; fees_all = 0.0
    ctx = Ctx(cs, p, filt); n = len(cs)
    ema = ema_series([c["close"] for c in cs], EMA_PERIOD)
    ref = ([None] + ema[:-1]) if honest else ema
    sigs = []
    for i in range(31, n):
        s = ctx.signal(i)
        if s: sigs.append(s)
    retest = max(1, int(p["retest"])); trades = []; until = -1
    for s in sigs:
        i = s["i"]
        if i <= until: continue
        d = s["dir"]; mid = rnd_tick(s["mid"], tick); stop0 = rnd_tick(s["stop"], tick); entry = None; ei = None
        for j in range(i + 1, min(i + 1 + retest, n)):
            b = cs[j]
            if d == "long":
                if b["low"] <= stop0: break
                if b["low"] <= mid and ctx.ins(b["time"]): entry = mid; ei = j; break
            else:
                if b["high"] >= stop0: break
                if b["high"] >= mid and ctx.ins(b["time"]): entry = mid; ei = j; break
        if entry is None: continue
        if honest:
            e0 = ref[ei]
            if e0 is None: continue
            if (d == "long" and entry <= e0) or (d == "short" and entry >= e0): side_skip += 1; continue
        risk_price = abs(entry - stop0)
        if risk_price <= 0: continue
        risk1 = (risk_price + 2 * slip * tick) / tick * tickval
        base_eq = eq if comp else cap0
        qty = int((base_eq * rp / 100.0) // risk1) if risk1 > 0 else 0
        if margin > 0 and qty > 0: qty = min(qty, int(base_eq // margin))
        if qty < 1: skipped += 1; until = i + retest; continue
        q1 = 0 if qty == 1 else (qty + 1) // 2; q2 = qty - q1; rem1, rem2 = q1, q2
        cur = stop0; t1ok = False; be = False; t1px = None; t2px = None; fi = ei
        gross = 0.0; fees = qty * (broker + (0 if mk_in else exch)); rw = 0.0; ex = []
        for j in range(ei + 1, min(ei + 1 + SAFE_HOLD, n)):
            b = cs[j]; e = ref[j]
            if e is None: fi = j; continue
            hit = (b["low"] <= cur) if d == "long" else (b["high"] >= cur)
            if hit:
                q = rem1 + rem2
                if q > 0:
                    gross += pnl_rub(q, cur, entry, d, tick, tickval); fees += q * (broker + exch); rw += risk_steps(q, cur, entry, d, risk_price, tick); ex.append((q, cur))
                rem1 = rem2 = 0; fi = j; break
            touch = (b["low"] <= e) if d == "long" else (b["high"] >= e)
            cross = (b["close"] < e) if d == "long" else (b["close"] > e)
            if not t1ok and touch:
                t1ok = True
                if rem1 > 0:
                    fx = rnd_tick(e, tick)
                    gross += pnl_rub(rem1, fx, entry, d, tick, tickval); fees += rem1 * (broker + (0 if mk_tg else exch))
                    rw += risk_steps(rem1, fx, entry, d, risk_price, tick); ex.append((rem1, fx)); t1px = fx; rem1 = 0
                cur = entry; be = True
                if cross and rem2 > 0:
                    px = rnd_tick(b["close"], tick); gross += pnl_rub(rem2, px, entry, d, tick, tickval); fees += rem2 * (broker + exch)
                    rw += risk_steps(rem2, px, entry, d, risk_price, tick); ex.append((rem2, px)); t2px = px; rem2 = 0; fi = j; break
                fi = j; continue
            if t1ok and cross and rem2 > 0:
                px = rnd_tick(b["close"], tick); gross += pnl_rub(rem2, px, entry, d, tick, tickval); fees += rem2 * (broker + exch)
                rw += risk_steps(rem2, px, entry, d, risk_price, tick); ex.append((rem2, px)); t2px = px; rem2 = 0; fi = j; break
            fi = j
        if rem1 + rem2 > 0:
            q = rem1 + rem2; px = rnd_tick(cs[fi]["close"], tick)
            gross += pnl_rub(q, px, entry, d, tick, tickval); fees += q * (broker + exch); rw += risk_steps(q, px, entry, d, risk_price, tick); ex.append((q, px))
        slip_cost = qty * 2 * slip * tickval; net = gross - fees - slip_cost; fees_all += fees + slip_cost; eq += net
        peak = max(peak, eq); maxdd = max(maxdd, peak - eq); until = fi
        wsum = sum(q for q, _ in ex) or 1; avg = rnd_tick(sum(q * px for q, px in ex) / wsum, tick)
        steps = round(abs(avg - entry) / tick) * (1 if ((avg - entry) > 0) == (d == "long") else -1)
        note = "сигнал %s | %d контр. | %d шагов | T1 %s%s" % (datetime.fromtimestamp(cs[i]["time"], MSK).strftime("%d.%m.%y %H:%M"), qty, steps, "ema" if t1px else "нет", " | б/у" if be else "")
        trades.append({"entry_time": cs[ei]["time"], "entry": round(entry, 6), "stop": round(stop0, 6),
                       "target": round(t2px, 6) if t2px else None, "target1": round(t1px, 6) if t1px else None,
                       "direction": d, "exit_time": cs[fi]["time"], "exit_price": round(avg, 6),
                       "result_r": round(rw / wsum, 2), "bars_held": fi - ei, "note": note, "qty": qty,
                       "steps": steps, "pnl_rub": round(net, 2), "fees_rub": round(fees + slip_cost, 2),
                       "risk_rub": round(risk1 * qty, 2), "equity": round(eq, 2)})
    ms = {"capital": round(cap0, 2), "final": round(eq, 2), "profit": round(eq - cap0, 2),
          "return_pct": round((eq / cap0 - 1) * 100, 2) if cap0 else 0, "maxdd": round(maxdd, 2),
          "maxdd_pct": round(maxdd / peak * 100, 2) if peak else 0, "skipped": skipped,
          "side_skip": side_skip, "fees": round(fees_all, 2),
          "tick": tick, "tick_value": tickval, "margin": margin, "mode": "old"}
    return {"trades": trades, "money": ms}

def stats_of(tr):
    w = [t for t in tr if t["result_r"] > 0]; l = [t for t in tr if t["result_r"] <= 0]
    pw = sum(t["result_r"] for t in w); pl = abs(sum(t["result_r"] for t in l))
    return {"total": len(tr), "wins": len(w), "losses": len(l),
            "winrate": round(len(w) / len(tr) * 100, 1) if tr else 0,
            "pf": round(pw / pl, 2) if pl > 0 else None, "total_r": round(pw - pl, 2)}

HIST = {"ready": False, "running": False, "done": 0, "total": 0, "log": [], "error": None, "data": None, "adj": True, "fam": "RI"}
HIST_ADJ = {"on": True}

def hist_range():
    a = int(datetime(2026, 1, 1, tzinfo=MSK).timestamp())
    b = min(int(time.time()), int(datetime(2026, 12, 31, 23, 59, 59, tzinfo=MSK).timestamp()))
    return a, b

def hist_job(force=False, fam="RI"):
    if HIST["running"]: return
    HIST.update(running=True, done=0, total=0, log=[], error=None, fam=fam); a, b = hist_range()
    try:
        parts = contracts_for(fam, a, b)
        HIST["log"].append("контракты: " + ", ".join(p["code"] for p in parts))
        jobs = []
        for p in parts:
            aa = max(a, p["life"]); bb = min(b, p["exp"] + 86400)
            if bb <= aa: continue
            cur = aa
            while cur < bb:
                to = min(cur + BASE_TF * 500, bb); jobs.append((p["code"], cur, to)); cur = to
        HIST["total"] = len(jobs)
        c = get_db(); ok = 0; total = 0
        for p in parts:
            r = c.execute("SELECT COUNT(*) n FROM hist_bars WHERE symbol=?", (p["code"],)).fetchone()
            n = r["n"] if r else 0; total += n
            if n > 100: ok += 1
        c.close()
        if not force and ok >= max(2, len(parts) - 1) and total > 20000:
            HIST["done"] = len(jobs); HIST["log"].append("в базе %d баров — загрузка не нужна" % total)
        else:
            bad = set(); saved = 0
            for code, aa, bb in jobs:
                if code in bad: HIST["done"] += 1; continue
                try:
                    r = requests.get(BASE_URL, headers=HEADERS, params={"symbol": code, "exchange": "MOEX", "from": aa, "to": bb, "tf": BASE_TF}, timeout=25)
                    if r.status_code == 200: saved += store_put(code, r.json().get("history", []))
                    elif r.status_code == 404: bad.add(code)
                except Exception as e:
                    HIST["log"].append("%s: %s" % (code, str(e)[:50]))
                HIST["done"] += 1
            HIST["log"].append("скачано %d баров" % saved)
        series = build_series(fam, a, b, bool(HIST_ADJ["on"]))
        HIST["data"] = series; HIST["adj"] = bool(HIST_ADJ["on"]); HIST["ready"] = bool(series["candles"])
        if not HIST["ready"]: HIST["error"] = "по " + CONT_NAMES.get(fam, fam) + " за 2026 данных нет"
        HIST["log"].append("итог: %d баров" % len(series["candles"]))
    except Exception as e:
        import traceback; traceback.print_exc(); HIST["error"] = str(e)[:160]
    finally:
        HIST["running"] = False

def ensure_hist(force=False, fam="RI"):
    if HIST["running"]: return
    if HIST["ready"] and HIST["fam"] == fam and not force: return
    if HIST["error"] and not force and HIST["fam"] == fam: return
    threading.Thread(target=hist_job, args=(force, fam), daemon=True).start()

def _sessions_avg(cs, keys, i, nsess):
    d = keys[i]; uniq = []
    for j in range(i - 1, -1, -1):
        if keys[j] != d and keys[j] not in uniq:
            uniq.append(keys[j])
            if len(uniq) >= nsess: break
    if not uniq: return None
    idxs = [j for j in range(i) if keys[j] in uniq]
    if len(idxs) < 5: return None
    return sum(cs[j]["volume"] for j in idxs) / float(len(idxs))

def _avg_range(cs, i, n=20):
    a = max(0, i - n)
    if i - a < 5: return None
    return sum(x["high"] - x["low"] for x in cs[a:i]) / float(i - a)

def _avg_vol(cs, i, n=20):
    a = max(0, i - n)
    if i - a < 5: return None
    return sum(x["volume"] for x in cs[a:i]) / float(i - a)

def detect_t2(cs, narrow=0.5, wide=3.0, vmult=1.0, nsess=5, closepos=0.6,
              outstanding=1.5, skip_min=60, mid_bar=True, narrow_vol=1.0, tick=10):
    out = []
    if len(cs) < 40: return out
    keys = [sess_key(c["time"]) for c in cs]
    for n in range(21, len(cs) - 1):
        nb = cs[n]; rn = nb["high"] - nb["low"]
        if rn <= 0: continue
        ar = _avg_range(cs, n); av = _avg_vol(cs, n)
        if not ar or not av or ar <= 0 or av <= 0: continue
        if rn > ar * narrow: continue
        if nb["volume"] > av * narrow_vol: continue
        for gap in ((1, 2) if mid_bar else (1,)):
            e = n + gap
            if e >= len(cs): continue
            if gap == 2:
                mb = cs[n + 1]; mr = mb["high"] - mb["low"]
                if mr <= 0: continue
                bh = max(mb["open"], mb["close"]); bl = min(mb["open"], mb["close"])
                if max(mb["high"] - bh, bl - mb["low"]) < mr * 0.25: continue
                if mb["volume"] <= nb["volume"]: continue
            eb = cs[e]; re = eb["high"] - eb["low"]
            if re <= 0 or re < rn * wide: continue
            if keys[e] != keys[n]: continue
            if eb["time"] - sess_start(keys[e]) < skip_min * 60: continue
            av5 = _sessions_avg(cs, keys, e, nsess)
            if av5 is None or av5 <= 0: continue
            vr = eb["volume"] / av5
            if vr < vmult: continue
            pos = (eb["close"] - eb["low"]) / re
            d = None
            if eb["close"] > eb["open"] and pos >= closepos: d = "long"
            elif eb["close"] < eb["open"] and pos <= 1.0 - closepos: d = "short"
            if not d: continue
            seg = cs[n:e + 1]
            out.append({"i0": n, "i1": e, "t0": nb["time"], "t1": eb["time"], "dir": d,
                        "hi": max(x["high"] for x in seg), "lo": min(x["low"] for x in seg),
                        "mid": rnd_tick((nb["high"] + nb["low"]) / 2.0, tick),
                        "ratio": round(re / rn, 2), "vol_ratio": round(vr, 2),
                        "outstanding": bool(vr >= outstanding), "bars": gap + 1,
                        "price": eb["close"], "time": eb["time"]})
            break
    return out

def backtest_t2(cs, signals, spec, ema_period=50, entry_frac=0.25,
                stop_buf=0.0, be_hours=4.0, wait_bars=12, t1_frac=0.5, money=None):
    M = dict(DEF_MONEY); M.update(money or {})
    tick = float(spec["tick"]); tickval = float(spec["tick_value"]); margin = float(spec["margin"])
    cap0 = float(M["capital"]); rp = float(M["risk_pct"])
    broker = float(M["broker_fee"]); exch = float(M["exchange_fee"]); slip = float(M["slip"])
    comp = bool(M["compound"]); mk_in = bool(M["maker_entry"]); mk_tg = bool(M["maker_targets"])
    eq = cap0; peak = cap0; maxdd = 0.0; skipped = 0; cancelled = 0; fees_all = 0.0
    ema = ema_series([c["close"] for c in cs], max(10, int(ema_period)))
    ref = [None] + ema[:-1]; be_secs = float(be_hours) * 3600.0; trades = []
    for s in signals:
        i1 = s.get("i1")
        if i1 is None or i1 >= len(cs): continue
        eff = cs[i1]; rng = eff["high"] - eff["low"]
        if rng <= 0: continue
        d = s["dir"]
        entry = rnd_tick(eff["low"] + entry_frac * rng if d == "long" else eff["high"] - entry_frac * rng, tick)
        stop0 = rnd_tick(eff["low"] - stop_buf * tick if d == "long" else eff["high"] + stop_buf * tick, tick)
        risk_price = abs(entry - stop0)
        if risk_price <= 0: continue
        risk1 = (risk_price + 2 * slip * tick) / tick * tickval
        base_eq = eq if comp else cap0
        qty = int((base_eq * rp / 100.0) // risk1) if risk1 > 0 else 0
        if margin > 0 and qty > 0: qty = min(qty, int(base_eq // margin))
        if qty < 1: skipped += 1; continue
        q1 = 0 if qty == 1 else max(1, min(qty - 1, int(round(qty * t1_frac)))); q2 = qty - q1
        ei = None
        for j in range(i1 + 1, min(i1 + 1 + int(wait_bars), len(cs))):
            b = cs[j]
            if d == "long":
                if b["low"] <= stop0: break
                if b["low"] <= entry: ei = j; break
            else:
                if b["high"] >= stop0: break
                if b["high"] >= entry: ei = j; break
        if ei is None: cancelled += 1; continue
        rem1, rem2 = q1, q2; cur = stop0; be = False; t1ok = False; t1px = None; t2px = None; fi = ei
        gross = 0.0; fees = qty * (broker + (0 if mk_in else exch)); rw = 0.0; exl = []
        for j in range(ei + 1, min(ei + 1 + SAFE_HOLD, len(cs))):
            b = cs[j]; e = ref[j]
            hit = (b["low"] <= cur) if d == "long" else (b["high"] >= cur)
            if hit:
                q = rem1 + rem2
                if q > 0:
                    gross += pnl_rub(q, cur, entry, d, tick, tickval); fees += q * (broker + exch); rw += risk_steps(q, cur, entry, d, risk_price, tick); exl.append((q, cur))
                rem1 = rem2 = 0; fi = j; break
            if not be and (b["time"] - cs[ei]["time"]) >= be_secs: be = True; cur = entry
            if e is not None:
                touch = (b["low"] <= e) if d == "long" else (b["high"] >= e)
                cross = (b["close"] < e) if d == "long" else (b["close"] > e)
                if not t1ok and touch:
                    t1ok = True
                    if rem1 > 0:
                        fx = rnd_tick(e, tick)
                        gross += pnl_rub(rem1, fx, entry, d, tick, tickval); fees += rem1 * (broker + (0 if mk_tg else exch))
                        rw += risk_steps(rem1, fx, entry, d, risk_price, tick); exl.append((rem1, fx)); t1px = fx; rem1 = 0
                    elif not be: be = True; cur = entry
                    if cross and rem2 > 0:
                        px = rnd_tick(b["close"], tick); gross += pnl_rub(rem2, px, entry, d, tick, tickval); fees += rem2 * (broker + exch)
                        rw += risk_steps(rem2, px, entry, d, risk_price, tick); exl.append((rem2, px)); t2px = px; rem2 = 0; fi = j; break
                elif t1ok and cross and rem2 > 0:
                    px = rnd_tick(b["close"], tick); gross += pnl_rub(rem2, px, entry, d, tick, tickval); fees += rem2 * (broker + exch)
                    rw += risk_steps(rem2, px, entry, d, risk_price, tick); exl.append((rem2, px)); t2px = px; rem2 = 0; fi = j; break
            fi = j
        if rem1 + rem2 > 0:
            q = rem1 + rem2; px = rnd_tick(cs[fi]["close"], tick)
            gross += pnl_rub(q, px, entry, d, tick, tickval); fees += q * (broker + exch); rw += risk_steps(q, px, entry, d, risk_price, tick); exl.append((q, px))
        slip_cost = qty * 2 * slip * tickval; net = gross - fees - slip_cost; fees_all += fees + slip_cost; eq += net
        peak = max(peak, eq); maxdd = max(maxdd, peak - eq)
        wsum = sum(q for q, _ in exl) or 1; avg = rnd_tick(sum(q * px for q, px in exl) / wsum, tick)
        steps = round(abs(avg - entry) / tick) * (1 if ((avg - entry) > 0) == (d == "long") else -1)
        note = "Тест2 %s | %d контр. | %d шагов | лимит | T1 %s%s" % (datetime.fromtimestamp(cs[i1]["time"], MSK).strftime("%d.%m.%y %H:%M"), qty, steps, "ema" if t1px else "нет", " | б/у" if be else "")
        trades.append({"entry_time": cs[ei]["time"], "entry": round(entry, 6), "stop": round(stop0, 6),
                       "target": round(t2px, 6) if t2px else None, "target1": round(t1px, 6) if t1px else None,
                       "direction": d, "exit_time": cs[fi]["time"], "exit_price": round(avg, 6),
                       "result_r": round(rw / wsum, 2), "bars_held": fi - ei, "note": note, "qty": qty,
                       "steps": steps, "pnl_rub": round(net, 2), "fees_rub": round(fees + slip_cost, 2),
                       "risk_rub": round(risk1 * qty, 2), "equity": round(eq, 2)})
    ms = {"capital": round(cap0, 2), "final": round(eq, 2), "profit": round(eq - cap0, 2),
          "return_pct": round((eq / cap0 - 1) * 100, 2) if cap0 else 0, "maxdd": round(maxdd, 2),
          "maxdd_pct": round(maxdd / peak * 100, 2) if peak else 0, "skipped": skipped,
          "cancelled": cancelled, "fees": round(fees_all, 2),
          "tick": tick, "tick_value": tickval, "margin": margin}
    return {"trades": trades, "money": ms}

def detect_tests(cs, signals, max_tests=12):
    out = []
    if not cs or not signals: return out
    pos = {}
    for i, c in enumerate(cs): pos[c["time"]] = i
    for k, s in enumerate(signals):
        i1 = pos.get(s["t1"])
        if i1 is None: continue
        mid = s.get("mid")
        if mid is None: mid = (s["hi"] + s["lo"]) / 2.0
        low = s["lo"]; high = s["hi"]; d = s["dir"]; cnt = 0
        for j in range(i1 + 1, len(cs)):
            b = cs[j]
            if d == "long":
                if b["low"] < low: break
                if b["low"] <= mid <= b["high"]:
                    out.append({"time": b["time"], "price": mid, "dir": d, "sig": k, "n": cnt + 1}); cnt += 1
            else:
                if b["high"] > high: break
                if b["low"] <= mid <= b["high"]:
                    out.append({"time": b["time"], "price": mid, "dir": d, "sig": k, "n": cnt + 1}); cnt += 1
            if cnt >= max_tests: break
    return out

def detect_surge(cs, vmult=2.0, rpct=1.0, closepos=0.6, skip_min=60, retest=12, tick=10):
    out = []
    if len(cs) < 40: return out
    keys = [sess_key(c["time"]) for c in cs]
    for i in range(31, len(cs)):
        c = cs[i]; hi = c["high"]; lo = c["low"]; rng = hi - lo
        if rng <= 0: continue
        if c["time"] - sess_start(keys[i]) < skip_min * 60: continue
        av = _avg_vol(cs, i, 30); ar = _avg_range(cs, i, 30)
        if not av or not ar or av <= 0 or ar <= 0: continue
        if c["volume"] <= av * vmult or rng <= ar * rpct: continue
        pos = (c["close"] - lo) / rng; d = None
        if pos >= closepos: d = "long"
        elif pos <= 1.0 - closepos: d = "short"
        if not d: continue
        ne = 0
        for k in range(1, 5):
            seg = cs[i - k:i]
            if hi >= max(x["high"] for x in seg) and lo <= min(x["low"] for x in seg): ne = k
            else: break
        if ne < 1: continue
        seg = cs[i - ne:i]
        if d == "long":
            if c["close"] <= max(x["open"] for x in seg): continue
            stop = lo
        else:
            if c["close"] >= min(x["open"] for x in seg): continue
            stop = hi
        mid = rnd_tick((hi + lo) / 2.0, tick); ti = None
        for j in range(i + 1, min(i + 1 + retest, len(cs))):
            b = cs[j]
            if d == "long":
                if b["low"] <= stop: break
                if b["low"] <= mid: ti = j; break
            else:
                if b["high"] >= stop: break
                if b["high"] >= mid: ti = j; break
        out.append({"i0": i - ne, "i1": i, "t0": cs[i - ne]["time"], "t1": c["time"], "dir": d,
                    "hi": hi, "lo": lo, "mid": mid, "stop": stop,
                    "ratio": round(rng / ar, 2), "vol_ratio": round(c["volume"] / av, 2),
                    "outstanding": bool(c["volume"] / av >= vmult * 1.5), "bars": ne + 1,
                    "price": c["close"], "time": c["time"],
                    "test_time": cs[ti]["time"] if ti is not None else None,
                    "test_price": mid if ti is not None else None})
    return out

PROFC = {}

@app.route("/api/profile")
def api_profile():
    src = request.args.get("source", "live"); sym = request.args.get("symbol", "")
    try:
        tf = int(request.args.get("tf", 3600)); a = int(request.args.get("from", 0))
        b = int(request.args.get("to", a)); nb = max(12, min(200, int(request.args.get("bins", 90))))
    except ValueError:
        return jsonify({"bins": [], "error": "bad params"})
    if b < a: a, b = b, a
    end = b + (86400 if tf >= 86400 else tf)
    key = (src, sym, tf, a, end, nb); now = int(time.time())
    hit = PROFC.get(key)
    if hit and now - hit["ts"] < 240: return jsonify(hit["data"])
    if src == "history":
        if not HIST["ready"] or not HIST["data"]: return jsonify({"bins": [], "error": "история не загружена"})
        bars = [c for c in HIST["data"]["candles"] if a <= c["time"] < end]; fine = BASE_TF
    else:
        fine = 60 if tf <= 300 else (300 if tf <= 3600 else 3600)
        code = sym if sym in ACTIVE else ACTIVE[0]
        bars = [c for c in fetch_range(code, fine, a, end) if a <= c["time"] < end]
    if not bars: return jsonify({"bins": [], "total": 0, "poc": None, "error": "нет данных в диапазоне"})
    lo = min(x["low"] for x in bars); hi = max(x["high"] for x in bars)
    if hi <= lo: hi = lo + 1.0
    step = (hi - lo) / nb; acc = [0.0] * nb
    for x in bars:
        l = x["low"]; h = x["high"]; v = float(x["volume"])
        if h <= l:
            k = max(0, min(nb - 1, int((l - lo) / step))); acc[k] += v; continue
        k0 = max(0, min(nb - 1, int((l - lo) / step))); k1 = max(0, min(nb - 1, int((h - lo) / step)))
        per = v / (k1 - k0 + 1)
        for k in range(k0, k1 + 1): acc[k] += per
    total = sum(acc)
    bins = [{"p": lo + step * (k + 0.5), "p0": lo + step * k, "p1": lo + step * (k + 1), "v": acc[k]} for k in range(nb)]
    poc_i = max(range(nb), key=lambda k: acc[k]) if total > 0 else 0
    order = sorted(range(nb), key=lambda k: -acc[k]); got = 0.0; va = set()
    for k in order:
        va.add(k); got += acc[k]
        if total > 0 and got >= total * 0.70: break
    for k in range(nb): bins[k]["va"] = (k in va)
    data = {"bins": bins, "total": total, "poc": bins[poc_i]["p"], "lo": lo, "hi": hi, "step": step,
            "fine_tf": fine, "bars": len(bars), "vah": max(bins[k]["p1"] for k in va),
            "val": min(bins[k]["p0"] for k in va)}
    PROFC[key] = {"ts": now, "data": data}
    return jsonify(data)

INSTR_CACHE = {}
TICK_KEYS = ["minstep", "minStep", "priceStep", "pricestep", "minpriceincrement", "step", "priceIncrement"]
TV_KEYS = ["stepPrice", "step_price", "priceStepCost", "minstepCost", "costOfStep", "stepValue", "stepCost", "minStepPrice"]
MG_KEYS = ["marginbuy", "marginsell", "initialMargin", "goLong", "goShort", "go", "margin", "riskRate", "initialMarginBuy"]

def _pick_num(d, keys, lo=0.0, hi=1e12):
    if not isinstance(d, dict): return 0.0
    for k in keys:
        if k in d and d[k] is not None:
            try:
                v = float(d[k])
                if v > lo and v < hi: return v
            except (TypeError, ValueError): pass
    return 0.0

def front_symbol(fam):
    for s in ACTIVE:
        if s.startswith(fam): return s
    parts = contracts_for(fam, int(time.time()) - 86400, int(time.time()) + 250 * 86400)
    return parts[0]["code"] if parts else None

def instrument_fetch(sym):
    now = int(time.time())
    hit = INSTR_CACHE.get(sym)
    if hit and now - hit["ts"] < 600: return hit["data"]
    out = {"ok": False, "symbol": sym, "norm": {"tick": 0.0, "tick_value": 0.0, "margin": 0.0}, "raw": {}, "errors": []}
    tok = _tok(); h = {"Authorization": "Bearer " + tok} if tok else {}
    for params in ({"format": "Heavy", "instrumentGroup": "RFUD"}, {"format": "Simple"}):
        try:
            r = requests.get("https://api.alor.ru/md/v2/Securities/MOEX/" + sym, headers=h, params=params, timeout=15)
            if r.status_code == 200:
                j = r.json()
                if isinstance(j, dict): out["raw"].update(j); out["ok"] = True
            else: out["errors"].append("securities " + str(r.status_code))
        except Exception as e:
            out["errors"].append("securities " + str(e)[:60])
    try:
        r = requests.get("https://api.alor.ru/commandapi/api/risk/rates", headers=h,
                         params={"exchange": "MOEX", "symbol": sym, "instrumentGroup": "RFUD"}, timeout=15)
        if r.status_code == 200:
            j = r.json()
            row = j[0] if isinstance(j, list) and j else (j if isinstance(j, dict) else None)
            if isinstance(row, dict): out["raw"]["risk"] = row; out["ok"] = True
        else: out["errors"].append("risk " + str(r.status_code))
    except Exception as e:
        out["errors"].append("risk " + str(e)[:60])
    raw = out["raw"]; risk = raw.get("risk") if isinstance(raw.get("risk"), dict) else {}
    out["norm"]["tick"] = _pick_num(raw, TICK_KEYS, 0, 100000) or _pick_num(risk, TICK_KEYS, 0, 100000)
    out["norm"]["tick_value"] = _pick_num(raw, TV_KEYS, 0, 1000000) or _pick_num(risk, TV_KEYS, 0, 1000000)
    out["norm"]["margin"] = _pick_num(risk, MG_KEYS, 100, 1e9) or _pick_num(raw, MG_KEYS, 100, 1e9)
    INSTR_CACHE[sym] = {"ts": now, "data": out}
    return out

@app.route("/api/instrument")
def api_instrument():
    sym = request.args.get("symbol") or front_symbol(request.args.get("fam", "RI")) or ACTIVE[0]
    return jsonify(instrument_fetch(sym))

@app.route("/api/specs/sync", methods=["POST"])
def api_specs_sync():
    updated = 0; notes = []
    for fam in CONT_NAMES:
        sym = front_symbol(fam)
        if not sym: continue
        info = instrument_fetch(sym)
        if not info["ok"]:
            notes.append(sym + ": " + (", ".join(info["errors"]) or "нет ответа")); continue
        n = info["norm"]; cur = spec_get(fam) or {}
        tick = n["tick"] or float(cur.get("tick") or 0)
        tv = n["tick_value"] or float(cur.get("tick_value") or 0)
        mg = n["margin"] or float(cur.get("margin") or 0)
        c = get_db()
        c.execute("UPDATE specs SET tick=?, tick_value=?, margin=?, symbol=?, source='api', updated=?, verified=1 WHERE fam=?",
                  (tick, tv, mg, sym, int(time.time()), fam))
        c.commit(); c.close(); updated += 1
        if not n["tick_value"]: notes.append(sym + ": стоимость шага не найдена")
        if not n["margin"]: notes.append(sym + ": ГО не найдено")
    c = get_db(); rows = c.execute("SELECT * FROM specs").fetchall(); c.close()
    out = [dict(r) for r in rows]
    order = {s["fam"]: i for i, s in enumerate(SPEC_SEED)}
    out.sort(key=lambda x: order.get(x["fam"], 99))
    return jsonify({"ok": True, "updated": updated, "specs": out,
                    "note": ("Обновлено из API: " + str(updated)) + (" · " + "; ".join(notes[:3]) if notes else "")})

@app.route("/api/specs")
def api_specs():
    c = get_db(); rows = c.execute("SELECT * FROM specs").fetchall(); c.close()
    out = [dict(r) for r in rows]
    order = {s["fam"]: i for i, s in enumerate(SPEC_SEED)}
    out.sort(key=lambda x: order.get(x["fam"], 99))
    return jsonify(out)

@app.route("/api/specs/set", methods=["POST"])
def api_specs_set():
    d = request.get_json(force=True); fam = d.get("fam")
    if not fam: return jsonify({"error": "fam required"}), 400
    try:
        tick = float(d.get("tick", 0)); tv = float(d.get("tick_value", 0)); mg = float(d.get("margin", 0))
    except (TypeError, ValueError):
        return jsonify({"error": "bad numbers"}), 400
    c = get_db()
    c.execute("UPDATE specs SET tick=?, tick_value=?, margin=?, source='manual', updated=?, verified=1 WHERE fam=?", (tick, tv, mg, int(time.time()), fam))
    c.commit(); c.close()
    return jsonify({"ok": True, "spec": spec_get(fam)})

QORDER = ["H", "M", "U", "Z"]
QMONTH = {"H": 3, "M": 6, "U": 9, "Z": 12}
LIVEHIST = {}

def prev_contract_exp(code):
    try:
        fam = code[:2]; letter = code[2]; year = 2020 + int(code[3])
        i = QORDER.index(letter)
        if i == 0: pl = "Z"; py = year - 1
        else: pl = QORDER[i - 1]; py = year
        return int(third_thursday(py, QMONTH[pl]).timestamp()), fam + pl + str(py % 10)
    except Exception:
        return None, None

def live_hist(sym, tf, start):
    key = (sym, tf, start); now = int(time.time())
    src = 300 if tf >= 86400 else tf
    hit = LIVEHIST.get(key)
    if hit:
        if now - hit["last"] > 45:
            new = fetch_range(sym, src, hit["last"] - 2 * src, now)
            bars = dedupe_sort(hit["bars"] + new)
            LIVEHIST[key] = {"bars": agg(bars, 86400) if tf >= 86400 else bars, "last": now}
        return LIVEHIST[key]["bars"]
    bars = fetch_range(sym, src, start, now)
    if tf >= 86400: bars = agg(bars, 86400)
    LIVEHIST[key] = {"bars": bars, "last": now}
    return bars

@app.route("/api/token")
def api_token():
    get_jwt()
    return jsonify({"ok": TOK["ok"], "err": TOK["err"], "fails": TOK["fails"],
                    "age_sec": int(time.time()) - TOK["ts"] if TOK["ts"] else None,
                    "bars_ok": BARS["ok"], "ws": WSOK["connected"],
                    "token_len": len(TOKEN_ALOR), "meta": TOKEN_META,
                    "tail": TOKEN_ALOR[-6:] if TOKEN_ALOR else "", "diag": TOKDIAG[-4:]})

@app.route("/api/token/diag")
def api_token_diag():
    get_jwt(force=True)
    http = {}
    try:
        now = int(time.time())
        r = requests.get(BASE_URL, headers=HEADERS,
                         params={"symbol": ACTIVE[0], "exchange": "MOEX", "from": now - 86400, "to": now, "tf": 300}, timeout=15)
        http = {"status": r.status_code, "bars": len(r.json().get("history", [])) if r.status_code == 200 else 0,
                "body": (r.text or "")[:200] if r.status_code != 200 else ""}
    except Exception as e:
        http = {"status": None, "body": str(e)[:180]}
    return jsonify({"oauth": TOKDIAG, "http_history": http, "ok": TOK["ok"],
                    "token_len": len(TOKEN_ALOR), "token_tail": TOKEN_ALOR[-6:] if TOKEN_ALOR else "",
                    "bars_ok": BARS["ok"], "ws": WSOK["connected"]})

@app.route("/api/token/set", methods=["POST"])
def api_token_set():
    global TOKEN_ALOR, HEADERS
    d = request.get_json(force=True)
    t = _clean_tok(d.get("token") or "")
    if len(t) < 20:
        return jsonify({"error": "Токен слишком короткий — скопируй его целиком"}), 400
    try:
        with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "alor_token.txt"), "w", encoding="utf-8", newline="") as f:
            f.write(t)
    except Exception as e:
        return jsonify({"error": "Не удалось записать alor_token.txt: " + str(e)[:100]}), 500
    TOKEN_ALOR = t; HEADERS = {"Authorization": "Bearer " + t}
    TOK.update(jwt=None, ts=0, ok=False, err=None, fails=0)
    with LOCK:
        HISTC.clear(); LIVEHIST.clear(); INSTR_CACHE.clear()
    for w in (WSOK.get("app"), BARS.get("app")):
        try:
            if w: w.close()
        except Exception: pass
    get_jwt(force=True)
    return jsonify({"ok": TOK["ok"], "err": TOK["err"], "diag": TOKDIAG[-4:], "token_len": len(t)})

@app.route("/api/chart/strategy", methods=["POST"])
def chart_strategy():
    d = request.get_json(force=True)
    sym = d.get("symbol") or ACTIVE[0]
    kind = d.get("strategy", "t1")
    try: tf = int(d.get("tf", 300))
    except (TypeError, ValueError): tf = 300
    if kind == "t1": tf = 300
    if tf not in TFS: tf = 300
    fam = sym[:2]; spec = spec_get(fam)
    if not spec_ok(spec):
        return jsonify({"error": "Заполни спецификацию " + CONT_NAMES.get(fam, fam) + " на вкладке История"}), 400
    start, prev = prev_contract_exp(sym)
    if not start: start = int(time.time()) - 30 * 86400
    base = live_hist(sym, tf, start)
    with LOCK:
        m = LIVE.get(sym, {}).get(tf, {})
        tail = sorted(m.values(), key=lambda c: c["time"]) if m else []
    cs = dedupe_sort(list(base) + tail) if tail else list(base)
    cs = [c for c in cs if c["time"] >= start]
    P = d.get("p", {}) or {}; M = d.get("money", {}) or {}
    def f(k, dv):
        try: return float(P.get(k, dv))
        except (TypeError, ValueError): return dv
    tick = float(spec["tick"])
    out = {"symbol": sym, "tf": tf, "start": start, "prev": prev, "bars": len(cs), "kind": kind,
           "trades": [], "signals": [], "tests": [], "stats": None, "money": None}
    if not cs:
        out["error"] = "нет баров с " + datetime.fromtimestamp(start, MSK).strftime("%d.%m.%Y")
        return jsonify(out)
    if kind == "t1":
        sig = detect_t1_new(cs, f("vol_mult", 1.2), f("outstanding", 1.5), int(f("wait_bars", 3)),
                            f("limit_frac", 0.25), f("stop_buf", 2), int(f("nsess", 5)), tick)
        p = {"wait_bars": int(f("wait_bars", 3)), "limit_frac": f("limit_frac", 0.25),
             "stop_buf": f("stop_buf", 2), "t1_r": f("t1_r", 2.0), "t2_r": f("t2_r", 4.0),
             "t1_frac": f("t1_frac", 0.5), "limit_wait": int(f("limit_wait", 24)),
             "sess_end": P.get("sess_end", "01:45"), "close_before": f("close_before", 1.0)}
        res = backtest_new(cs, spec, sig, M, p)
        out["trades"] = res["trades"]; out["stats"] = stats_of(res["trades"]); out["money"] = res["money"]
    elif kind == "t2":
        if tf not in (3600, 86400):
            out["error"] = "Тест2 считается на 1ч или 1д — переключи ТФ"; return jsonify(out)
        sig = detect_t2(cs, f("narrow", 0.5), f("wide", 3.0), f("vmult", 1.0), int(f("nsess", 5)),
                        f("closepos", 0.6), f("outstanding", 1.5), f("skip_min", 60),
                        bool(P.get("mid_bar", True)), f("narrow_vol", 1.0), tick)
        res = backtest_t2(cs, sig, spec, int(f("ema_period", 50)), f("entry_frac", 0.25),
                          f("stop_buf", 0.0), f("be_hours", 4.0), int(f("wait_bars", 12)), f("t1_frac", 0.5), M)
        out["signals"] = sig; out["tests"] = detect_tests(cs, sig, 12)
        out["trades"] = res["trades"]; out["stats"] = stats_of(res["trades"]); out["money"] = res["money"]
    else:
        out["signals"] = detect_surge(cs, f("surge_mult", 2.0), 1.0, f("closepos", 0.6), f("skip_min", 60), 12, tick)
    out["last_time"] = cs[-1]["time"]
    return jsonify(out)

@app.route("/api/version")
def api_version(): return jsonify({"version": VERSION, "active": ACTIVE})

@app.route("/api/health")
def api_health():
    h = APP_HTML
    return jsonify({"version": VERSION, "html_len": len(h), "html_ok": h.rstrip().endswith("</html>"),
                    "db": DB_PATH, "active": ACTIVE, "hist_ready": HIST["ready"]})

@app.route("/api/meta")
def meta():
    return jsonify({"symbols": ACTIVE, "tf_names": TF_NAMES, "agg_tfs": AGG_TFS,
                    "money": DEF_MONEY, "filters": DEF_FILT, "version": VERSION,
                    "session": {"open": "09:00", "close": "01:45"},
                    "families": [{"fam": s["fam"], "name": s["name"]} for s in SPEC_SEED]})

@app.route("/api/diag")
def api_diag():
    out = {"version": VERSION, "active": ACTIVE, "focus": dict(FOCUS)}
    h = {"ready": HIST["ready"], "adjust": bool(HIST.get("adj", True)), "error": HIST["error"], "fam": HIST["fam"]}
    if HIST["ready"] and HIST["data"]:
        cs = HIST["data"]["candles"]
        h["bars"] = len(cs); h["contracts"] = HIST["data"]["contracts"]
        if cs:
            h["last"] = {"msk": datetime.fromtimestamp(cs[-1]["time"], MSK).strftime("%d.%m.%y %H:%M"), "close": cs[-1]["close"]}
    out["history"] = h
    try:
        s = FOCUS["symbol"]; tf = FOCUS["tf"]; lc = live_candles(s, tf)
        out["live"] = {"symbol": s, "tf": tf, "bars": len(lc),
                       "last": {"msk": datetime.fromtimestamp(lc[-1]["time"], MSK).strftime("%d.%m.%y %H:%M"), "close": lc[-1]["close"]} if lc else None}
    except Exception as e:
        out["live"] = {"error": str(e)[:160]}
    out["bars_ws"] = {"ok": BARS["ok"], "msgs": BARS["n"], "err": BARS["err"]}
    out["delta"] = dict(DSTAT)
    return jsonify(out)

@app.route("/api/focus", methods=["POST"])
def focus():
    d = request.get_json(force=True)
    if d.get("symbol") in ACTIVE: FOCUS["symbol"] = d["symbol"]
    try:
        tf = int(d.get("tf"))
        if tf in TFS: FOCUS["tf"] = tf
    except (TypeError, ValueError): pass
    bars_resub(); return jsonify({"ok": True})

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
    out = {}
    try:
        c = get_db()
        rows = c.execute("SELECT time,delta FROM delta_bars WHERE symbol=? AND tf=? ORDER BY time DESC LIMIT 8000", (s, tf)).fetchall(); c.close()
        for r in rows: out[int(r["time"])] = float(r["delta"])
    except Exception: pass
    with LOCK:
        for t, v in DELTA.get(s, {}).get("buckets", {}).get(tf, {}).items(): out[t] = v
    return jsonify([{"time": k, "delta": v} for k, v in sorted(out.items())[-8000:]])

@app.route("/api/delta/stats")
def delta_stats():
    s = request.args.get("symbol", FOCUS["symbol"])
    try: tf = int(request.args.get("tf", FOCUS["tf"]))
    except ValueError: tf = FOCUS["tf"]
    now = int(time.time()); day = sess_stamp(now)
    cnt = 0; tot = 0.0; alln = 0
    try:
        c = get_db()
        r = c.execute("SELECT COUNT(*) n, SUM(delta) s FROM delta_bars WHERE symbol=? AND tf=? AND time>=?", (s, tf, day)).fetchone()
        cnt = r["n"] or 0; tot = float(r["s"] or 0)
        r2 = c.execute("SELECT COUNT(*) n FROM delta_bars WHERE symbol=? AND tf=?", (s, tf)).fetchone()
        alln = r2["n"] or 0; c.close()
    except Exception: pass
    with LOCK:
        mem = DELTA.get(s, {}).get("buckets", {}).get(tf, {})
        mt = sum(1 for t in mem if t >= day); ms = sum(v for t, v in mem.items() if t >= day)
        n = DELTA.get(s, {}).get("n", 0)
    return jsonify({"symbol": s, "tf": tf, "day_start": day,
                    "today": {"bars": max(cnt, mt), "delta": (ms if mt else tot)},
                    "total": {"bars": alln},
                    "tape": {"connected": WSOK["connected"], "trades": n, "last_trade": WSOK["last_trade"],
                             "rejected": WSOK["rejected"], "errors": WSOK["errors"][-3:], "http": WSOK["http"]}})

@app.route("/api/status")
def status():
    with LOCK: n = DELTA.get(FOCUS["symbol"], {}).get("n", 0)
    return jsonify({"ws": WSOK["connected"], "trades": n, "bars": {"ok": BARS["ok"], "n": BARS["n"], "err": BARS["err"]},
                    "delta": {"flushed": DSTAT["flushed"], "last": DSTAT["last"], "paused": DELTA_CTL["paused"], "restored": DSTAT["restored"]}})

@app.route("/api/delta/ctl", methods=["POST"])
def delta_ctl():
    d = request.get_json(force=True)
    if "paused" in d: DELTA_CTL["paused"] = bool(d["paused"])
    return jsonify({"ok": True})

@app.route("/api/delta/flush", methods=["POST"])
def delta_flush_api(): return jsonify({"ok": True, "written": delta_flush()})

@app.route("/api/delta/export")
def delta_export():
    s = request.args.get("symbol", FOCUS["symbol"])
    try: tf = int(request.args.get("tf", FOCUS["tf"]))
    except Exception: tf = FOCUS["tf"]
    delta_flush()
    c = get_db(); rows = c.execute("SELECT time,delta FROM delta_bars WHERE symbol=? AND tf=? ORDER BY time", (s, tf)).fetchall(); c.close()
    lines = ["time_utc,time_msk,delta"]
    for r in rows:
        t = int(r["time"])
        lines.append("%s,%s,%s" % (datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                                   datetime.fromtimestamp(t, MSK).strftime("%Y-%m-%d %H:%M:%S"), r["delta"]))
    return Response("\ufeff" + "\n".join(lines), mimetype="text/csv",
                    headers={"Content-Disposition": "attachment; filename=delta_%s_%s.csv" % (s, tf)})

@app.route("/api/history/data")
def history_data():
    force = request.args.get("force") == "1"
    want = request.args.get("adjust", "1") == "1"
    fam = request.args.get("fam", "RI")
    if fam not in CONT_NAMES: fam = "RI"
    if force or HIST["fam"] != fam:
        HIST["ready"] = False; HIST["data"] = None; HIST["error"] = None; HIST_ADJ["on"] = want
    ensure_hist(force, fam)
    if not HIST["ready"] or HIST["fam"] != fam:
        return jsonify({"ready": False, "running": HIST["running"], "done": HIST["done"], "total": HIST["total"],
                        "log": HIST["log"][-5:], "error": HIST["error"], "fam": fam})
    if HIST.get("adj", True) != want:
        try:
            a, b = hist_range(); s = build_series(fam, a, b, want)
            if s["candles"]: HIST["data"] = s; HIST["adj"] = want; HIST_ADJ["on"] = want
        except Exception as e:
            HIST["error"] = str(e)[:160]
    d = HIST["data"]
    return jsonify({"ready": True, "candles": d["candles"], "rolls": d["rolls"], "contracts": d["contracts"],
                    "adjust": bool(HIST.get("adj", True)), "fam": fam,
                    "from": datetime.fromtimestamp(hist_range()[0], MSK).strftime("%d.%m.%Y"),
                    "to": datetime.fromtimestamp(hist_range()[1], MSK).strftime("%d.%m.%Y")})

@app.route("/api/history/run", methods=["POST"])
def history_run():
    if not HIST["ready"] or not HIST["data"]: return jsonify({"error": "история ещё не загружена"}), 400
    d = request.get_json(force=True)
    fam = d.get("fam", HIST["fam"]); spec = spec_get(fam)
    if not spec_ok(spec): return jsonify({"error": "Заполни спецификацию " + CONT_NAMES.get(fam, fam)}), 400
    M = dict(DEF_MONEY); M.update(d.get("money", {}))
    F = dict(DEF_FILT); fr = d.get("filters", {})
    if "max_stop" in fr: F["max_stop"] = fr["max_stop"]
    F["ex_days"] = parse_int_list(fr.get("ex_days", F["ex_days"]), DEF_FILT["ex_days"])
    F["ex_hours"] = parse_int_list(fr.get("ex_hours", F["ex_hours"]), DEF_FILT["ex_hours"])
    sp = d.get("t1", {}) or {}
    def f(k, dv):
        try: return float(sp.get(k, dv))
        except (TypeError, ValueError): return dv
    if d.get("mode", "new") == "old":
        res = backtest(HIST["data"]["candles"], dict(P0), spec, M, F, bool(d.get("honest", False)))
    else:
        tick = float(spec["tick"])
        sig = detect_t1_new(HIST["data"]["candles"], f("vol_mult", 1.2), f("outstanding", 1.5),
                            int(f("wait_bars", 3)), f("limit_frac", 0.25), f("stop_buf", 2), int(f("nsess", 5)), tick)
        p = {"wait_bars": int(f("wait_bars", 3)), "limit_frac": f("limit_frac", 0.25),
             "stop_buf": f("stop_buf", 2), "t1_r": f("t1_r", 2.0), "t2_r": f("t2_r", 4.0),
             "t1_frac": f("t1_frac", 0.5), "limit_wait": int(f("limit_wait", 24)),
             "sess_end": sp.get("sess_end", "01:45"), "close_before": f("close_before", 1.0)}
        res = backtest_new(HIST["data"]["candles"], spec, sig, M, p)
    return jsonify({"trades": res["trades"], "stats": stats_of(res["trades"]), "money": res["money"]})

def _t2_args(d):
    def f(k, dv):
        try: return float(d.get(k, dv))
        except (TypeError, ValueError): return dv
    return {"narrow": f("narrow", 0.5), "wide": f("wide", 3.0), "vmult": f("vmult", 1.0),
            "nsess": max(1, int(f("sessions", 5))), "closepos": f("closepos", 0.6),
            "outstanding": f("outstanding", 1.5), "skip_min": f("skip_min", 60),
            "mid_bar": bool(d.get("mid_bar", True)), "narrow_vol": f("narrow_vol", 1.0)}

@app.route("/api/test2/run", methods=["POST"])
def test2_run():
    if not HIST["ready"] or not HIST["data"]: return jsonify({"error": "история ещё не загружена"}), 400
    d = request.get_json(force=True)
    fam = d.get("fam", HIST["fam"]); spec = spec_get(fam)
    if not spec_ok(spec): return jsonify({"error": "Заполни спецификацию " + CONT_NAMES.get(fam, fam)}), 400
    try: tf = int(d.get("tf", 3600))
    except (TypeError, ValueError): tf = 3600
    if tf not in (3600, 86400): tf = 3600
    a = _t2_args(d)
    def f(k, dv):
        try: return float(d.get(k, dv))
        except (TypeError, ValueError): return dv
    cs = agg(HIST["data"]["candles"], tf)
    sig = detect_t2(cs, a["narrow"], a["wide"], a["vmult"], a["nsess"], a["closepos"],
                    a["outstanding"], a["skip_min"], a["mid_bar"], a["narrow_vol"], float(spec["tick"]))
    try: mt = max(1, int(d.get("max_tests", 12)))
    except (TypeError, ValueError): mt = 12
    res = backtest_t2(cs, sig, spec, int(f("ema_period", 50)), f("entry_frac", 0.25), f("stop_buf", 0.0),
                      f("be_hours", 4.0), int(f("wait_bars", 12)), f("t1_frac", 0.5), d.get("money") or {})
    return jsonify({"signals": sig, "tests": detect_tests(cs, sig, mt), "trades": res["trades"],
                    "stats": stats_of(res["trades"]), "money": res["money"], "tf": tf, "bars": len(cs)})

@app.route("/api/surge/run", methods=["POST"])
def surge_run():
    if not HIST["ready"] or not HIST["data"]: return jsonify({"error": "история ещё не загружена"}), 400
    d = request.get_json(force=True)
    fam = d.get("fam", HIST["fam"]); spec = spec_get(fam); tick = float(spec["tick"]) if spec_ok(spec) else 10
    try: tf = int(d.get("tf", 3600))
    except (TypeError, ValueError): tf = 3600
    if tf not in TFS: tf = 3600
    try:
        vm = float(d.get("surge_mult", 2.0)); sk = float(d.get("skip_min", 60)); cp = float(d.get("closepos", 0.6))
    except (TypeError, ValueError):
        vm, sk, cp = 2.0, 60, 0.6
    cs = agg(HIST["data"]["candles"], tf)
    return jsonify({"signals": detect_surge(cs, vm, 1.0, cp, sk, 12, tick), "tf": tf, "bars": len(cs)})

@app.route("/api/trades")
def trades_get():
    c = get_db(); rows = c.execute("SELECT * FROM trades ORDER BY id DESC").fetchall(); c.close()
    return jsonify([dict(r) for r in rows])

@app.route("/api/trades/clear", methods=["POST"])
def trades_clear():
    c = get_db(); c.execute("DELETE FROM trades"); c.commit(); c.close(); return jsonify({"ok": True})

@app.route("/api/trades/<int:tid>", methods=["DELETE"])
def trades_del(tid):
    c = get_db(); c.execute("DELETE FROM trades WHERE id=?", (tid,)); c.commit(); c.close(); return jsonify({"ok": True})

APP_HTML = r"""<!DOCTYPE html>
<html lang="ru"><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>MOEX Terminal</title>
<style>
:root{--ink:#080c12;--chrome2:#121b27;--chrome3:#1b2735;--line:#2a3a4f;--paper:#fff;--surface:#f5f8fb;--sunken:#e9eff6;--edge:#ccd6e2;--grid:#eceff4;--muted:#54637a;--blue:#2f81f7;--green:#3fb950;--red:#f85149;--amber:#d29922;--violet:#a371f7;--teal:#2dd4bf;--magenta:#ec4899;--up:#1a7f37;--dn:#cf222e;--ok-bg:#e7f7ec;--bad-bg:#fdeceb;--warn-bg:#fdf5e4;--info-bg:#e7f0fe;}
*{box-sizing:border-box}html,body{height:100%}
body{margin:0;background:var(--paper);color:var(--ink);font:13px/1.45 "Segoe UI",Arial,sans-serif}
::-webkit-scrollbar{width:12px;height:12px}
::-webkit-scrollbar-track{background:var(--sunken);border-left:1px solid var(--edge)}
::-webkit-scrollbar-thumb{background:linear-gradient(180deg,var(--blue),var(--violet));border:2px solid var(--sunken);border-radius:8px}
::-webkit-scrollbar-thumb:hover{background:linear-gradient(180deg,var(--teal),var(--green))}
nav{position:sticky;top:0;z-index:80;display:flex;gap:6px;align-items:center;padding:9px 12px;background:linear-gradient(100deg,#060a10,#122032 46%,#08111c);border-bottom:1px solid #000}
nav .brand{color:#fff;font-weight:800;letter-spacing:.7px;margin-right:12px;white-space:nowrap;font-size:14px}
nav .brand em{color:var(--green);font-style:normal}
nav button{background:var(--chrome2);color:#e7eef7;border:1px solid var(--line);border-radius:6px;padding:6px 15px;font-size:13px;cursor:pointer;transition:.16s}
nav button:hover{background:var(--chrome3);border-color:var(--blue)}
nav button.active{background:linear-gradient(135deg,var(--green),var(--teal));border-color:var(--green);color:#04140a;font-weight:800}
nav .sp{flex:1}nav .st{font-size:11.5px;color:#8fb8d8;font-variant-numeric:tabular-nums;white-space:nowrap}nav .st.bad{color:#ff9d9d}
#err{display:none;position:sticky;top:47px;z-index:79;background:var(--bad-bg);color:#8a1414;border-bottom:2px solid var(--red);padding:8px 12px;font:12px/1.5 Consolas,monospace;white-space:pre-wrap}
.wrap{padding:13px;max-width:1560px;margin:0 auto}
.card{background:var(--paper);border:1px solid var(--edge);border-radius:10px;padding:13px;margin-bottom:13px;box-shadow:0 1px 3px rgba(8,18,32,.07)}
.card h3{margin:0 0 10px;font-size:14px;border-left:3px solid var(--green);padding-left:9px;display:flex;gap:8px;align-items:center;flex-wrap:wrap}
.tag{font-size:11px;font-weight:700;color:var(--muted);background:var(--surface);border:1px solid var(--edge);border-radius:11px;padding:1px 9px}
.grow{flex:1}.note{font-size:11px;color:var(--muted);line-height:1.55}
.pill{display:inline-block;padding:2px 10px;border-radius:11px;font-size:11px;font-weight:800}
.pill.on{background:var(--ok-bg);color:#12602a;border:1px solid var(--up)}.pill.off{background:var(--bad-bg);color:#8a1414;border:1px solid var(--dn)}
button.ghost{background:#fff;color:var(--ink);border:1px solid var(--edge);border-radius:6px;padding:5px 11px;font-size:12px;cursor:pointer;transition:.16s}
button.ghost:hover{border-color:var(--blue);color:var(--blue);background:var(--info-bg)}
button.ghost.on{background:linear-gradient(135deg,var(--green),var(--teal));border-color:var(--green);color:#04140a;font-weight:800}
button.mini{padding:4px 9px;font-size:11px}
button.danger{background:#fff;color:var(--dn);border:1px solid var(--dn);border-radius:6px;padding:4px 9px;font-size:11px;cursor:pointer}
.toolbar{display:flex;flex-wrap:wrap;gap:8px;align-items:center;padding:9px 10px;margin-bottom:9px;background:linear-gradient(120deg,#070c13,#152234 46%,#0b1522);border:1px solid #223347;border-radius:10px}
.tg{display:flex;flex-wrap:wrap;gap:6px;align-items:center;padding:5px 9px;background:rgba(255,255,255,.045);border:1px solid #2f4257;border-radius:9px}
.tl{font-size:10px;color:#8ba7c4;text-transform:uppercase;letter-spacing:.5px;font-weight:800}
.toolbar select,.toolbar input[type=number]{background:#0a1119;color:#e8f1fa;border:1px solid #38495f;border-radius:6px;padding:3px 6px;font-size:11.5px}
.toolbar input[type=number]{width:62px}
.toolbar input[type=color]{width:26px;height:22px;padding:0;border:1px solid #38495f;border-radius:6px;background:#0a1119;cursor:pointer}
.toolbar input[type=range]{width:74px;accent-color:var(--teal);background:none;border:none;padding:0}
.tb{background:#1a2431;color:#dce8f5;border:1px solid #3b4f6b;border-radius:6px;padding:4px 10px;font-size:11.5px;cursor:pointer;transition:.16s}
.tb:hover{background:#24354c;border-color:var(--teal);color:#fff}
.tb.on{background:linear-gradient(135deg,var(--green),var(--teal));border-color:var(--green);color:#04140a;font-weight:800}
.tt{width:29px;height:26px;background:#1a2431;color:#dce8f5;border:1px solid #3b4f6b;border-radius:6px;cursor:pointer;font-size:13px;line-height:1}
.tt.on{background:linear-gradient(135deg,var(--blue),var(--violet));border-color:var(--blue);color:#fff}
.tc{display:flex;gap:4px;align-items:center;font-size:11.5px;color:#c6d5e4;cursor:pointer}.tc input{accent-color:var(--teal);margin:0}
.tinfo{font-size:11px;color:#89a5c0;max-width:430px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.indrow{display:flex;gap:4px;align-items:center;background:#0a1119;border:1px solid #38495f;border-radius:7px;padding:2px 5px}
.indrow input[type=number]{width:50px}.indrow input[type=checkbox]{accent-color:var(--violet);margin:0}
.indx{background:#2a1620;border:1px solid #5a2b3b;color:#ff9d9d;border-radius:5px;width:20px;height:20px;cursor:pointer;font-size:11px;line-height:1}
.stage{position:relative;background:#fff;border:1px solid var(--edge);border-radius:9px;overflow:hidden}
#chart{width:100%;height:calc(100vh - 300px);min-height:360px}#hchart{width:100%;height:62vh;min-height:400px}
.ov{position:absolute;inset:0;width:100%;height:100%;z-index:12;pointer-events:none}
.crosshair{position:absolute;inset:0;width:100%;height:100%;pointer-events:none;z-index:11}
.fs{position:absolute;right:9px;bottom:9px;z-index:22;width:34px;height:34px;border-radius:9px;background:linear-gradient(150deg,#1b2735,#070c13);color:#eaf2fb;border:1px solid #3b4f6b;cursor:pointer;font-size:15px;display:flex;align-items:center;justify-content:center}
.fs:hover{border-color:var(--teal);color:var(--teal)}
.axz{position:absolute;z-index:14;background:transparent}.axz:hover{background:rgba(45,212,191,.12)}
.axz.x{left:8px;right:80px;bottom:0;height:30px;cursor:ew-resize}.axz.y{right:0;width:80px;top:26px;bottom:30px;cursor:ns-resize}
.badge{position:absolute;pointer-events:none;z-index:16;background:#070c13;color:#fff;font-size:11px;padding:2px 6px;border-radius:4px;display:none;font-variant-numeric:tabular-nums}
.panel:fullscreen,.panel.max{background:#fff;padding:10px;display:flex;flex-direction:column}
.panel:fullscreen .stage,.panel.max .stage{flex:1}
.panel:fullscreen #chart,.panel.max #chart,.panel:fullscreen #hchart,.panel.max #hchart{height:100%!important}
.panel.max{position:fixed!important;inset:0!important;z-index:300;margin:0!important}body.noscroll{overflow:hidden}
.row{display:flex;flex-wrap:wrap;gap:10px;align-items:center}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:9px;margin-top:9px}
.grid label{display:flex;flex-direction:column;gap:3px;font-size:11.5px;color:var(--muted)}
.grid input,.grid select{background:#fff;color:var(--ink);border:1px solid var(--edge);border-radius:6px;padding:4px 7px;font-size:12px}
.grid label.chk{flex-direction:row;align-items:center;gap:6px;color:var(--ink)}.grid input[type=checkbox]{accent-color:var(--green)}
.stats{display:flex;flex-wrap:wrap;gap:10px}
.stats span{background:var(--surface);border:1px solid var(--edge);border-radius:8px;padding:6px 11px;font-size:11px;color:var(--muted)}
.stats b{display:block;font-size:15px;color:var(--ink);margin-top:2px;font-variant-numeric:tabular-nums}
.win{color:var(--up);font-weight:800}.loss{color:var(--dn);font-weight:800}
.box{border:1px dashed var(--edge);border-radius:8px;padding:10px;margin-top:10px;background:var(--surface);font-size:12px;color:var(--muted);white-space:pre-wrap}
.box.ok{border-color:var(--up);background:var(--ok-bg);color:#12602a}.box.err{border-color:var(--dn);background:var(--bad-bg);color:#8a1414}.box.warn{border-color:var(--amber);background:var(--warn-bg);color:#7a5106}
.prog{height:8px;background:var(--sunken);border:1px solid var(--edge);border-radius:5px;overflow:hidden;margin-top:9px}
.prog i{display:block;height:100%;width:0;background:linear-gradient(90deg,var(--green),var(--blue),var(--violet),var(--magenta));transition:width .3s}
.scroll{max-height:340px;overflow:auto;border:1px solid var(--edge);border-radius:9px}
table{width:100%;border-collapse:collapse;font-size:12px;font-variant-numeric:tabular-nums}
th,td{padding:6px 7px;border-bottom:1px solid var(--grid);text-align:right;white-space:nowrap}th:first-child,td:first-child{text-align:left}
th{color:var(--muted);font-weight:800;background:var(--surface);position:sticky;top:0;z-index:2}
tbody.trs tr{cursor:pointer}tbody.trs tr:hover{background:var(--info-bg)}tbody.trs tr.sel{background:var(--ok-bg);box-shadow:inset 3px 0 0 var(--green)}
.lv td i{display:inline-block;width:9px;height:9px;border-radius:2px;margin-right:7px;vertical-align:middle}.lv tr.off td{color:#9aa5b1}
.eq{width:100%;height:180px}
.empty{padding:34px 16px;text-align:center;color:var(--muted)}.empty b{display:block;color:var(--ink);font-size:14px;margin-bottom:5px}
.toast{position:fixed;left:50%;bottom:24px;transform:translate(-50%,14px);z-index:400;background:linear-gradient(135deg,#070c13,#1b2735);color:#eaf3ff;border:1px solid var(--blue);padding:9px 17px;border-radius:10px;font-size:12.5px;opacity:0;pointer-events:none;transition:.2s}
.toast.on{opacity:1;transform:translate(-50%,0)}
.legend{display:flex;gap:13px;flex-wrap:wrap;font-size:11px;color:var(--muted);margin-top:8px}.legend span{display:flex;gap:5px;align-items:center}.sw{width:10px;height:10px;border-radius:2px;display:inline-block}
.specTbl input{width:88px;background:#fff;color:var(--ink);border:1px solid var(--edge);border-radius:6px;padding:4px 6px;font-size:12px;text-align:right}
.specTbl td{padding:5px 7px}.specTbl tr.cur{background:var(--info-bg);box-shadow:inset 3px 0 0 var(--blue)}
.col-h{cursor:pointer;user-select:none}
.col-chev{margin-left:8px;width:24px;height:24px;flex:0 0 auto;border-radius:7px;border:1px solid var(--edge);background:linear-gradient(150deg,#fff,#e9eff6);color:var(--muted);display:inline-flex;align-items:center;justify-content:center;font-size:11px;transition:transform .24s}
.col-card.is-col .col-chev{transform:rotate(-90deg)}
.col-wrap{display:grid;grid-template-rows:1fr;transition:grid-template-rows .3s}
.col-card.is-col .col-wrap{grid-template-rows:0fr}
.col-in{min-height:0;overflow:hidden}.col-card.is-col .col-in{visibility:hidden;transition:visibility 0s .3s}
.col-sum{display:none;flex-wrap:wrap;gap:7px;margin:2px 0 4px;padding:7px 9px;border:1px solid var(--edge);border-radius:9px;background:linear-gradient(120deg,var(--surface),var(--sunken))}
.col-card.is-col .col-sum{display:flex}
.col-sum span{display:flex;gap:5px;align-items:baseline;font-size:11px;color:var(--muted);background:#fff;border:1px solid var(--edge);border-radius:20px;padding:3px 10px}
.col-sum b{color:var(--ink);font-size:12px}
.col-hint{font-size:10px;color:var(--muted);text-transform:uppercase;font-weight:800}
@media(max-width:900px){#chart{height:calc(100vh - 340px)}#hchart{height:52vh;min-height:320px}.tinfo{max-width:170px}.stats span{flex:1 1 44%}}
</style></head><body>
<nav><span class="brand">MOEX <em>TERMINAL</em></span>
<button id="navChart" class="active">График</button><button id="navHist">История</button><button id="navJournal">Сделки</button>
<span class="sp"></span><button id="snd">🔔 Звук вкл</button><span class="st" id="boot">загрузка…</span><span class="st" id="ws">WS: …</span></nav>
<div id="err"></div>

<div id="viewChart"><div class="wrap">
<div class="panel" id="panelLive"><div class="toolbar" id="tbLive"></div>
<div class="stage" id="stageLive"><div id="chart"></div><svg class="ov" id="ovLive"></svg><svg class="crosshair" id="crLive"></svg>
<div class="badge" id="bpLive"></div><div class="badge" id="btLive"></div><div class="axz x" id="axLiveX"></div><div class="axz y" id="axLiveY"></div><button class="fs" id="fsLive">⛶</button></div></div>

<div class="card" style="margin-top:13px"><h3>Результаты стратегии <span class="tag" id="resTagL">не применена</span><span class="grow"></span><button class="ghost mini" id="csvBtnL">⬇ CSV</button></h3>
<div class="box" id="runStatusL">Выбери стратегию в панели графика и нажми «Применить». Тест1 считается на 5м с экспирации предыдущего контракта.</div>
<div class="stats" id="moneyStatsL" style="margin-top:11px"></div><div class="stats" id="rStatsL" style="margin-top:9px"></div>
<div id="hEqRL" class="eq" style="margin-top:11px"></div><div id="hEqL" class="eq" style="margin-top:9px"></div>
<div class="scroll" style="margin-top:11px"><table><thead><tr><th>#</th><th>Вход</th><th>Напр.</th><th>Цена</th><th>Стоп</th><th>Т1</th><th>Т2</th><th>Выход</th><th>Шагов</th><th>Контр.</th><th>₽</th><th>R</th></tr></thead><tbody id="tbodyL" class="trs"></tbody></table></div></div>

<div class="card" id="inspCardL" style="display:none"><h3>Разбор сделки <span class="tag" id="inspHeadL">—</span><span class="grow"></span><button class="ghost mini" id="inspPrevL">◀</button><button class="ghost mini" id="inspNextL">▶</button></h3>
<div class="scroll" style="max-height:250px"><table class="lv" id="lvTableL"></table></div><div class="stats" id="inspChipsL" style="margin-top:11px"></div></div>

<div class="card"><h3>Дельта · накопление <span class="tag" id="dTag">—</span><span class="pill off" id="dPill">…</span><span class="pill off" id="dTape">лента: …</span><span class="grow"></span><span class="note" id="dLast">—</span></h3>
<div class="row"><label class="tc" style="color:var(--muted)"><input type="checkbox" id="dPause"> пауза</label><button class="ghost mini" id="dFlush">↓ Сбросить на диск</button><button class="ghost mini" id="dExport">⬇ CSV дельты</button></div>
<div class="stats" id="dStats" style="margin-top:10px"></div></div>

<div class="card"><h3>Токен <span class="pill off" id="tokPill">проверка…</span><span class="grow"></span><button class="ghost mini" id="tokCheckBtn">↻ Проверить</button><button class="ghost mini" id="tokDiagBtn">Диагностика</button></h3>
<div class="note" id="tokMsg">—</div>
<div class="row" style="margin-top:9px"><input type="password" id="tokInput" placeholder="вставь новый refresh-токен" style="flex:1;min-width:260px;background:#fff;color:#000;border:1px solid var(--edge);border-radius:6px;padding:6px 9px;font-size:12px"><button class="ghost mini" id="tokSave">Сохранить и переподключить</button></div>
<pre id="tokDiagBox" style="display:none;margin-top:9px;max-height:300px;overflow:auto;padding:9px;background:#0a1119;color:#cfe3f7;border:1px solid var(--line);border-radius:8px;font:11px/1.5 Consolas,monospace;white-space:pre-wrap"></pre></div>
</div></div>

<div id="viewHist" style="display:none"><div class="wrap">
<div class="card"><h3>Инструмент и спецификация <span class="tag" id="specTag">—</span><span class="grow"></span>
<select id="famSel" style="background:#fff;color:#000;border:1px solid var(--edge);border-radius:6px;padding:5px 9px;font-size:13px"></select><button class="ghost mini" id="specSync">⟳ Взять из API</button><button class="ghost mini" id="specRaw">Поля API</button></h3>
<div class="note" style="margin-bottom:8px">Прибыль считается шагами: (выход − вход) ÷ шаг цены × стоимость шага. Все цены кратны шагу. Сессия 09:00 — 01:45 МСК, дневной бар строится по сессии.</div>
<div class="scroll" style="max-height:300px"><table class="specTbl" id="specTbl"><thead><tr><th>Инструмент</th><th>Контракт</th><th>Шаг цены</th><th>Стоимость шага, ₽</th><th>ГО за контракт, ₽</th><th>Источник</th></tr></thead><tbody></tbody></table></div>
<div class="note" id="specInfo" style="margin-top:9px;padding:8px 10px;background:var(--surface);border:1px solid var(--edge);border-radius:8px"></div>
<pre id="specRawBox" style="display:none;margin-top:9px;max-height:260px;overflow:auto;padding:9px;background:#0a1119;color:#cfe3f7;border:1px solid var(--line);border-radius:8px;font:11px/1.5 Consolas,monospace;white-space:pre-wrap"></pre></div>

<div class="card"><h3>Стратегии <span class="tag" id="applied">ничего не применено</span><span class="grow"></span><span class="note">автозапуска нет</span></h3>
<div class="row">
<div class="tg" style="background:var(--surface);border-color:var(--edge)"><span style="font-size:12.5px;font-weight:800;color:var(--ink)">Тест1 · бар неправоты · 5м</span><button class="ghost mini" id="btnT1">Применить Тест1</button><span class="note" id="stT1">не применена</span></div>
<div class="tg" style="background:var(--surface);border-color:var(--edge)"><span style="font-size:12.5px;font-weight:800;color:var(--ink)">Тест2 · перебой узкого бара</span><button class="ghost mini" id="btnT2">Применить Тест2</button><span class="note" id="stT2">не применена</span></div>
<div class="tg" style="background:var(--surface);border-color:var(--edge)"><span style="font-size:12.5px;font-weight:800;color:var(--ink)">Перебой объёма</span><button class="ghost mini" id="btnSurge">Применить перебой</button><span class="note" id="stSurge">не применён</span></div></div>
<div class="grid">
<label class="chk"><input type="checkbox" id="t1New" checked> Тест1: новая логика</label>
<label>Объём неправоты × среднего<input type="number" id="t1Vol" step="0.1" min="0.5" max="5" value="1.2"></label>
<label>Выдающийся объём ×<input type="number" id="t1Out" step="0.1" min="1" max="6" value="1.5"></label>
<label>Ждать пробой, баров<input type="number" id="t1Wait" step="1" min="1" max="12" value="3"></label>
<label>Лимитка, доля диапазона<input type="number" id="t1Frac" step="0.05" min="0.05" max="0.9" value="0.25"></label>
<label>Стоп, шагов за экстремум<input type="number" id="t1Buf" step="1" min="0" max="20" value="2"></label>
<label>Тейк 1, R<input type="number" id="t1R1" step="0.5" min="0.5" max="10" value="2"></label>
<label>Тейк 2, R<input type="number" id="t1R2" step="0.5" min="1" max="20" value="4"></label>
<label>Первая часть, доля<input type="number" id="t1Part" step="0.05" min="0.1" max="0.9" value="0.5"></label>
<label>Жизнь лимитки, баров<input type="number" id="t1Life" step="1" min="1" max="200" value="24"></label>
<label>Конец сессии, МСК<input type="text" id="t1End" value="01:45"></label>
<label>Закрыть за, часов до конца<input type="number" id="t1Close" step="0.5" min="0" max="6" value="1"></label>
<label>Узкий бар ≤ доли среднего<input type="number" id="pNarrow" step="0.05" min="0.05" max="1" value="0.5"></label>
<label>Перебой × шире<input type="number" id="pWide" step="0.5" min="1" max="12" value="3"></label>
<label>Объём × среднего<input type="number" id="pVmult" step="0.1" min="0.1" max="10" value="1"></label>
<label>Сессий<input type="number" id="pSess" step="1" min="1" max="20" value="5"></label>
<label>Закрытие в зоне<input type="number" id="pPos" step="0.05" min="0.5" max="0.95" value="0.6"></label>
<label>Выдающийся объём ×<input type="number" id="pOut" step="0.1" min="1" max="6" value="1.5"></label>
<label>Пропуск от открытия, мин<input type="number" id="pSkip" step="5" min="0" max="240" value="60"></label>
<label>Малый объём узкого ≤×<input type="number" id="pNvol" step="0.1" min="0.2" max="2" value="1"></label>
<label>Меток Test на сигнал<input type="number" id="pMaxT" step="1" min="1" max="40" value="12"></label>
<label>Перебой объёма × среднего<input type="number" id="pSurge" step="0.1" min="1" max="8" value="2"></label>
<label class="chk"><input type="checkbox" id="pMid" checked> средний бар с хвостом</label>
<label>Вход: доля от low бара<input type="number" id="eFrac" step="0.05" min="0" max="0.9" value="0.25"></label>
<label>Буфер стопа, шагов<input type="number" id="eBuf" step="1" min="0" max="200" value="0"></label>
<label>EMA выхода<input type="number" id="eEma" step="5" min="10" max="400" value="50"></label>
<label>б/у через, часов<input type="number" id="eBe" step="0.5" min="0" max="72" value="4"></label>
<label>Жизнь заявки, баров<input type="number" id="eWait" step="1" min="1" max="60" value="12"></label>
<label>Первая часть, доля<input type="number" id="eT1" step="0.05" min="0.1" max="0.9" value="0.5"></label>
<label>Капитал, ₽<input type="number" id="mCap" step="10000" value="300000"></label>
<label>Риск, %<input type="number" id="mRisk" step="0.1" value="2"></label>
<label>Дни-исключения<input type="text" id="fDays" value="5,6"></label>
<label>Часы-исключения<input type="text" id="fHours" value="13,14,15"></label>
<label>Макс. стоп, шагов<input type="number" id="fStop" step="5" value="110"></label>
<label class="chk"><input type="checkbox" id="honest"> честный расчёт (старая логика)</label>
<label class="chk"><input type="checkbox" id="adjRoll" checked> склейка с коррекцией</label>
</div></div>

<div class="card"><h3 id="hTitle">История 2026 <span class="tag" id="hRange">—</span><span class="tag" id="hContracts">—</span><span class="grow"></span><button class="ghost mini" id="hReload">↻ Обновить</button></h3>
<div class="prog"><i id="hProg"></i></div><div class="box" id="hStatus">Загружаю историю…</div>
<div class="panel" id="panelHist" style="margin-top:10px"><div class="toolbar" id="tbHist"></div>
<div class="stage" id="stageHist"><div id="hchart"></div><svg class="ov" id="ovHist"></svg><svg class="crosshair" id="crHist"></svg>
<div class="badge" id="bpHist"></div><div class="badge" id="btHist"></div><div class="axz x" id="axHistX"></div><div class="axz y" id="axHistY"></div><button class="fs" id="fsHist">⛶</button>
<div class="empty" id="hEmpty"><b>Идёт загрузка</b>Первый раз история качается с брокера.</div></div></div>
<div class="legend"><span><i class="sw" style="background:#161c24"></i>бары</span><span><i class="sw" style="background:var(--violet)"></i>EMA</span><span><i class="sw" style="background:var(--up)"></i>Long</span><span><i class="sw" style="background:var(--dn)"></i>Short</span><span><i class="sw" style="background:var(--blue)"></i>вход</span><span><i class="sw" style="background:var(--red)"></i>стоп / POC</span><span><i class="sw" style="background:var(--teal)"></i>тейк 2 / VA</span><span><i class="sw" style="background:var(--amber)"></i>выход</span><span><i class="sw" style="background:#4a6b93;opacity:.45"></i>выходные</span></div></div>

<div class="card" id="inspCard" style="display:none"><h3>Разбор сделки <span class="tag" id="inspHead">—</span><span class="grow"></span><button class="ghost mini" id="inspPrev">◀</button><button class="ghost mini" id="inspNext">▶</button></h3>
<div class="scroll" style="max-height:250px"><table class="lv" id="lvTable"></table></div><div class="stats" id="inspChips" style="margin-top:11px"></div></div>

<div class="card"><h3>Результаты <span class="tag" id="resTag">—</span><button class="ghost mini" id="resT1">Тест1</button><button class="ghost mini" id="resT2">Тест2</button><span class="grow"></span><button class="ghost mini" id="csvBtn">⬇ CSV</button></h3>
<div class="box" id="runStatus">Стратегия не применена.</div>
<div class="stats" id="moneyStats" style="margin-top:11px"></div><div class="stats" id="rStats" style="margin-top:9px"></div>
<div id="hEqR" class="eq" style="margin-top:11px"></div><div id="hEq" class="eq" style="margin-top:9px"></div>
<div class="scroll" style="margin-top:11px"><table><thead><tr><th>#</th><th>Вход</th><th>Напр.</th><th>Цена</th><th>Стоп</th><th>Т1</th><th>Т2</th><th>Выход</th><th>Шагов</th><th>Контр.</th><th>₽</th><th>R</th></tr></thead><tbody id="tbody" class="trs"></tbody></table></div></div>
</div></div>

<div id="viewJournal" style="display:none"><div class="wrap"><div class="card"><h3>Журнал сделок</h3>
<div class="row"><input type="text" id="jSearch" placeholder="поиск" style="background:#fff;color:#000;border:1px solid var(--edge);border-radius:6px;padding:5px 9px;min-width:200px">
<select id="jFilter" style="background:#fff;color:#000;border:1px solid var(--edge);border-radius:6px;padding:5px 9px"><option value="all">все</option><option value="open">открытые</option><option value="closed">закрытые</option></select>
<span class="grow"></span><button class="danger" id="jClear">Очистить</button></div>
<div class="scroll" style="margin-top:10px;max-height:520px"><table><thead><tr><th>Дата</th><th>Инстр.</th><th>Напр.</th><th>Вход</th><th>Стоп</th><th>Выход</th><th>Контр.</th><th>₽</th><th>R</th><th>Статус</th><th></th></tr></thead><tbody id="jbody"></tbody></table></div></div></div></div>

<script>
"use strict";
function showErr(m){var b=document.getElementById("err");if(b){b.style.display="block";b.textContent=m;}}
window.addEventListener("error",function(e){showErr("Ошибка JS: "+e.message+" @"+e.lineno+":"+e.colno);});
var $=function(i){return document.getElementById(i);};var T=function(i,v){var e=$(i);if(e)e.textContent=v;};
var UP="#1a7f37",DN="#cf222e",INK="#161c24",BLUE="#2f81f7",GREEN="#3fb950",RED="#f85149",AMBER="#d29922",VIOLET="#a371f7",TEAL="#2dd4bf",MAGENTA="#ec4899";
var CFG={responsive:true,displayModeBar:false,scrollZoom:true,doubleClick:false};
var TFN={60:"1м",300:"5м",600:"10м",900:"15м",1800:"30м",3600:"1ч",14400:"4ч",86400:"1д"};
var MAIN_TFS=[60,300,600,1800,3600,14400,86400],HIST_TFS=[300,900,1800,3600,14400,86400];
var MAXVIEW=2400,PAD=420,SESS_CLOSE_M=105;
var SYMBOLS=[],FAMS=[],sound=true,actx=null,JROWS=[],curTab="chart",lock=false,FSEL=null;
var L={tf:300,sym:"RIH7",type:"ohlc",data:[],deltaAgg:{},view:null,viewT:null,win:null,sd:[],sl:[],sdelta:[],sidx:{},tmap:{},
       strat:null,stratKind:"t1",stratOn:false,stratSel:-1,res:null,sel:-1,_att:false,_busy:false,_bt:null,_selfR:null};
var H={tf:3600,type:"ohlc",fam:"RI",base:[],rolls:[],data:[],deltaAgg:{},view:null,viewT:null,win:null,sd:[],sl:[],sdelta:[],sidx:{},tmap:{},
       ready:false,adj:true,trades:[],stats:null,money:null,sel:-1,t2:null,tests:null,surge:null,t1res:null,t2res:null,
       applied:{t1:false,t2:false,surge:false},poll:null,_att:false,_busy:false,_bt:null,_selfR:null};
var IND={live:[{id:1,type:"EMA",period:20,color:VIOLET,on:true}],hist:[{id:2,type:"EMA",period:20,color:VIOLET,on:true}]};var SEQ=3;
var DR={live:{tool:"pan",items:[]},hist:{tool:"pan",items:[]}};var SEL={live:-1,hist:-1};
var VP={live:{armed:false,data:null,t0:null,t1:null,drag:false},hist:{armed:false,data:null,t0:null,t1:null,drag:false}};
var EDIT={live:null,hist:null};var RES={src:"t1"};var SPECS={};
var OPT={lw:2,fs:11,fill:.14,color:BLUE,series:false,vpW:.34,vpBins:90,vpOp:.6,vpSide:"left",vpVA:true,vpPOC:true,boxes:true,labels:true};
try{var _o=localStorage.getItem("opt.v54");if(_o)OPT=Object.assign(OPT,JSON.parse(_o));}catch(e){}
function saveOpt(){try{localStorage.setItem("opt.v54",JSON.stringify(OPT));}catch(e){}}
function toast(m){var e=$("tst");if(!e){e=document.createElement("div");e.id="tst";e.className="toast";document.body.appendChild(e);}e.textContent=m;e.classList.add("on");clearTimeout(e._t);e._t=setTimeout(function(){e.classList.remove("on");},2200);}
function beep(k){if(!sound)return;try{if(!actx)actx=new(window.AudioContext||window.webkitAudioContext)();var t=actx.currentTime,o=actx.createOscillator(),g=actx.createGain();o.connect(g);g.connect(actx.destination);o.type="triangle";o.frequency.setValueAtTime(k==="ok"?660:420,t);o.frequency.exponentialRampToValueAtTime(k==="ok"?1040:300,t+.14);g.gain.setValueAtTime(.0001,t);g.gain.exponentialRampToValueAtTime(.13,t+.02);g.gain.exponentialRampToValueAtTime(.0001,t+.28);o.start(t);o.stop(t+.3);}catch(e){}}
function p2(n){return n<10?"0"+n:""+n;}
function sessDate(ts){var d=new Date(ts*1000);var m=d.getHours()*60+d.getMinutes();var x=new Date(d.getFullYear(),d.getMonth(),d.getDate());if(m<SESS_CLOSE_M)x.setDate(x.getDate()-1);return x;}
function sessStamp(ts){var x=sessDate(ts);return Math.floor(Date.UTC(x.getFullYear(),x.getMonth(),x.getDate(),6,0,0)/1000);}
function bucket(t,tf){return tf>=86400?sessStamp(t):Math.floor(t/tf)*tf;}
function fmtTs(ts,tf){var d=new Date(ts*1000),s=p2(d.getDate())+"."+p2(d.getMonth()+1);if(tf>=86400){var k=sessDate(ts);return p2(k.getDate())+"."+p2(k.getMonth()+1);}if(tf>=3600)return s+" "+p2(d.getHours())+":00";return s+" "+p2(d.getHours())+":"+p2(d.getMinutes());}
function num(v){if(v==null||isNaN(v))return "—";return Math.abs(v)>=1000?Number(v).toLocaleString("ru-RU",{maximumFractionDigits:0}):Number(v).toFixed(Math.abs(v)<10?3:2);}
function rub(v){return Math.round(v||0).toLocaleString("ru-RU");}
function ema(v,p){var k=2/(p+1),o=new Array(v.length).fill(null),e=null;for(var i=0;i<v.length;i++){e=(e===null)?v[i]:v[i]*k+e*(1-k);if(i>=p-1)o[i]=e;}return o;}
function sma(v,p){var o=new Array(v.length).fill(null),s=0;for(var i=0;i<v.length;i++){s+=v[i];if(i>=p)s-=v[i-p];if(i>=p-1)o[i]=s/p;}return o;}
function aggregate(bars,tf){if(tf===300)return bars;var m=new Map();for(var i=0;i<bars.length;i++){var b=bars[i],k=bucket(b.time,tf),c=m.get(k);if(!c)m.set(k,{time:k,open:b.open,high:b.high,low:b.low,close:b.close,volume:b.volume});else{c.high=Math.max(c.high,b.high);c.low=Math.min(c.low,b.low);c.close=b.close;c.volume+=b.volume;}}return Array.from(m.keys()).sort(function(a,b){return a-b;}).map(function(k){return m.get(k);});}
function plotlyOK(){return typeof window.Plotly!=="undefined";}
function C(w){return w==="hist"?H:L;}
function ids(w){return w==="hist"?{chart:"hchart",ov:"ovHist",cr:"crHist",stage:"stageHist",bp:"bpHist",bt:"btHist",ax:"axHistX",ay:"axHistY",tb:"tbHist",panel:"panelHist"}:{chart:"chart",ov:"ovLive",cr:"crLive",stage:"stageLive",bp:"bpLive",bt:"btLive",ax:"axLiveX",ay:"axLiveY",tb:"tbLive",panel:"panelLive"};}
function busy(w,ms){var c=C(w);c._busy=true;clearTimeout(c._bt);c._bt=setTimeout(function(){c._busy=false;},ms||320);}
function clampView(c,lo,hi){var n=c.data.length;if(!n)return{lo:0,hi:0};lo=Math.max(0,Math.min(n-1,Math.round(lo)));hi=Math.max(lo,Math.min(n-1,Math.round(hi)));if(hi-lo+1>MAXVIEW)lo=Math.max(0,hi-MAXVIEW+1);return{lo:lo,hi:hi};}
function buildWin(c){var n=c.data.length,lo=Math.max(0,c.view.lo-PAD),hi=Math.min(n-1,c.view.hi+PAD);c.win={lo:lo,hi:hi};c.sd=c.data.slice(lo,hi+1);c.sl=c.sd.map(function(x){return fmtTs(x.time,c.tf);});c.sdelta=c.sd.map(function(x){var v=(c.deltaAgg||{})[x.time];return v===undefined?null:v;});c.sidx={};for(var i=0;i<c.sd.length;i++)c.sidx[c.sd[i].time]=i;c.tmap={};for(var j=0;j<c.data.length;j++)c.tmap[c.data[j].time]=j;}
function localView(c){return[Math.max(0,c.view.lo-c.win.lo),Math.max(0,c.view.hi-c.win.lo)];}
function tIndex(c,t){if(!c.data.length||!c.tmap)return null;var g=c.tmap[t];if(g===undefined){var lo=0,hi=c.data.length-1;if(t<=c.data[0].time)g=0;else if(t>=c.data[hi].time)g=hi;else{while(lo<=hi){var mid=(lo+hi)>>1,vt=c.data[mid].time;if(vt===t){g=mid;break;}if(vt<t)lo=mid+1;else hi=mid-1;}if(g===undefined)g=Math.max(0,Math.min(c.data.length-1,lo));}}return g-(c.win?c.win.lo:0);}
function timeAt(c,local){if(!c.data.length)return null;var g=Math.round(local+(c.win?c.win.lo:0));g=Math.max(0,Math.min(c.data.length-1,g));return c.data[g].time;}
function syncViewT(c){if(!c.view||!c.data.length)return;var lo=Math.max(0,Math.min(c.data.length-1,c.view.lo)),hi=Math.max(lo,Math.min(c.data.length-1,c.view.hi));c.viewT={t0:c.data[lo].time,t1:c.data[hi].time};}
function viewFromTimes(c){if(!c.viewT||!c.data.length)return null;var n=c.data.length,a=-1,b=-1,i;
 for(i=0;i<n;i++){if(c.data[i].time>=c.viewT.t0){a=i;break;}}
 if(a<0)a=0;
 for(i=n-1;i>=0;i--){if(c.data[i].time<=c.viewT.t1){b=i;break;}}
 if(b<0)b=Math.min(n-1,a+Math.max(40,Math.round(n*0.1)));
 if(b-a<20)b=Math.min(n-1,a+20);
 if(b-a<20)a=Math.max(0,b-20);
 return{lo:a,hi:b};}
function ticks(data,tf,i0,i1,w){var days=[],prev=null;
 for(var i=i0;i<=i1;i++){var k=sessDate(data[i].time),key=k.getFullYear()+"-"+k.getMonth()+"-"+k.getDate();
  if(key!==prev){days.push({i:i,d:k});prev=key;}}
 var maxT=Math.max(3,Math.floor(w/64)),out=days;
 if(out.length>maxT){var st=Math.ceil(out.length/maxT);out=out.filter(function(_,k){return k%st===0;});}
 return{v:out.map(function(x){return x.i;}),t:out.map(function(x){return p2(x.d.getDate())+"."+p2(x.d.getMonth()+1);})};}
function yranges(sd,dl,a,b){var pn=Infinity,px=-Infinity,vm=0,dm=0;for(var i=a;i<=b;i++){var c=sd[i];if(!c)continue;pn=Math.min(pn,c.low);px=Math.max(px,c.high);vm=Math.max(vm,c.volume);var d=dl[i];if(d!=null)dm=Math.max(dm,Math.abs(d));}if(!isFinite(pn)){pn=0;px=1;}var pad=(px-pn)*.06||1;return{p:[pn-pad,px+pad],v:[0,(vm||1)*1.15],d:[-(dm||1)*1.15,(dm||1)*1.15]};}
function layout(yr,tk,keep,shapes,ann){return{paper_bgcolor:"#fff",plot_bgcolor:"#fff",font:{color:INK,family:"Segoe UI, Arial"},margin:{l:8,r:80,t:24,b:30},bargap:.16,showlegend:false,hovermode:"closest",dragmode:"pan",
 xaxis:{type:"category",anchor:"y3",showgrid:false,autorange:false,tickfont:{size:10.5,color:"#3d4c60"},rangeslider:{visible:false},showspikes:false,linecolor:INK,ticks:"outside",tickcolor:INK,ticklen:4,tickmode:"array",tickvals:tk.v,ticktext:tk.t,range:keep},
 yaxis:{domain:[.42,1],anchor:"x",side:"right",showgrid:false,autorange:false,tickfont:{size:11,color:INK},zeroline:false,showspikes:false,linecolor:INK,ticks:"outside",tickcolor:INK,range:yr.p},
 yaxis2:{domain:[.24,.38],anchor:"x",side:"right",showgrid:false,autorange:false,tickfont:{size:9,color:INK},zeroline:false,showspikes:false,linecolor:INK,range:yr.v},
 yaxis3:{domain:[0,.18],anchor:"x",side:"right",showgrid:false,autorange:false,tickfont:{size:9,color:INK},zeroline:false,showspikes:false,linecolor:INK,range:yr.d},
 shapes:shapes||[],annotations:ann||[]};}
function baseTraces(w){var c=C(w),sd=c.sd,sl=c.sl;
 var t=[{x:sl,open:sd.map(function(x){return x.open;}),high:sd.map(function(x){return x.high;}),low:sd.map(function(x){return x.low;}),close:sd.map(function(x){return x.close;}),type:(c.type||"ohlc"),increasing:{line:{color:INK,width:1}},decreasing:{line:{color:INK,width:1}},xaxis:"x",yaxis:"y",name:"бары",hoverinfo:"skip"},
  {x:sl,y:sd.map(function(x){return x.volume;}),type:"bar",marker:{color:"#161c24"},xaxis:"x",yaxis:"y2",name:"объём",hoverinfo:"skip"},
  {x:sl,y:c.sdelta,type:"bar",marker:{color:c.sdelta.map(function(v){return v==null?"#dde3ea":(v>=0?UP:DN);})},xaxis:"x",yaxis:"y3",name:"дельта",hoverinfo:"skip"}];
 (IND[w]||[]).forEach(function(it){if(!it.on)return;var vals=sd.map(function(x){return x.close;});t.push({x:sl,y:it.type==="SMA"?sma(vals,it.period):ema(vals,it.period),type:"scatter",mode:"lines",line:{color:it.color,width:1.6},xaxis:"x",yaxis:"y",name:it.type+it.period,hoverinfo:"skip"});});
 return t;}
var LVC={entry:BLUE,stop:RED,t1:GREEN,t2:TEAL,exit:AMBER};
var LVN={entry:"Вход",stop:"Стоп-лосс",t1:"Тейк 1",t2:"Тейк 2",exit:"Выход"};
var LVS={entry:"ТВХ",stop:"СТОП",t1:"Т1",t2:"Т2",exit:"ВЫХ"};
function curSpec(){return SPECS[H.fam]||SPECS[(L.sym||"RI").slice(0,2)]||{tick:10,tick_value:17,margin:27200};}
function specFor(sym){return SPECS[(sym||"RI").slice(0,2)]||{tick:10,tick_value:17,margin:27200};}
function levels(t,sp){sp=sp||curSpec();var tick=Number(sp.tick)||10,tv=Number(sp.tick_value)||17;var long=t.direction==="long",risk=Math.abs(t.entry-t.stop)||tick;
 function mk(k,p){if(p==null||isNaN(p))return{key:k,price:null,hit:false,steps:0,r:0,rub:0};var diff=long?(p-t.entry):(t.entry-p);return{key:k,price:p,steps:diff/tick,r:diff/risk,rub:(diff/tick)*tv*t.qty,hit:true};}
 return[mk("entry",t.entry),mk("stop",t.stop),mk("t1",t.target1),mk("t2",t.target),mk("exit",t.exit_price)];}
function spread(lv){var out={};lv.forEach(function(o){out[o.key]=0;});var hit=lv.filter(function(o){return o.hit;});if(hit.length<2)return out;
 var ps=hit.map(function(o){return o.price;}),span=Math.max.apply(null,ps)-Math.min.apply(null,ps)||1,s=hit.slice().sort(function(a,b){return a.price-b.price;}),flip=0;
 for(var i=0;i<s.length;i++){var p=s[i-1];if(p&&Math.abs(s[i].price-p.price)<span*.07){flip=flip?0:1;out[s[i].key]=flip?12:-12;}else out[s[i].key]=0;}return out;}
function tradesOf(w){return w==="hist"?(H.applied.t1?H.trades:[]):((L.strat&&L.strat.trades)||[]);}
function selOf(w){return w==="hist"?H.sel:L.sel;}
function tradeLevels(c,idx,t,sel,active,tr,sh,an){
 var ei=idx[bucket(t.entry_time,c.tf)],xi=idx[bucket(t.exit_time,c.tf)];if(ei===undefined)return;
 var a=ei,b=Math.min(c.sd.length-1,(xi!==undefined?xi:ei)+14),lv=levels(t,specFor(c.sym||"RI")),off=spread(lv);
 sh.push({type:"rect",xref:"x",x0:a-.45,x1:b+.45,yref:"y",y0:Math.min(t.entry,t.stop),y1:Math.max(t.entry,t.stop),fillcolor:RED,opacity:.08,line:{width:0},layer:"below"});
 lv.forEach(function(o){if(!o.hit)return;var col=LVC[o.key];
  sh.push({type:"line",xref:"x",x0:a-.45,x1:b+.45,yref:"y",y0:o.price,y1:o.price,line:{color:col,width:o.key==="entry"?OPT.lw+1:OPT.lw,dash:o.key==="stop"?"dash":o.key==="t1"?"dot":o.key==="t2"?"dashdot":"solid"}});
  if(OPT.labels)an.push({x:c.sl[b],y:o.price,xref:"x",yref:"y",xanchor:"left",yanchor:"middle",yshift:(off[o.key]||0),text:LVS[o.key]+" "+num(o.price)+(o.key==="entry"?"":"  "+(o.r>0?"+":"")+o.r.toFixed(2)+"R"),showarrow:false,font:{size:OPT.fs,color:"#fff"},bgcolor:col,borderpad:3});});
 an.push({x:c.sl[a],y:t.entry,xref:"x",yref:"y",xanchor:"right",yanchor:"bottom",text:(t.direction==="long"?"▲ Long":"▼ Short")+" · "+t.qty+" контр.",showarrow:false,font:{size:OPT.fs,color:BLUE},bgcolor:"#fff",bordercolor:BLUE,borderwidth:1,borderpad:3});
}
function tradeMarks(c,idx,list,tr,sh,an,sel){
 var lx=[],ly=[],lt=[],sx=[],sy=[],st=[],ex=[],ey=[],ec=[],et=[];
 list.forEach(function(t,i){
  var ei=idx[bucket(t.entry_time,c.tf)];
  if(ei!==undefined){var tip="#"+(i+1)+" "+(t.direction==="long"?"Long":"Short")+" "+num(t.entry)+" · "+t.qty+" контр.<br>стоп "+num(t.stop)+" · Т1 "+num(t.target1)+" · Т2 "+num(t.target);
   if(t.direction==="long"){lx.push(c.sl[ei]);ly.push(t.entry);lt.push(tip);}else{sx.push(c.sl[ei]);sy.push(t.entry);st.push(tip);}}
  var xi=idx[bucket(t.exit_time,c.tf)];
  if(xi!==undefined){ex.push(c.sl[xi]);ey.push(t.exit_price);ec.push(t.result_r>0?UP:DN);et.push("выход "+num(t.exit_price)+" · "+(t.result_r>0?"+":"")+t.result_r+"R");}});
 if(lx.length)tr.push({x:lx,y:ly,type:"scatter",mode:"markers",marker:{symbol:"triangle-up",size:12,color:UP,line:{color:"#fff",width:1.4}},xaxis:"x",yaxis:"y",name:"Long",hoverinfo:"text",text:lt});
 if(sx.length)tr.push({x:sx,y:sy,type:"scatter",mode:"markers",marker:{symbol:"triangle-down",size:12,color:DN,line:{color:"#fff",width:1.4}},xaxis:"x",yaxis:"y",name:"Short",hoverinfo:"text",text:st});
 if(ex.length)tr.push({x:ex,y:ey,type:"scatter",mode:"markers",marker:{symbol:"x",size:9,color:ec,line:{color:"#fff",width:1}},xaxis:"x",yaxis:"y",name:"выход",hoverinfo:"text",text:et});
 var pick=(sel>=0&&list[sel])?sel:(list.length?list.length-1:-1);
 if(pick>=0)tradeLevels(c,idx,list[pick],sel,true,tr,sh,an);
}
function strategyVisuals(w){
 var c=C(w),idx=c.sidx,tr=[],sh=[],an=[];
 try{
  var sigs=(w==="hist"?(H.applied.t2&&H.t2?H.t2:[]):((L.strat&&L.strat.signals)||[]));
  sigs.forEach(function(s){
   var i0=idx[bucket(s.t0,c.tf)],i1=idx[bucket(s.t1,c.tf)];if(i0===undefined||i1===undefined)return;
   var col=s.dir==="long"?UP:DN;
   if(OPT.boxes)sh.push({type:"rect",xref:"x",x0:i0-.45,x1:i1+.45,yref:"y",y0:s.lo,y1:s.hi,fillcolor:col,opacity:.12,line:{color:s.outstanding?AMBER:col,width:s.outstanding?2:1.2},layer:"below"});
   tr.push({x:[c.sl[i1]],y:[s.dir==="long"?s.lo:s.hi],type:"scatter",mode:"markers",marker:{symbol:s.dir==="long"?"triangle-up":"triangle-down",size:13,color:col,line:{color:s.outstanding?AMBER:"#fff",width:s.outstanding?2.2:1.4}},xaxis:"x",yaxis:"y",hoverinfo:"text",text:[(s.dir==="long"?"LONG":"SHORT")+" · перебой ×"+s.ratio+" · объём ×"+s.vol_ratio]});
   if(OPT.labels)an.push({x:c.sl[i1],y:s.dir==="long"?s.lo:s.hi,xref:"x",yref:"y",text:s.dir==="long"?"LONG":"SHORT",showarrow:false,yanchor:s.dir==="long"?"top":"bottom",yshift:s.dir==="long"?-18:18,font:{size:10.5,color:"#fff"},bgcolor:col,borderpad:4});});
  var sur=(w==="hist"?(H.applied.surge&&H.surge?H.surge:[]):[]);
  sur.forEach(function(s){
   var i0=idx[bucket(s.t0,c.tf)],i1=idx[bucket(s.t1,c.tf)];if(i0===undefined||i1===undefined)return;
   var col=s.dir==="long"?BLUE:MAGENTA;
   if(OPT.boxes)sh.push({type:"rect",xref:"x",x0:i0-.45,x1:i1+.45,yref:"y",y0:s.lo,y1:s.hi,fillcolor:col,opacity:.10,line:{color:col,width:1.2,dash:"dot"},layer:"below"});
   tr.push({x:[c.sl[i1]],y:[s.dir==="long"?s.hi:s.lo],type:"scatter",mode:"markers",marker:{symbol:s.dir==="long"?"triangle-up":"triangle-down",size:12,color:col,line:{color:"#fff",width:1.3}},xaxis:"x",yaxis:"y",hoverinfo:"text",text:["Перебой объёма ×"+s.vol_ratio]});
   if(s.test_time!=null){var jt=idx[bucket(s.test_time,c.tf)];if(jt!==undefined)an.push({x:c.sl[jt],y:s.test_price,xref:"x",yref:"y",text:"Test",showarrow:false,yanchor:s.dir==="long"?"top":"bottom",yshift:s.dir==="long"?-14:14,font:{size:10,color:"#fff"},bgcolor:TEAL,borderpad:3});}});
  var tests=(w==="hist"?(H.applied.t2&&H.tests?H.tests:[]):((L.strat&&L.strat.tests)||[]));
  tests.forEach(function(t){var i=idx[bucket(t.time,c.tf)];if(i===undefined)return;
   an.push({x:c.sl[i],y:t.price,xref:"x",yref:"y",text:"Test",showarrow:false,yanchor:t.dir==="long"?"top":"bottom",yshift:t.dir==="long"?-14:14,font:{size:10,color:"#fff"},bgcolor:TEAL,borderpad:3});});
  if(w==="hist"&&H.applied.t2&&c.sd.length){var ep=Number($("eEma").value)||50;
   tr.push({x:c.sl,y:ema(c.sd.map(function(x){return x.close;}),ep),type:"scatter",mode:"lines",line:{color:TEAL,width:1.5,dash:"dot"},xaxis:"x",yaxis:"y",name:"EMA"+ep,hoverinfo:"skip"});}
  var list=tradesOf(w);
  if(list.length)tradeMarks(c,idx,list,tr,sh,an,selOf(w));
 }catch(e){showErr("Слой стратегии: "+e.message);}
 return{traces:tr,shapes:sh,ann:an};
}
function decor(w,a,b){
 var c=C(w),sh=[],an=[];
 [.40,.21].forEach(function(y){sh.push({type:"line",xref:"paper",x0:0,x1:1,yref:"paper",y0:y,y1:y,line:{color:INK,width:1}});});
 sh.push({type:"line",xref:"paper",x0:0,x1:1,yref:"y3",y0:0,y1:0,line:{color:DN,width:1,dash:"dash"}});
 var last=c.sd[b],first=c.sd[a];
 if(first&&last){
  var nm=(w==="hist"?((FAMS.find(function(f){return f.fam===H.fam;})||{}).name||H.fam):c.sym);
  an.push({xref:"paper",yref:"paper",x:.004,y:.995,xanchor:"left",yanchor:"top",text:nm+" ("+(TFN[c.tf]||c.tf)+") · "+c.sl[a]+" — "+c.sl[b]+" · закрытие "+num(last.close),showarrow:false,font:{size:11,color:INK}});
  an.push({xref:"paper",x:1,xanchor:"left",yref:"y",y:last.close,text:num(last.close),showarrow:false,bgcolor:"#5a6a80",font:{size:11,color:"#fff"},borderpad:3});}
 var prev=null;
 for(var i=a;i<=b;i++){var bb=c.sd[i];if(!bb)continue;
  var k=sessDate(bb.time),key=k.getFullYear()+"-"+k.getMonth()+"-"+k.getDate();
  if(key!==prev){
   if(prev!==null)sh.push({type:"line",xref:"x",x0:i-.5,x1:i-.5,yref:"paper",y0:0,y1:1,line:{color:"#9fb0c4",width:1},layer:"below"});
   var wd=k.getDay();
   if(wd===0||wd===6){
    var j=i;
    while(j+1<=b&&c.sd[j+1]){var nd=sessDate(c.sd[j+1].time);if(nd.getFullYear()+"-"+nd.getMonth()+"-"+nd.getDate()!==key)break;j++;}
    sh.push({type:"rect",xref:"x",x0:i-.5,x1:j+.5,yref:"paper",y0:0,y1:1,fillcolor:"#4a6b93",opacity:.11,line:{width:0},layer:"below"});
    an.push({x:c.sl[i],y:1,xref:"x",yref:"paper",yanchor:"top",xanchor:"left",text:(wd===6?"СБ":"ВС"),showarrow:false,font:{size:9,color:"#5d7ea6"},bgcolor:"rgba(255,255,255,.82)",borderpad:2});
    i=j;}
   prev=key;}}
 if(w==="hist"&&H.rolls.length)H.rolls.forEach(function(r){var i=c.sidx[bucket(r.time,c.tf)];if(i===undefined)return;
  sh.push({type:"line",xref:"x",x0:c.sl[i],x1:c.sl[i],yref:"paper",y0:0,y1:1,line:{color:AMBER,width:1.4,dash:"dash"}});
  an.push({x:c.sl[i],y:1,xref:"x",yref:"paper",yanchor:"top",xanchor:"left",text:"⟂ "+r.from+"→"+r.to,showarrow:false,font:{size:9,color:AMBER},bgcolor:"#fff",borderpad:2});});
 return{s:sh,a:an};
}
function render(w,reset){
 var c=C(w),I=ids(w);if(!plotlyOK()||!c.data.length)return;
 if(reset){c.viewT=null;c.view=null;}
 if(!c.view){var vt=viewFromTimes(c);
  if(vt)c.view=vt;
  else{var span=Math.min(900,c.data.length);c.view={lo:c.data.length-span,hi:c.data.length-1};}}
 c.view=clampView(c,c.view.lo,c.view.hi);
 if(c.view.hi-c.view.lo<20){var lo0=Math.max(0,c.view.lo),hi0=Math.min(c.data.length-1,lo0+20);c.view={lo:Math.max(0,hi0-20),hi:hi0};}
 syncViewT(c);buildWin(c);
 var v=localView(c),a=v[0],b=v[1],yr=yranges(c.sd,c.sdelta,a,b),gd=$(I.chart);
 var tk=ticks(c.sd,c.tf,a,b,(gd.clientWidth||1200)-88);
 var d=decor(w,a,b),sv=strategyVisuals(w);
 var traces=baseTraces(w).concat(sv.traces),shapes=d.s.concat(sv.shapes),ann=d.a.concat(sv.ann);
 c._selfR=[a-.5,b+.5];busy(w,400);
 Plotly.react(gd,traces,layout(yr,tk,[a-.5,b+.5],shapes,ann),CFG).then(function(){
  if(!c._att){gd.on("plotly_relayout",function(ev){onRelayout(w,ev);});c._att=true;}
  busy(w,320);draw(w);
  if(w==="live"){var last=c.sd[b],prev=c.sd[b-1]||last,age=Math.max(0,Math.round(Date.now()/1000-last.time));
   var e=$(I.tb).querySelector("[data-priceinfo]");
   if(e)e.textContent=c.sym+" "+num(last.close)+" ("+((last.close-prev.close)/prev.close*100).toFixed(2)+"%) · бар "+Math.floor(age/60)+"м "+(age%60)+"с назад";}
 }).catch(function(e){c._busy=false;showErr("Ошибка отрисовки: "+e);});
}
function applyView(w){
 var c=C(w),I=ids(w);if(!c.data.length||!plotlyOK())return;
 if(!c.win||c.view.lo<c.win.lo+50||c.view.hi>c.win.hi-50){render(w,false);return;}
 var v=localView(c),a=v[0],b=v[1],yr=yranges(c.sd,c.sdelta,a,b),tk=ticks(c.sd,c.tf,a,b,($(I.chart).clientWidth||1200)-88);
 var d=decor(w,a,b),sv=strategyVisuals(w);
 c._selfR=[a-.5,b+.5];busy(w,320);
 Plotly.relayout($(I.chart),{"xaxis.range":[a-.5,b+.5],"yaxis.range":yr.p,"yaxis2.range":yr.v,"yaxis3.range":yr.d,
  "xaxis.tickvals":tk.v,"xaxis.ticktext":tk.t,shapes:d.s.concat(sv.shapes),annotations:d.a.concat(sv.ann)});
 draw(w);
}
function onRelayout(w,ev){
 var c=C(w);if(c._busy||lock)return;
 if(!c.win||!c.sd.length)return;
 if(ev&&ev["xaxis.range[0]"]===undefined&&ev["xaxis.range"]===undefined&&ev["xaxis.autorange"]===undefined){draw(w);return;}
 var gd=$(ids(w).chart),fl=gd._fullLayout;if(!fl||!fl.xaxis)return;
 var r=Array.isArray(fl.xaxis.range)?fl.xaxis.range:null;if(!r)return;
 if(c._selfR&&Math.abs(r[0]-c._selfR[0])<0.05&&Math.abs(r[1]-c._selfR[1])<0.05){draw(w);return;}
 var nlo=Math.round(r[0]+0.5+c.win.lo),nhi=Math.round(r[1]-0.5+c.win.lo);
 if(nhi-nlo<3)return;
 c.view=clampView(c,nlo,nhi);syncViewT(c);applyView(w);
}
function axGeom(fl,ax){var Tm=fl.margin.t,Bm=fl.margin.b,ph=Math.max(1,fl.height-Tm-Bm);var dom=(ax&&Array.isArray(ax.domain))?ax.domain:[0,1];return{off:Tm+(1-dom[1])*ph,len:Math.max(1,(dom[1]-dom[0])*ph)};}
function axisAt(w,py){var gd=$(ids(w).chart),fl=gd&&gd._fullLayout;if(!fl)return null;var keys=[["y",fl.yaxis],["y2",fl.yaxis2],["y3",fl.yaxis3]];
 for(var i=0;i<keys.length;i++){var ax=keys[i][1];if(!ax)continue;var g=axGeom(fl,ax);if(py>=g.off-0.5&&py<=g.off+g.len+0.5)return{key:keys[i][0],ax:ax,off:g.off,len:g.len};}return null;}
function map(w){var I=ids(w),gd=$(I.chart),fl=gd&&gd._fullLayout,c=C(w);if(!fl||!fl.xaxis||!c.sd.length)return null;
 var Lm=fl.margin.l,Tm=fl.margin.t,W=fl.width,Hh=fl.height,R=fl.margin.r,B=fl.margin.b,pw=Math.max(1,W-Lm-R),ph=Math.max(1,Hh-Tm-B);
 var AX={y:fl.yaxis,y2:fl.yaxis2,y3:fl.yaxis3},G={};["y","y2","y3"].forEach(function(k){if(AX[k])G[k]=axGeom(fl,AX[k]);});
 var xr=Array.isArray(fl.xaxis.range)?fl.xaxis.range:[0,Math.max(1,c.sd.length-1)];var x0=xr[0],x1=xr[1],xspan=(x1-x0)||1;
 function pick(ax){var k=(ax&&AX[ax])?ax:"y";return{a:AX[k]||AX.y,g:G[k]||G.y,k:k};}
 return{L:Lm,T:Tm,W:W,H:Hh,R:R,B:B,pw:pw,ph:ph,
  x:function(i){return Lm+(i-x0)/xspan*pw;},
  y:function(p,ax){var o=pick(ax),r=o.a.range;if(!Array.isArray(r))return Tm;var sp=(r[1]-r[0])||1;return o.g.off+(1-(p-r[0])/sp)*o.g.len;},
  ixf:function(px){return x0+(px-Lm)/pw*xspan;},
  ix:function(px){var v=this.ixf(px);return isFinite(v)?Math.max(0,Math.min(c.sd.length-1,Math.round(v))):null;},
  panel:function(py){var ks=["y","y2","y3"];for(var i=0;i<ks.length;i++){var g=G[ks[i]];if(g&&py>=g.off-0.5&&py<=g.off+g.len+0.5)return ks[i];}return null;},
  iy:function(py,ax){var o=pick(ax),r=o.a.range;if(!Array.isArray(r))return null;var f=1-(py-o.g.off)/o.g.len;var v=r[0]+(r[1]-r[0])*f;return isFinite(v)?v:null;}};}
function el(n,a){var e=document.createElementNS("http://www.w3.org/2000/svg",n);for(var k in a)e.setAttribute(k,a[k]);return e;}
function dpts(d,m,c){var a=tIndex(c,d.t0),b=tIndex(c,d.t1);if(a==null||b==null)return null;return{x0:m.x(a),y0:m.y(d.p0,d.ax),x1:m.x(b),y1:m.y(d.p1,d.ax)};}
function near(ax,ay,bx,by,r){return Math.abs(ax-bx)<=r&&Math.abs(ay-by)<=r;}
function segDist(px,py,x0,y0,x1,y1){var dx=x1-x0,dy=y1-y0,l2=dx*dx+dy*dy;if(l2===0)return Math.hypot(px-x0,py-y0);var t=((px-x0)*dx+(py-y0)*dy)/l2;t=Math.max(0,Math.min(1,t));return Math.hypot(px-(x0+t*dx),py-(y0+t*dy));}
function hitTest(w,px,py){var m=map(w),c=C(w);if(!m)return null;var it=DR[w].items;
 for(var k=it.length-1;k>=0;k--){var d=it[k],P=dpts(d,m,c);if(!P)continue;
  if(d.type==="line"){if(near(px,py,P.x0,P.y0,8))return{i:k,part:"p0"};if(near(px,py,P.x1,P.y1,8))return{i:k,part:"p1"};if(segDist(px,py,P.x0,P.y0,P.x1,P.y1)<6)return{i:k,part:"body"};}
  else{var hs=[[P.x0,P.y0,"p0"],[P.x1,P.y1,"p1"],[P.x0,P.y1,"c0"],[P.x1,P.y0,"c1"]];
   for(var j=0;j<hs.length;j++)if(near(px,py,hs[j][0],hs[j][1],8))return{i:k,part:hs[j][2]};
   if(px>=Math.min(P.x0,P.x1)-3&&px<=Math.max(P.x0,P.x1)+3&&py>=Math.min(P.y0,P.y1)-3&&py<=Math.max(P.y0,P.y1)+3)return{i:k,part:"body"};}}
 return null;}
function draw(w){var I=ids(w),g=$(I.ov),c=C(w);if(!g)return;while(g.firstChild)g.removeChild(g.firstChild);
 var m=map(w);if(!m||!c.sd.length)return;
 g.setAttribute("width",m.W);g.setAttribute("height",m.H);g.setAttribute("viewBox","0 0 "+m.W+" "+m.H);
 var df=el("defs",{}),cp=el("clipPath",{id:"cp_"+w});cp.appendChild(el("rect",{x:m.L,y:m.T,width:m.pw,height:m.ph}));df.appendChild(cp);g.appendChild(df);
 var root=el("g",{"clip-path":"url(#cp_"+w+")"});g.appendChild(root);
 try{
  var vp=VP[w];
  if(vp.data&&vp.data.bins&&vp.data.bins.length&&vp.t0!=null){
   var ia=tIndex(c,vp.t0),ib=tIndex(c,vp.t1);
   if(ia!=null&&ib!=null){var bins=vp.data.bins,mx=0;bins.forEach(function(b){if(b.v>mx)mx=b.v;});
    if(mx>0){var pa=Math.max(m.L,m.x(Math.min(ia,ib)-.45)),pb=Math.min(m.W-m.R,m.x(Math.max(ia,ib)+.45));if(pb-pa<50)pb=pa+50;
     root.appendChild(el("rect",{x:pa,y:m.T,width:pb-pa,height:m.ph,fill:BLUE,"fill-opacity":.06}));
     var mw=Math.max(60,(pb-pa)*OPT.vpW);
     bins.forEach(function(b){var y=m.y(b.p,"y");if(y<m.T-2||y>m.H-m.B+2)return;
      var ww=Math.max(1,(b.v/mx)*mw),isP=Math.abs(b.p-vp.data.poc)<1e-9,x=OPT.vpSide==="left"?pa:pb-ww;
      root.appendChild(el("line",{x1:x,y1:y,x2:x+ww,y2:y,stroke:isP?RED:(b.va&&OPT.vpVA?"#2c3a48":"#8b9aa9"),"stroke-width":isP?2.4:1.2,"stroke-opacity":isP?1:(b.va?OPT.vpOp:OPT.vpOp*.5)}));});
     if(OPT.vpPOC){var py=m.y(vp.data.poc,"y");root.appendChild(el("line",{x1:pa,y1:py,x2:pb,y2:py,stroke:RED,"stroke-width":1.6}));
      var lb="POC "+num(vp.data.poc),lw=lb.length*6.4+12;
      root.appendChild(el("rect",{x:pb-lw-3,y:py-9,width:lw,height:17,rx:3,fill:RED}));
      var pt=el("text",{x:pb-lw+3,y:py+3.5,"font-size":10.5,"font-weight":800,fill:"#fff","font-family":"Segoe UI, Arial"});pt.textContent=lb;root.appendChild(pt);}
     if(OPT.vpVA)[vp.data.vah,vp.data.val].forEach(function(p){var y=m.y(p,"y");root.appendChild(el("line",{x1:pa,y1:y,x2:pb,y2:y,stroke:TEAL,"stroke-width":1.1,"stroke-dasharray":"4 4","stroke-opacity":.9}));});}}}
  DR[w].items.forEach(function(d,k){var P=dpts(d,m,c);if(!P)return;var sel=(SEL[w]===k);
   if(d.type==="line"){root.appendChild(el("line",{x1:P.x0,y1:P.y0,x2:P.x1,y2:P.y1,stroke:d.color,"stroke-width":d.width,"stroke-linecap":"round"}));
    if(sel){root.appendChild(el("line",{x1:P.x0,y1:P.y0,x2:P.x1,y2:P.y1,stroke:BLUE,"stroke-width":d.width+4,"stroke-opacity":.22}));
     [[P.x0,P.y0],[P.x1,P.y1]].forEach(function(h){root.appendChild(el("rect",{x:h[0]-5,y:h[1]-5,width:10,height:10,rx:2,fill:"#fff",stroke:BLUE,"stroke-width":2}));});}}
   else{var x=Math.min(P.x0,P.x1),y=Math.min(P.y0,P.y1),ww=Math.abs(P.x1-P.x0),hh=Math.abs(P.y1-P.y0);
    root.appendChild(el("rect",{x:x,y:y,width:ww,height:hh,fill:d.color,"fill-opacity":d.fill,stroke:d.color,"stroke-width":d.width,rx:2}));
    if(sel){root.appendChild(el("rect",{x:x-2,y:y-2,width:ww+4,height:hh+4,fill:"none",stroke:BLUE,"stroke-width":1.4,"stroke-dasharray":"5 3"}));
     [[P.x0,P.y0],[P.x1,P.y1],[P.x0,P.y1],[P.x1,P.y0]].forEach(function(h){root.appendChild(el("rect",{x:h[0]-5,y:h[1]-5,width:10,height:10,rx:2,fill:"#fff",stroke:BLUE,"stroke-width":2}));});}}});
  if(EDIT[w]&&EDIT[w].preview){var P=dpts(EDIT[w].preview,m,c);
   if(P){var d=EDIT[w].preview;
    if(d.type==="line")root.appendChild(el("line",{x1:P.x0,y1:P.y0,x2:P.x1,y2:P.y1,stroke:d.color,"stroke-width":d.width,"stroke-dasharray":"6 4"}));
    else root.appendChild(el("rect",{x:Math.min(P.x0,P.x1),y:Math.min(P.y0,P.y1),width:Math.abs(P.x1-P.x0),height:Math.abs(P.y1-P.y0),fill:d.color,"fill-opacity":d.fill,stroke:d.color,"stroke-width":d.width,"stroke-dasharray":"6 4"}));}}
  if(VP[w].armed&&VP[w].drag&&VP[w].t0!=null&&VP[w].t1!=null){var a0=tIndex(c,VP[w].t0),a1=tIndex(c,VP[w].t1);
   if(a0!=null&&a1!=null){var q0=m.x(Math.min(a0,a1)-.45),q1=m.x(Math.max(a0,a1)+.45);
    root.appendChild(el("rect",{x:q0,y:m.T,width:Math.max(3,Math.abs(q1-q0)),height:m.ph,fill:VIOLET,"fill-opacity":.12,stroke:VIOLET,"stroke-dasharray":"5 4","stroke-width":1.3}));}}
 }catch(e){showErr("Слой рисования: "+e.message);}}
function crossInit(w){var I=ids(w),s=$(I.cr);if(!s||s.childNodes.length)return;
 var v=el("line",{stroke:"#070c13","stroke-width":1,"stroke-dasharray":"4 3",visibility:"hidden"});v.id="crv_"+w;
 var h=el("line",{stroke:"#070c13","stroke-width":1,"stroke-dasharray":"4 3",visibility:"hidden"});h.id="crh_"+w;
 s.appendChild(v);s.appendChild(h);}
function crossMove(w,p,m){var v=$("crv_"+w),h=$("crh_"+w),s=$(ids(w).cr);if(!v||!h||!s)return;
 s.setAttribute("width",m.W);s.setAttribute("height",m.H);s.setAttribute("viewBox","0 0 "+m.W+" "+m.H);
 if(p.x<m.L||p.x>m.W-m.R||p.y<m.T||p.y>m.H-m.B){v.setAttribute("visibility","hidden");h.setAttribute("visibility","hidden");return;}
 v.setAttribute("x1",p.x);v.setAttribute("x2",p.x);v.setAttribute("y1",m.T);v.setAttribute("y2",m.H-m.B);
 h.setAttribute("y1",p.y);h.setAttribute("y2",p.y);h.setAttribute("x1",m.L);h.setAttribute("x2",m.W-m.R);
 v.setAttribute("visibility","visible");h.setAttribute("visibility","visible");}
function crossHide(w){var v=$("crv_"+w),h=$("crh_"+w);if(v)v.setAttribute("visibility","hidden");if(h)h.setAttribute("visibility","hidden");}
function armed(w){return DR[w].tool!=="pan"||VP[w].armed;}
function pos(w,e){var r=$(ids(w).stage).getBoundingClientRect();return{x:e.clientX-r.left,y:e.clientY-r.top};}
function onDown(w,e){var m=map(w),c=C(w);if(!m||!c.data.length)return;var p=pos(w,e);
 if(p.x<m.L||p.x>m.W-m.R||p.y<m.T||p.y>m.H-m.B){if(SEL[w]>=0){SEL[w]=-1;syncProps(w);draw(w);}return;}
 var vp=VP[w],dr=DR[w];
 if(vp.armed){e.preventDefault();e.stopPropagation();var t=timeAt(c,m.ixf(p.x));if(t==null)return;vp.t0=t;vp.t1=t;vp.drag=true;vp.start=p;SEL[w]=-1;draw(w);return;}
 if(dr.tool!=="pan"){e.preventDefault();e.stopPropagation();
  var i2=m.ixf(p.x),ax=m.panel(p.y),pr=m.iy(p.y,ax),t2=timeAt(c,i2);if(pr==null||t2==null)return;
  EDIT[w]={mode:"new",preview:{type:dr.tool==="rect"?"rect":"line",t0:t2,p0:pr,t1:t2,p1:pr,ax:ax,color:OPT.color,width:OPT.lw,fill:OPT.fill}};SEL[w]=-1;draw(w);return;}
 var h=hitTest(w,p.x,p.y);
 if(h){e.preventDefault();e.stopPropagation();SEL[w]=h.i;var d=dr.items[h.i];
  EDIT[w]={mode:"edit",idx:h.i,part:h.part,start:p,orig:{t0:d.t0,p0:d.p0,t1:d.t1,p1:d.p1}};syncProps(w);draw(w);return;}
 if(SEL[w]>=0){SEL[w]=-1;syncProps(w);draw(w);}}
function onMove(w,e){var c=C(w),m=map(w);if(!m||!c.sd.length)return;var p=pos(w,e),I=ids(w),bp=$(I.bp),bt=$(I.bt),st=$(I.stage);
 crossMove(w,p,m);
 if(p.x>=m.L&&p.x<=m.W-m.R&&p.y>=m.T&&p.y<=m.H-m.B){
  var key=m.panel(p.y),vv=(key!=null)?m.iy(p.y,key):null;
  if(key!=null&&vv!=null&&isFinite(vv)){var txt,bg;
   if(key==="y"){txt=num(vv);bg="#070c13";}else if(key==="y2"){txt=rub(Math.max(0,vv));bg="#161c24";}else{txt=(vv>0?"+":"")+rub(vv);bg=(vv>=0?UP:DN);}
   bp.textContent=txt;bp.style.background=bg;bp.style.display="block";bp.style.left=(m.W-m.R+4)+"px";bp.style.top=(p.y-10)+"px";}
  else bp.style.display="none";
  var ii=m.ix(p.x);if(ii!=null){bt.textContent=c.sl[ii]||"";bt.style.display="block";bt.style.left=Math.max(m.L,Math.min(m.W-m.R-100,p.x-50))+"px";bt.style.top=(m.H-m.B+4)+"px";}
 }else{bp.style.display="none";bt.style.display="none";}
 var ed=EDIT[w],vp=VP[w];
 if(vp.drag){var t=timeAt(c,m.ixf(p.x));if(t!=null){vp.t1=t;draw(w);}return;}
 if(ed&&ed.mode==="new"){var i2=m.ixf(p.x),pr=m.iy(p.y,ed.preview.ax),t2=timeAt(c,i2);if(pr!=null&&t2!=null){ed.preview.t1=t2;ed.preview.p1=pr;draw(w);}return;}
 if(ed&&ed.mode==="edit"){var d=DR[w].items[ed.idx];if(!d)return;
  if(ed.part==="body"){var di=m.ixf(p.x)-m.ixf(ed.start.x),a=tIndex(c,ed.orig.t0),b=tIndex(c,ed.orig.t1);
   if(a!=null&&b!=null){d.t0=timeAt(c,a+di);d.t1=timeAt(c,b+di);}
   var v0=m.iy(p.y,d.ax),vs=m.iy(ed.start.y,d.ax);if(v0!=null&&vs!=null){var dp=v0-vs;d.p0=ed.orig.p0+dp;d.p1=ed.orig.p1+dp;}}
  else{var iv=m.ixf(p.x),pv=m.iy(p.y,d.ax),tv=timeAt(c,iv);if(pv==null||tv==null)return;
   if(ed.part==="p0"){d.t0=tv;d.p0=pv;}else if(ed.part==="p1"){d.t1=tv;d.p1=pv;}else if(ed.part==="c0"){d.t0=tv;d.p1=pv;}else{d.t1=tv;d.p0=pv;}}
  draw(w);return;}
 if(!armed(w)){var h=hitTest(w,p.x,p.y);st.style.cursor=h?(h.part==="body"?"move":(h.part==="p0"||h.part==="p1"?"nwse-resize":"nesw-resize")):"";}}
function onUp(w,e){var ed=EDIT[w],vp=VP[w],dr=DR[w],c=C(w);
 if(vp.drag){vp.drag=false;var p=pos(w,e),single=vp.start&&Math.abs(p.x-vp.start.x)<6&&Math.abs(p.y-vp.start.y)<6;if(single)vp.t1=vp.t0;vp.start=null;fetchProfile(w,vp.t0,vp.t1);return;}
 if(!ed)return;
 if(ed.mode==="new"){var d=ed.preview;EDIT[w]=null;
  var a=tIndex(c,d.t0),b=tIndex(c,d.t1),moved=(a!=null&&b!=null)&&(Math.abs(a-b)>0.03||Math.abs(d.p1-d.p0)>1e-9);
  if(moved){dr.items.push(d);SEL[w]=dr.items.length-1;saveDraw(w);syncProps(w);
   if(!OPT.series){dr.tool="pan";syncTools(w);toast("Фигура добавлена · режим выключен");}else toast("Фигура добавлена");}
  draw(w);return;}
 if(ed.mode==="edit"){EDIT[w]=null;saveDraw(w);draw(w);}}
function saveDraw(w){try{localStorage.setItem("dr54."+w+"."+C(w).tf,JSON.stringify(DR[w].items));}catch(e){}}
function loadDraw(w){try{var s=localStorage.getItem("dr54."+w+"."+C(w).tf);DR[w].items=s?JSON.parse(s):[];}catch(e){DR[w].items=[];}SEL[w]=-1;}
function vpInfo(w,t){var e=$(ids(w).tb).querySelector("[data-vpinfo]");if(e)e.textContent=t;}
function fetchProfile(w,t0,t1){var c=C(w);if(!c.data.length||t0==null||t1==null)return;
 var a=t0,b=t1;if(b<a){var q=a;a=b;b=q;}VP[w].t0=a;VP[w].t1=b;vpInfo(w,"профиль считается…");
 fetch("/api/profile?source="+(w==="hist"?"history":"live")+"&symbol="+encodeURIComponent(w==="hist"?"":c.sym)+"&tf="+c.tf+"&from="+a+"&to="+b+"&bins="+OPT.vpBins)
 .then(function(r){return r.json();}).then(function(j){
  if(!j||!j.bins||!j.bins.length){VP[w].data=null;vpInfo(w,(j&&j.error)||"нет данных");draw(w);return;}
  VP[w].data=j;vpInfo(w,(a===b?"бар ":"бары ")+fmtTs(a,c.tf)+(a===b?"":" — "+fmtTs(b,c.tf))+" · "+j.bars+" мелк. · POC "+num(j.poc));beep("ok");draw(w);})
 .catch(function(){VP[w].data=null;vpInfo(w,"профиль недоступен");draw(w);});}
function syncTools(w){var tb=$(ids(w).tb);
 tb.querySelectorAll("[data-tool]").forEach(function(b){b.classList.toggle("on",b.dataset.tool===DR[w].tool);});
 var pb=tb.querySelector("[data-vparmed]");if(pb)pb.classList.toggle("on",VP[w].armed);
 var sa=tb.querySelector("[data-stratapply]");if(sa)sa.classList.toggle("on",!!L.stratOn);
 $(ids(w).stage).style.cursor=armed(w)?"crosshair":"";syncProps(w);}
function syncProps(w){var tb=$(ids(w).tb),d=(SEL[w]>=0)?DR[w].items[SEL[w]]:null;
 var c=tb.querySelector("[data-opt=color]"),lw=tb.querySelector("[data-opt=lw]"),fl=tb.querySelector("[data-opt=fill]"),lb=tb.querySelector("[data-selinfo]");
 if(d){if(c)c.value=d.color;if(lw)lw.value=d.width;if(fl)fl.value=d.fill;if(lb)lb.textContent="фигура #"+(SEL[w]+1);}
 else{if(c)c.value=OPT.color;if(lw)lw.value=OPT.lw;if(fl)fl.value=OPT.fill;if(lb)lb.textContent="ничего не выделено";}}
function setProp(w,k,v){var d=(SEL[w]>=0)?DR[w].items[SEL[w]]:null;if(d){d[k]=v;saveDraw(w);}OPT[k]=v;saveOpt();draw(w);}
function indHTML(w){return (IND[w]||[]).map(function(it){return '<div class="indrow"><input type="checkbox" data-ion="'+it.id+'"'+(it.on?" checked":"")+'><select data-ity="'+it.id+'"><option value="EMA">EMA</option><option value="SMA">SMA</option></select><input type="number" min="1" max="400" data-ip="'+it.id+'" value="'+it.period+'"><input type="color" data-ic="'+it.id+'" value="'+it.color+'"><button class="indx" data-idel="'+it.id+'">✕</button></div>';}).join("")||'<span class="tinfo">нет</span>';}
function toolbarHTML(w){
 var tfs=(w==="hist"?HIST_TFS:MAIN_TFS);
 return '<div class="tg"><span class="tl">ТФ</span>'+tfs.map(function(tf){return '<button class="tb'+(tf===C(w).tf?" on":"")+'" data-tf="'+tf+'">'+(TFN[tf]||tf)+'</button>';}).join("")+'</div>'
 +(w==="live"?'<div class="tg"><span class="tl">Инструмент</span><select data-sym></select><button class="tb on" data-type="ohlc">Bars</button><button class="tb" data-type="candlestick">Candles</button><span class="tinfo" data-priceinfo>—</span><span class="tinfo" data-deltainfo>дельта: —</span></div>'
 +'<div class="tg"><span class="tl">Стратегия</span><select data-strat><option value="t1">Тест1 · бар неправоты · 5м</option><option value="t2">Тест2 · перебой узкого</option><option value="surge">Перебой объёма</option></select><button class="tb" data-stratapply>▶ Применить</button><button class="tb" data-stratclear>■ Убрать</button><span class="tinfo" data-stratinfo>не применена</span></div>':"")
 +'<div class="tg"><span class="tl">Индикаторы</span><span data-indlist style="display:flex;gap:6px;flex-wrap:wrap">'+indHTML(w)+'</span><button class="tb" data-indadd>+ EMA</button></div>'
 +'<div class="tg"><span class="tl">Профиль объёма</span><button class="tb" data-vparmed>▤ Профиль</button><span class="tl">ширина</span><input type="range" data-opt="vpW" min="0.1" max="0.6" step="0.02" value="'+OPT.vpW+'"><span class="tl">бины</span><input type="number" data-opt="vpBins" min="12" max="200" step="6" value="'+OPT.vpBins+'"><span class="tl">плотность</span><input type="range" data-opt="vpOp" min="0.15" max="1" step="0.05" value="'+OPT.vpOp+'"><select data-opt="vpSide"><option value="left">слева</option><option value="right">справа</option></select><label class="tc"><input type="checkbox" data-opt="vpVA"'+(OPT.vpVA?" checked":"")+'><span>VA</span></label><label class="tc"><input type="checkbox" data-opt="vpPOC"'+(OPT.vpPOC?" checked":"")+'><span>POC</span></label><button class="tb" data-vpclear>✕ Сброс</button><span class="tinfo" data-vpinfo>нажми «Профиль» → клик по бару или протяжка</span></div>'
 +'<div class="tg"><span class="tl">Рисование</span><button class="tt on" data-tool="pan" title="Панорама">✥</button><button class="tt" data-tool="line" title="Линия">╱</button><button class="tt" data-tool="rect" title="Прямоугольник">▭</button><label class="tc"><input type="checkbox" data-opt="series"'+(OPT.series?" checked":"")+'><span>серия</span></label><input type="color" data-opt="color" value="'+OPT.color+'"><input type="range" data-opt="lw" min="1" max="6" step="1" value="'+OPT.lw+'"><input type="range" data-opt="fill" min="0" max="0.5" step="0.02" value="'+OPT.fill+'"><button class="tb" data-dup>Копия</button><button class="tb" data-del>Удалить</button><button class="tb" data-clear>Очистить</button><span class="tinfo" data-selinfo>ничего не выделено</span></div>'
 +'<div class="tg"><span class="tl">Вид</span><span class="tl">шрифт</span><input type="range" data-opt="fs" min="9" max="16" step="1" value="'+OPT.fs+'"><label class="tc"><input type="checkbox" data-opt="labels"'+(OPT.labels?" checked":"")+'><span>цены</span></label><label class="tc"><input type="checkbox" data-opt="boxes"'+(OPT.boxes?" checked":"")+'><span>квадраты</span></label><button class="tb" data-viewreset>⟲ Вид</button><button class="tb" data-fs>⛶ Полный экран</button></div>';}
function bindToolbar(w){
 var tb=$(ids(w).tb),I=ids(w);tb.innerHTML=toolbarHTML(w);crossInit(w);
 var sel=tb.querySelector("[data-sym]");
 if(sel){sel.innerHTML="";SYMBOLS.forEach(function(s){sel.appendChild(new Option(s,s));});sel.value=L.sym;
  sel.onchange=function(){L.sym=this.value;L.view=null;L.viewT=null;VP.live.data=null;VP.live.t0=VP.live.t1=null;loadDraw("live");loadLive();if(L.stratOn)applyChartStrategy(false);};
  tb.querySelectorAll("[data-type]").forEach(function(b){b.onclick=function(){L.type=b.dataset.type;tb.querySelectorAll("[data-type]").forEach(function(x){x.classList.toggle("on",x.dataset.type===L.type);});render("live",false);};});
  var ss=tb.querySelector("[data-strat]");ss.value=L.stratKind;
  ss.onchange=function(){L.stratKind=this.value;if(L.stratOn)applyChartStrategy(false);};
  tb.querySelector("[data-stratapply]").onclick=function(){applyChartStrategy(false);};
  tb.querySelector("[data-stratclear]").onclick=function(){removeChartStrategy();};}
 tb.querySelectorAll("[data-tf]").forEach(function(b){b.onclick=function(){
  var tf=Number(b.dataset.tf),c=C(w);if(tf===c.tf)return;
  c.tf=tf;c.view=null;c.viewT=null;c.tmap={};VP[w].data=null;VP[w].t0=VP[w].t1=null;loadDraw(w);
  tb.querySelectorAll("[data-tf]").forEach(function(x){x.classList.toggle("on",Number(x.dataset.tf)===tf);});
  if(w==="hist"){applyHistTf();if(H.applied.t2)applyT2();}
  else{loadLive();if(L.stratOn)applyChartStrategy(true);}};});
 tb.querySelector("[data-indadd]").onclick=function(){IND[w].push({id:SEQ++,type:"EMA",period:20,color:[VIOLET,BLUE,AMBER,GREEN,TEAL,MAGENTA][IND[w].length%6],on:true});refreshInd();render(w,false);};
 var il=tb.querySelector("[data-indlist]");
 function refreshInd(){il.innerHTML=indHTML(w);IND[w].forEach(function(it){var s=il.querySelector('[data-ity="'+it.id+'"]');if(s)s.value=it.type;});}
 il.addEventListener("change",function(e){var t=e.target,d=t.dataset,it;
  if(d.ion!=null){it=IND[w].find(function(x){return x.id==d.ion;});if(it)it.on=t.checked;}
  else if(d.ity!=null){it=IND[w].find(function(x){return x.id==d.ity;});if(it)it.type=t.value;}
  else if(d.ip!=null){it=IND[w].find(function(x){return x.id==d.ip;});var v=parseInt(t.value,10);if(it&&v>0)it.period=v;}
  else if(d.ic!=null){it=IND[w].find(function(x){return x.id==d.ic;});if(it)it.color=t.value;}
  render(w,false);});
 il.addEventListener("click",function(e){var id=e.target.dataset&&e.target.dataset.idel;if(id==null)return;IND[w]=IND[w].filter(function(x){return String(x.id)!==String(id);});refreshInd();render(w,false);});
 tb.querySelector("[data-vparmed]").onclick=function(){VP[w].armed=!VP[w].armed;
  if(VP[w].armed){DR[w].tool="pan";vpInfo(w,"клик по бару — профиль бара · протяжка — область");}
  else{VP[w].data=null;VP[w].t0=VP[w].t1=null;vpInfo(w,"профиль выключен");}
  syncTools(w);draw(w);};
 tb.querySelector("[data-vpclear]").onclick=function(){VP[w].data=null;VP[w].t0=VP[w].t1=null;VP[w].armed=false;vpInfo(w,"профиль сброшен");syncTools(w);draw(w);};
 tb.querySelectorAll("[data-tool]").forEach(function(b){b.onclick=function(){DR[w].tool=b.dataset.tool;if(b.dataset.tool!=="pan")VP[w].armed=false;syncTools(w);};});
 tb.querySelector("[data-dup]").onclick=function(){if(SEL[w]<0)return;var d=DR[w].items[SEL[w]],c=C(w),cp=JSON.parse(JSON.stringify(d));
  var a=tIndex(c,d.t0),b=tIndex(c,d.t1);if(a!=null&&b!=null){cp.t0=timeAt(c,a+2);cp.t1=timeAt(c,b+2);}
  DR[w].items.push(cp);SEL[w]=DR[w].items.length-1;saveDraw(w);syncProps(w);draw(w);toast("Копия создана");};
 tb.querySelector("[data-del]").onclick=function(){if(SEL[w]<0)return;DR[w].items.splice(SEL[w],1);SEL[w]=-1;saveDraw(w);syncProps(w);draw(w);toast("Фигура удалена");};
 tb.querySelector("[data-clear]").onclick=function(){DR[w].items=[];SEL[w]=-1;saveDraw(w);syncProps(w);draw(w);toast("Все фигуры удалены");};
 tb.querySelector("[data-viewreset]").onclick=function(){var c=C(w);c.viewT=null;c.view=null;render(w,true);toast("Вид сброшен");};
 tb.querySelector("[data-fs]").onclick=function(){toggleFs(I.panel);};
 tb.querySelectorAll("[data-opt]").forEach(function(inp){var k=inp.dataset.opt;
  if(inp.type==="checkbox"){inp.checked=!!OPT[k];inp.onchange=function(){OPT[k]=this.checked;saveOpt();render("live",false);render("hist",false);};}
  else if(inp.tagName==="SELECT"){inp.value=OPT[k];inp.onchange=function(){OPT[k]=this.value;saveOpt();draw("live");draw("hist");};}
  else{inp.value=OPT[k];inp.oninput=function(){var v=parseFloat(this.value);if(isNaN(v))return;
   if(k==="color"||k==="lw"||k==="fill")setProp(w,k,v);else OPT[k]=v;saveOpt();
   if(k==="vpBins"&&VP[w].data&&VP[w].t0!=null)fetchProfile(w,VP[w].t0,VP[w].t1);
   if(k==="fs"){render("live",false);render("hist",false);}else{draw("live");draw("hist");}};}});
 var stg=$(I.stage);
 stg.addEventListener("mousedown",function(e){onDown(w,e);},true);
 stg.addEventListener("touchstart",function(e){if(e.touches.length!==1)return;var t=e.touches[0];onDown(w,{clientX:t.clientX,clientY:t.clientY,preventDefault:function(){e.preventDefault();},stopPropagation:function(){e.stopPropagation();}});},{capture:true,passive:false});
 window.addEventListener("mousemove",function(e){if(curTab===(w==="hist"?"hist":"chart"))onMove(w,e);});
 window.addEventListener("touchmove",function(e){if(e.touches.length!==1)return;if(curTab!==(w==="hist"?"hist":"chart"))return;var t=e.touches[0];if(EDIT[w]||VP[w].drag){e.preventDefault();onMove(w,{clientX:t.clientX,clientY:t.clientY});}},{passive:false});
 window.addEventListener("mouseup",function(e){if(curTab===(w==="hist"?"hist":"chart"))onUp(w,e);});
 window.addEventListener("touchend",function(e){if(curTab!==(w==="hist"?"hist":"chart"))return;var t=e.changedTouches[0];if(t)onUp(w,{clientX:t.clientX,clientY:t.clientY});});
 stg.addEventListener("mouseleave",function(){$(I.bp).style.display="none";$(I.bt).style.display="none";crossHide(w);});
 attachAxis(w);syncTools(w);}
function attachAxis(w){var I=ids(w),xs=$(I.ax),ys=$(I.ay),gd=$(I.chart);
 function frac(cx){var fl=gd._fullLayout;if(!fl)return .5;var r=gd.getBoundingClientRect();return Math.min(1,Math.max(0,(cx-r.left-fl.margin.l)/Math.max(1,fl.width-fl.margin.l-fl.margin.r)));}
 function zx(f,fr){var c=C(w),fl=gd._fullLayout;if(!fl||!fl.xaxis||!c.win)return;var r=Array.isArray(fl.xaxis.range)?fl.xaxis.range:null;if(!r)return;
  var A=r[0]+c.win.lo,B=r[1]+c.win.lo,an=A+(B-A)*fr,na=an-(an-A)*f,nb=an+(B-an)*f;
  if(nb-na<8){var mm=(na+nb)/2;na=mm-4;nb=mm+4;}
  c.view=clampView(c,Math.round(na),Math.round(nb));syncViewT(c);applyView(w);}
 function zy(f,py){var fl=gd._fullLayout;if(!fl)return;var hit=axisAt(w,py);if(!hit||!Array.isArray(hit.ax.range))return;
  var key=(hit.key==="y")?"yaxis":(hit.key==="y2")?"yaxis2":"yaxis3";
  var r0=hit.ax.range,f0=1-(py-hit.off)/Math.max(1,hit.len),v=r0[0]+(r0[1]-r0[0])*f0;if(!isFinite(v))return;
  var lo=v-(v-r0[0])*f,hi=v+(r0[1]-v)*f;if(key==="yaxis2")lo=Math.max(0,lo);if(!(hi>lo))return;
  busy(w,260);var u={};u[key+".range"]=[lo,hi];Plotly.relayout(gd,u);draw(w);}
 var mode=null,last=0,acc=0,raf=0,fr=.5;
 function flush(){raf=0;if(!mode)return;var d=acc;acc=0;if(mode==="x")zx(Math.exp(-d/220),fr);else zy(Math.exp(d/220),last-gd.getBoundingClientRect().top);}
 function mv(e){if(mode==="x"){acc+=e.clientX-last;last=e.clientX;}else{acc+=e.clientY-last;last=e.clientY;}if(!raf)raf=requestAnimationFrame(flush);}
 function upl(){mode=null;document.removeEventListener("mousemove",mv);document.removeEventListener("mouseup",upl);document.body.style.cursor="";}
 function dn(e,m){e.preventDefault();e.stopPropagation();mode=m;last=(m==="x")?e.clientX:e.clientY;if(m==="x")fr=frac(e.clientX);acc=0;document.body.style.cursor=(m==="x")?"ew-resize":"ns-resize";document.addEventListener("mousemove",mv);document.addEventListener("mouseup",upl);}
 xs.onmousedown=function(e){dn(e,"x");};ys.onmousedown=function(e){dn(e,"y");};
 xs.onwheel=function(e){e.preventDefault();zx(Math.exp(e.deltaY/600),frac(e.clientX));};
 ys.onwheel=function(e){e.preventDefault();zy(Math.exp(e.deltaY/600),e.clientY-gd.getBoundingClientRect().top);};
 xs.ondblclick=function(){var c=C(w);c.viewT=null;c.view=null;render(w,true);};
 ys.ondblclick=function(){busy(w,260);Plotly.relayout(gd,{"yaxis.autorange":true});draw(w);};}
function toggleFs(id){var e=$(id);if(!e)return;var nat=document.fullscreenElement||document.webkitFullscreenElement;
 if(nat){var ex=document.exitFullscreen||document.webkitExitFullscreen;if(ex)ex.call(document);return;}
 if(FSEL===e){e.classList.remove("max");document.body.classList.remove("noscroll");FSEL=null;resizeAll();return;}
 var fb=function(){e.classList.add("max");document.body.classList.add("noscroll");FSEL=e;resizeAll();};
 var rq=e.requestFullscreen||e.webkitRequestFullscreen;
 if(rq){try{var p=rq.call(e);if(p&&p.catch)p.catch(fb);}catch(err){fb();}}else fb();}
function resizeAll(){setTimeout(function(){if(!plotlyOK())return;
 if(L.sd.length){Plotly.Plots.resize("chart");render("live",false);}
 if(H.sd.length){Plotly.Plots.resize("hchart");render("hist",false);if(H.trades.length){Plotly.Plots.resize("hEq");Plotly.Plots.resize("hEqR");}}
 if(L.res&&L.res.trades&&L.res.trades.length){Plotly.Plots.resize("hEqL");Plotly.Plots.resize("hEqRL");}},160);}
document.addEventListener("fullscreenchange",resizeAll);window.addEventListener("resize",resizeAll);
document.addEventListener("keydown",function(e){var w=(curTab==="hist")?"hist":"live";
 if(e.key==="Escape"){if(FSEL){FSEL.classList.remove("max");document.body.classList.remove("noscroll");FSEL=null;resizeAll();}
  SEL[w]=-1;DR[w].tool="pan";VP[w].armed=false;EDIT[w]=null;syncTools(w);draw(w);return;}
 var tg=(e.target.tagName||"").toLowerCase();if(tg==="input"||tg==="select"||tg==="textarea")return;
 if((e.key==="Delete"||e.key==="Backspace")&&SEL[w]>=0){e.preventDefault();DR[w].items.splice(SEL[w],1);SEL[w]=-1;saveDraw(w);syncProps(w);draw(w);toast("Фигура удалена");return;}
 if(e.ctrlKey&&(e.key==="d"||e.key==="D")&&SEL[w]>=0){e.preventDefault();var d=DR[w].items[SEL[w]],c=C(w),cp=JSON.parse(JSON.stringify(d));
  var a=tIndex(c,d.t0),b=tIndex(c,d.t1);if(a!=null&&b!=null){cp.t0=timeAt(c,a+2);cp.t1=timeAt(c,b+2);}
  DR[w].items.push(cp);SEL[w]=DR[w].items.length-1;saveDraw(w);syncProps(w);draw(w);return;}
 if(e.key==="ArrowLeft"||e.key==="ArrowRight"){
  var list=tradesOf(w),sel=selOf(w);if(!list.length)return;
  var nx=e.key==="ArrowLeft"?Math.max(0,sel-1):Math.min(list.length-1,sel+1);
  e.preventDefault();selectTradeGen(w,nx);}});
function switchTab(t){curTab=t;
 $("navChart").classList.toggle("active",t==="chart");$("navHist").classList.toggle("active",t==="hist");$("navJournal").classList.toggle("active",t==="journal");
 $("viewChart").style.display=t==="chart"?"":"none";$("viewHist").style.display=t==="hist"?"":"none";$("viewJournal").style.display=t==="journal"?"":"none";
 if(t==="chart"){resizeAll();loadLive();}
 if(t==="hist")startHist(false);
 if(t==="journal")loadJournal();}
function loadLive(){if(!plotlyOK())return;
 var sym=L.sym,tf=L.tf;
 if(L._sym!==sym||L._tf!==tf){L._sym=sym;L._tf=tf;L.view=null;L.viewT=null;}
 fetch("/api/focus",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({symbol:sym,tf:tf})}).catch(function(){});
 Promise.all([fetch("/api/candles?symbol="+sym+"&tf="+tf),fetch("/api/delta?symbol="+sym+"&tf="+tf)])
 .then(function(r){return Promise.all([r[0].ok?r[0].json():[],r[1].ok?r[1].json():[]]);})
 .then(function(a){
  if(L.sym!==sym||L.tf!==tf)return;
  var data=a[0]||[],dl=a[1]||[];if(!data.length)return;
  var oldFirst=L.data.length?L.data[0].time:null,oldView=L.view?{lo:L.view.lo,hi:L.view.hi}:null;
  L.data=data;L.deltaAgg={};dl.forEach(function(d){L.deltaAgg[d.time]=d.delta;});
  var dn=0;for(var i=0;i<data.length;i++){if(L.deltaAgg[data[i].time]!==undefined)dn++;}
  var de=$("tbLive").querySelector("[data-deltainfo]");if(de)de.textContent="дельта: "+dn+" из "+data.length+" баров";
  if(oldView&&oldFirst!=null&&data.length&&data[0].time===oldFirst)L.view=oldView;else L.view=null;
  render("live",false);}).catch(function(){});}
function t2Params(){return{narrow:Number($("pNarrow").value)||.5,wide:Number($("pWide").value)||3,vmult:Number($("pVmult").value)||1,nsess:Number($("pSess").value)||5,sessions:Number($("pSess").value)||5,closepos:Number($("pPos").value)||.6,outstanding:Number($("pOut").value)||1.5,skip_min:Number($("pSkip").value)||0,mid_bar:$("pMid").checked,narrow_vol:Number($("pNvol").value)||1,max_tests:Number($("pMaxT").value)||12,surge_mult:Number($("pSurge").value)||2,entry_frac:Number($("eFrac").value)||.25,stop_buf:Number($("eBuf").value)||0,ema_period:Number($("eEma").value)||50,be_hours:Number($("eBe").value)||4,wait_bars:Number($("eWait").value)||12,t1_frac:Number($("eT1").value)||.5};}
function t1Params(){return{vol_mult:Number($("t1Vol").value)||1.2,outstanding:Number($("t1Out").value)||1.5,wait_bars:Number($("t1Wait").value)||3,limit_frac:Number($("t1Frac").value)||.25,stop_buf:Number($("t1Buf").value)||2,t1_r:Number($("t1R1").value)||2,t2_r:Number($("t1R2").value)||4,t1_frac:Number($("t1Part").value)||.5,limit_wait:Number($("t1Life").value)||24,sess_end:$("t1End").value||"01:45",close_before:Number($("t1Close").value)||1,nsess:Number($("pSess").value)||5};}
function stratParams(){var p=t2Params(),q=t1Params();for(var k in q)p[k]=q[k];return p;}
function stratInfo(t){var e=$("tbLive").querySelector("[data-stratinfo]");if(e)e.textContent=t;}
function applyChartStrategy(silent){
 var tb=$("tbLive"),ss=tb.querySelector("[data-strat]");if(ss)L.stratKind=ss.value;
 if(L.stratKind==="t1"&&L.tf!==300){
  L.tf=300;L.view=null;L.viewT=null;L.tmap={};
  tb.querySelectorAll("[data-tf]").forEach(function(x){x.classList.toggle("on",Number(x.dataset.tf)===300);});
  loadLive();if(!silent)toast("Тест1 считается на 5м — ТФ переключён");}
 if(!silent)stratInfo("считается…");
 fetch("/api/chart/strategy",{method:"POST",headers:{"Content-Type":"application/json"},
  body:JSON.stringify({symbol:L.sym,tf:(L.stratKind==="t1"?300:L.tf),strategy:L.stratKind,p:stratParams(),money:moneyParams()})})
 .then(function(r){return r.json().then(function(j){return{ok:r.ok,j:j};});})
 .then(function(res){var j=res.j;
  if(!res.ok||j.error){L.stratOn=false;stratInfo("⚠ "+(j.error||("HTTP "+res.status)));if(!silent)toast(j.error||"Ошибка стратегии");syncTools("live");render("live",false);return;}
  L.strat=j;L.stratOn=true;
  if(L.sel>=(j.trades||[]).length)L.sel=-1;
  L.res=(j.trades&&j.trades.length)?{trades:j.trades,stats:j.stats,money:j.money}:null;
  var st=j.start?fmtTs(j.start,86400):"—";
  stratInfo("с "+st+" · "+(j.prev||"")+" → "+L.sym+" · "+(TFN[j.tf]||j.tf)+" · баров "+j.bars+" · сделок "+(j.trades||[]).length+" · сигналов "+(j.signals||[]).length);
  if(L.res){paintStats(L.res,"L");paintEq(L.res,"L");}else{clearResults("L");}
  paintInsp("live");
  render("live",false);syncTools("live");
  if(!silent){beep("ok");toast("Стратегия применена с экспирации "+(j.prev||"")+" · сделок "+(j.trades||[]).length);}
 }).catch(function(e){stratInfo("⚠ "+e);if(!silent)toast(String(e));});}
function removeChartStrategy(){L.strat=null;L.stratOn=false;L.sel=-1;L.res=null;stratInfo("не применена");clearResults("L");paintInsp("live");render("live",false);syncTools("live");toast("Стратегия убрана");}
function refreshChartStrategy(){if(L.stratOn)applyChartStrategy(true);}
function applyHistTf(){if(!H.ready)return;H.data=aggregate(H.base,H.tf);H.deltaAgg={};H.view=null;H.viewT=null;H.tmap={};render("hist",true);}
function startHist(force){
 if(H.ready&&!force){render("hist",false);if(H.trades.length){paintEq({trades:H.trades,money:H.money},"");}return;}
 if(H.poll){clearInterval(H.poll);H.poll=null;}
 var first=true;
 var tick=function(){var url="/api/history/data?fam="+H.fam+"&adjust="+($("adjRoll").checked?1:0)+((force&&first)?"&force=1":"");first=false;
  fetch(url).then(function(r){return r.json();}).then(function(j){
   if(j.ready){if(H.poll){clearInterval(H.poll);H.poll=null;}
    H.ready=true;H.base=j.candles;H.rolls=j.rolls||[];H.adj=!!j.adjust;
    T("hRange",j.from+" — "+j.to);T("hContracts",(j.contracts||[]).join(" → ")+" · склейка "+(H.adj?"с коррекцией":"без"));
    $("hEmpty").style.display="none";$("hProg").style.width="100%";
    var last=H.base[H.base.length-1];
    setBox("hStatus","✅ История: "+H.base.length.toLocaleString("ru-RU")+" баров. Последний "+fmtTs(last.time,300)+" · цена "+num(last.close)+". Нажми «Применить».","ok");
    applyHistTf();
    if(H._reapply){H._reapply=false;if(H.applied.t1)applyT1();if(H.applied.t2)applyT2();}
   }else{var pct=j.total?Math.round(j.done/j.total*100):0;$("hProg").style.width=pct+"%";
    setBox("hStatus","⏳ Качаю "+H.fam+" 2026: "+j.done+"/"+j.total+" ("+pct+"%)\n"+(j.log||[]).join("\n")+(j.error?("\n⚠ "+j.error):""),j.error?"err":"");}})
  .catch(function(e){setBox("hStatus","❌ "+e,"err");});};
 tick();if(!H.ready)H.poll=setInterval(tick,1500);}
function setBox(id,t,k){var e=$(id);if(!e)return;e.className="box"+(k?" "+k:"");e.textContent=t;}
function moneyParams(){return{capital:Number($("mCap").value)||300000,risk_pct:Number($("mRisk").value)||2};}
function filtParams(){return{ex_days:$("fDays").value,ex_hours:$("fHours").value,max_stop:Number($("fStop").value)||0};}
function syncResBtns(){var a=$("resT1"),b=$("resT2");if(a)a.classList.toggle("on",RES.src==="t1");if(b)b.classList.toggle("on",RES.src==="t2");}
function useSource(src){var r=src==="t2"?H.t2res:H.t1res;if(!r){toast("Эта стратегия не применена");return;}
 RES.src=src;H.trades=r.trades||[];H.stats=r.stats||null;H.money=r.money||null;H.sel=-1;
 paintStats(r,"");paintEq(r,"");paintInsp("hist");fitTrades();syncResBtns();}
function fitTrades(){if(!H.trades.length||!H.data.length)return;
 var t0=bucket(H.trades[0].entry_time,H.tf),t1=bucket(H.trades[H.trades.length-1].exit_time||H.trades[H.trades.length-1].entry_time,H.tf);
 var a=0,b=H.data.length-1;
 for(var i=0;i<H.data.length;i++){if(H.data[i].time>=t0){a=i;break;}}
 for(var j=H.data.length-1;j>=0;j--){if(H.data[j].time<=t1){b=j;break;}}
 if(b-a+1<=MAXVIEW){H.view=clampView(H,a-3,b+3);render("hist",false);}else selectTradeGen("hist",H.trades.length-1);}
function specReady(){var s=SPECS[H.fam];var ok=s&&Number(s.tick)>0&&Number(s.tick_value)>0&&Number(s.margin)>0;if(!ok&&typeof colOpen==="function")colOpen("spec");return ok;}
function applyT1(){if(!H.ready){toast("История ещё загружается");return;}if(!specReady()){toast("Заполни спецификацию");return;}
 T("stT1","считается…");
 fetch("/api/history/run",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({fam:H.fam,money:moneyParams(),filters:filtParams(),honest:$("honest").checked,mode:($("t1New").checked?"new":"old"),t1:t1Params()})})
 .then(function(r){return r.json().then(function(j){return{ok:r.ok,j:j};});})
 .then(function(res){var j=res.j;
  if(!res.ok||j.error){T("stT1","ошибка");setBox("runStatus","❌ Тест1: "+(j.error||("HTTP "+res.status)),"err");toast("Тест1: ошибка");return;}
  H.trades=j.trades||[];H.stats=j.stats;H.money=j.money;H.sel=-1;H.applied.t1=true;H.t1res=j;RES.src="t1";syncResBtns();
  paintStats(j,"");paintEq(j,"");syncApplied();paintInsp("hist");
  if(H.trades.length){fitTrades();T("stT1","применена · "+H.trades.length+" сделок");beep("ok");toast("Тест1: "+H.trades.length+" сделок");}
  else{render("hist",false);T("stT1","применена · 0 сделок");setBox("runStatus","Тест1: сделок нет.","warn");toast("Тест1: сделок нет");}})
 .catch(function(e){T("stT1","ошибка");setBox("runStatus","❌ Тест1: "+e,"err");toast(String(e));});}
function removeT1(){H.applied.t1=false;H.t1res=null;if(RES.src==="t1")RES.src=H.t2res?"t2":"t1";syncResBtns();
 H.trades=[];H.stats=null;H.money=null;H.sel=-1;clearResults("");setBox("runStatus","Тест1 убрана.");render("hist",false);syncApplied();toast("Тест1 убрана");}
function applyT2(){if(!H.ready){toast("История ещё загружается");return;}if(!specReady()){toast("Заполни спецификацию");return;}
 if(H.tf!==3600&&H.tf!==86400){H.tf=3600;$("tbHist").querySelectorAll("[data-tf]").forEach(function(x){x.classList.toggle("on",Number(x.dataset.tf)===3600);});applyHistTf();toast("Тест2 на 1ч — ТФ переключён");}
 T("stT2","считается…");var p=t2Params();p.tf=H.tf;p.fam=H.fam;p.money=moneyParams();
 fetch("/api/test2/run",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(p)})
 .then(function(r){return r.json().then(function(j){return{ok:r.ok,j:j};});})
 .then(function(res){var j=res.j;
  if(!res.ok||j.error){T("stT2","ошибка");toast("Тест2: "+(j.error||("HTTP "+res.status)));return;}
  H.t2=j.signals||[];H.tests=j.tests||[];H.applied.t2=true;
  H.t2res={trades:j.trades||[],stats:j.stats||null,money:j.money||null};
  RES.src="t2";H.trades=H.t2res.trades;H.stats=H.t2res.stats;H.money=H.t2res.money;H.sel=-1;
  syncApplied();T("stT2","применена · "+H.t2.length+" сигналов · "+H.trades.length+" сделок");
  paintStats(H.t2res,"");paintEq(H.t2res,"");paintInsp("hist");syncResBtns();
  render("hist",false);beep("ok");toast("Тест2: "+H.t2.length+" сигналов, "+H.trades.length+" сделок");})
 .catch(function(e){T("stT2","ошибка");toast(String(e));});}
function removeT2(){H.applied.t2=false;H.t2=null;H.tests=null;H.t2res=null;if(RES.src==="t2")RES.src=H.t1res?"t1":"t2";syncResBtns();render("hist",false);syncApplied();T("stT2","не применена");toast("Тест2 убрана");}
function applySurge(){if(!H.ready){toast("История ещё загружается");return;}
 var p=t2Params();p.tf=H.tf;p.fam=H.fam;
 fetch("/api/surge/run",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(p)})
 .then(function(r){return r.json().then(function(j){return{ok:r.ok,j:j};});})
 .then(function(res){var j=res.j;if(!res.ok||j.error){toast("Перебой: "+(j.error||("HTTP "+res.status)));return;}
  H.surge=j.signals||[];H.applied.surge=true;syncApplied();render("hist",false);beep("ok");
  toast(H.surge.length?("Перебой: "+H.surge.length+" сигналов"):"Перебой: сигналов нет");})
 .catch(function(e){toast(String(e));});}
function removeSurge(){H.applied.surge=false;H.surge=null;render("hist",false);syncApplied();toast("Перебой убран");}
function syncApplied(){
 $("btnT1").textContent=H.applied.t1?"Убрать Тест1":"Применить Тест1";$("btnT1").classList.toggle("on",H.applied.t1);
 $("btnT2").textContent=H.applied.t2?"Убрать Тест2":"Применить Тест2";$("btnT2").classList.toggle("on",H.applied.t2);
 var on=[];if(H.applied.t1)on.push("Тест1");if(H.applied.t2)on.push("Тест2");if(H.applied.surge)on.push("Перебой");
 T("applied",on.length?("применено: "+on.join(" + ")):"ничего не применено");
 var bs=$("btnSurge");if(bs){bs.textContent=H.applied.surge?"Убрать перебой":"Применить перебой";bs.classList.toggle("on",H.applied.surge);}
 T("stSurge",H.applied.surge?((H.surge||[]).length+" сигналов"):"не применён");colSummary();}
function clearResults(sfx){
 var ids2=["moneyStats","rStats","tbody"];
 ids2.forEach(function(k){var e=$(k+sfx);if(e)e.innerHTML=(k==="tbody")?'<tr><td colspan="12" style="text-align:center;color:var(--muted)">Стратегия не применена.</td></tr>':"";});
 T("resTag"+sfx,"не применена");
 var ic=$("inspCard"+sfx);if(ic)ic.style.display="none";
 if(plotlyOK()){try{Plotly.purge("hEq"+sfx);Plotly.purge("hEqR"+sfx);}catch(e){}}
}
function paintStats(j,sfx){
 if(!j||!j.stats||!j.money)return;
 var s=j.stats,m=j.money,rs=(j.trades||[]).map(function(t){return t.result_r;});
 var exp=rs.length?rs.reduce(function(a,b){return a+b;},0)/rs.length:0,st=0,mx=0;
 rs.forEach(function(r){if(r<=0){st++;mx=Math.max(mx,st);}else st=0;});
 T("resTag"+sfx,s.total+" сделок · "+rub(m.final)+" ₽");
 var ms=$("moneyStats"+sfx);
 if(ms)ms.innerHTML='<span>Старт<b>'+rub(m.capital)+' ₽</b></span><span>Итог<b>'+rub(m.final)+' ₽</b></span><span>Прибыль<b class="'+(m.profit>=0?"win":"loss")+'">'+(m.profit>=0?"+":"")+rub(m.profit)+' ₽</b></span><span>Доходность<b class="'+(m.return_pct>=0?"win":"loss")+'">'+(m.return_pct>=0?"+":"")+m.return_pct+'%</b></span><span>Просадка<b class="loss">−'+rub(m.maxdd)+' ₽</b></span><span>Издержки<b>'+rub(m.fees)+' ₽</b></span><span>Шаг<b>'+num(m.tick)+' = '+num(m.tick_value)+' ₽</b></span>';
 var rS=$("rStats"+sfx);
 if(rS)rS.innerHTML='<span>Сделок<b>'+s.total+'</b></span><span>Winrate<b>'+s.winrate+'%</b></span><span>PF<b>'+(s.pf!==null?s.pf:"—")+'</b></span><span>ΣR<b class="'+(s.total_r>=0?"win":"loss")+'">'+(s.total_r>=0?"+":"")+s.total_r+'</b></span><span>Ожидание<b class="'+(exp>=0?"win":"loss")+'">'+(exp>=0?"+":"")+exp.toFixed(2)+'R</b></span><span>Серия убытков<b>'+mx+'</b></span>';
 var tb=$("tbody"+sfx);if(!tb)return;tb.innerHTML="";
 if(!(j.trades||[]).length){tb.innerHTML='<tr><td colspan="12" style="text-align:center;color:var(--muted)">Сделок нет.</td></tr>';return;}
 j.trades.forEach(function(t,i){var tr=document.createElement("tr");
  tr.innerHTML='<td>'+(i+1)+'</td><td>'+fmtTs(t.entry_time,300)+'</td><td style="text-align:left"><span class="'+(t.direction==="long"?"win":"loss")+'">'+(t.direction==="long"?"Long":"Short")+'</span></td><td>'+num(t.entry)+'</td><td>'+num(t.stop)+'</td><td>'+num(t.target1)+'</td><td>'+num(t.target)+'</td><td>'+fmtTs(t.exit_time,300)+'</td><td>'+(t.steps!=null?(t.steps>0?"+":"")+t.steps:"—")+'</td><td>'+t.qty+'</td><td class="'+(t.pnl_rub>=0?"win":"loss")+'">'+(t.pnl_rub>=0?"+":"")+rub(t.pnl_rub)+'</td><td class="'+(t.result_r>0?"win":"loss")+'">'+(t.result_r>0?"+":"")+t.result_r+'R</td>';
  tr.title=t.note||"";tr.onclick=function(){selectTradeGen(sfx==="L"?"live":"hist",i);};tb.appendChild(tr);});
 var box=$("runStatus"+sfx);
 if(box){box.className="box ok";box.textContent="✅ "+s.total+" сделок · прибыль "+(m.profit>=0?"+":"")+rub(m.profit)+" ₽. Кликни строку — уровни на графике.";}
}
function paintEq(j,sfx){
 if(!plotlyOK()||!j||!(j.trades||[]).length){if(plotlyOK()){try{Plotly.purge("hEq"+sfx);Plotly.purge("hEqR"+sfx);}catch(e){}}return;}
 var c=0,x=[],y=[],col=[];
 j.trades.forEach(function(t,i){c+=t.result_r;x.push(i+1);y.push(Number(c.toFixed(2)));col.push(t.result_r>0?UP:DN);});
 Plotly.react("hEq"+sfx,[{x:x,y:y,type:"scatter",mode:"lines+markers",line:{color:GREEN,width:2},marker:{size:5,color:col}}],
  {paper_bgcolor:"#fff",plot_bgcolor:"#fff",font:{color:INK,size:11},margin:{l:52,r:14,t:22,b:26},showlegend:false,title:{text:"Кривая результата в R",font:{size:12},x:.01},xaxis:{gridcolor:"#eceff4",zeroline:false},yaxis:{gridcolor:"#eceff4",zeroline:true,zerolinecolor:DN}},{responsive:true,displayModeBar:false});
 if(!j.money)return;
 var x2=[0],y2=[j.money.capital],c2=[BLUE];
 j.trades.forEach(function(t,i){x2.push(i+1);y2.push(t.equity);c2.push(t.pnl_rub>=0?UP:DN);});
 Plotly.react("hEqR"+sfx,[{x:x2,y:y2,type:"scatter",mode:"lines+markers",line:{color:BLUE,width:2},marker:{size:5,color:c2}}],
  {paper_bgcolor:"#fff",plot_bgcolor:"#fff",font:{color:INK,size:11},margin:{l:74,r:14,t:22,b:26},showlegend:false,title:{text:"Капитал, ₽",font:{size:12},x:.01},xaxis:{gridcolor:"#eceff4",zeroline:false},yaxis:{gridcolor:"#eceff4",tickformat:",.0f",zeroline:false}},{responsive:true,displayModeBar:false});
}
function paintInsp(w){
 var sfx=(w==="live"?"L":""),card=$("inspCard"+sfx);if(!card)return;
 var list=tradesOf(w),sel=selOf(w);
 if(sel<0||!list[sel]){card.style.display="none";return;}
 card.style.display="";var t=list[sel],sp=(w==="live"?specFor(L.sym):curSpec()),lv=levels(t,sp);
 T("inspHead"+sfx,"#"+(sel+1)+" · "+fmtTs(t.entry_time,300)+" · "+(t.result_r>0?"+":"")+t.result_r+"R");
 var h='<thead><tr><th>Уровень</th><th>Цена</th><th>Шагов</th><th>R</th><th>₽ на '+t.qty+'</th><th>Статус</th></tr></thead><tbody>';
 lv.forEach(function(o){var c=LVC[o.key];
  if(!o.hit){h+='<tr class="off"><td><i style="background:'+c+'"></i>'+LVN[o.key]+'</td><td>—</td><td>—</td><td>—</td><td>—</td><td>не достигнут</td></tr>';return;}
  var cl=o.r>.001?"win":o.r<-.001?"loss":"";
  var st=o.key==="entry"?"точка входа":o.key==="exit"?"фактический выход":o.key==="stop"?((t.note||"").indexOf("б/у")>=0?"перенесён в б/у":"за экстремумом"):"исполнен";
  h+='<tr><td><i style="background:'+c+'"></i>'+LVN[o.key]+'</td><td><b>'+num(o.price)+'</b></td><td class="'+cl+'">'+(o.steps>0?"+":"")+Math.round(o.steps)+'</td><td class="'+cl+'">'+(o.r>0?"+":"")+o.r.toFixed(2)+'R</td><td class="'+cl+'">'+(o.rub>0?"+":"")+rub(o.rub)+'</td><td>'+st+'</td></tr>';});
 $("lvTable"+sfx).innerHTML=h+'</tbody>';
 var risk=Math.abs(t.entry-t.stop),t2=lv[3],rr=(t2.hit&&risk)?(Math.abs(t2.price-t.entry)/risk):null;
 $("inspChips"+sfx).innerHTML='<span>Направление<b class="'+(t.direction==="long"?"win":"loss")+'">'+(t.direction==="long"?"Long":"Short")+'</b></span><span>Контрактов<b>'+t.qty+'</b></span><span>Стоп, шагов<b>'+Math.round(risk/(Number(sp.tick)||10))+'</b></span><span>Риск<b class="loss">'+rub(t.risk_rub)+' ₽</b></span><span>Плечо<b>'+(rr?("1 : "+rr.toFixed(1)):"—")+'</b></span><span>Результат<b class="'+(t.pnl_rub>=0?"win":"loss")+'">'+(t.pnl_rub>=0?"+":"")+rub(t.pnl_rub)+' ₽</b></span>';
}
function selectTradeGen(w,i){
 var list=tradesOf(w);if(!list.length)return;
 var cur=selOf(w),nx=(cur===i?-1:i);
 if(w==="hist")H.sel=nx;else L.sel=nx;
 var sfx=(w==="live"?"L":""),rows=$("tbody"+sfx).querySelectorAll("tr");
 for(var k=0;k<rows.length;k++)rows[k].classList.toggle("sel",k===nx);
 paintInsp(w);
 if(nx>=0){var c=C(w),t=list[nx],a=0,b=c.data.length-1;
  for(var j=0;j<c.data.length;j++){if(c.data[j].time>=bucket(t.entry_time,c.tf)){a=j;break;}}
  for(var j2=c.data.length-1;j2>=0;j2--){if(c.data[j2].time<=bucket(t.exit_time,c.tf)){b=j2;break;}}
  var pad=Math.max(14,Math.round((b-a)*.9));c.view=clampView(c,Math.max(0,a-pad),Math.min(c.data.length-1,b+pad));}
 render(w,false);
}
function loadJournal(){fetch("/api/trades").then(function(r){return r.json();}).then(function(j){JROWS=j||[];renderJournal();}).catch(function(){});}
function renderJournal(){var q=($("jSearch").value||"").toLowerCase(),f=$("jFilter").value;
 var rows=JROWS.filter(function(t){if(q&&((t.symbol||"")+(t.note||"")).toLowerCase().indexOf(q)<0)return false;if(f==="open")return t.status==="open";if(f==="closed")return t.status==="closed";return true;});
 var tb=$("jbody");tb.innerHTML="";
 if(!rows.length){tb.innerHTML='<tr><td colspan="11" style="text-align:center;color:var(--muted)">Сделок нет.</td></tr>';return;}
 rows.forEach(function(t){var tr=document.createElement("tr");
  tr.innerHTML='<td>'+t.ts+'</td><td>'+t.symbol+'</td><td style="text-align:left">'+(t.direction==="long"?"Long":"Short")+'</td><td>'+num(t.entry)+'</td><td>'+num(t.stop)+'</td><td>'+(t.exit_price!=null?num(t.exit_price):"—")+'</td><td>'+(t.qty||1)+'</td><td>'+(t.pnl_rub!=null?rub(t.pnl_rub):"—")+'</td><td>'+(t.result_r!=null?t.result_r+"R":"—")+'</td><td>'+(t.status==="open"?'<span class="pill on">открыта</span>':'<span class="pill">закрыта</span>')+'</td><td><button class="danger" data-del="'+t.id+'">✕</button></td>';
  tb.appendChild(tr);});
 tb.querySelectorAll("[data-del]").forEach(function(b){b.onclick=function(){if(!confirm("Удалить сделку?"))return;fetch("/api/trades/"+b.dataset.del,{method:"DELETE"}).then(loadJournal);};});}
function deltaCard(){var box=$("dStats");if(!box)return;
 fetch("/api/delta/stats?symbol="+encodeURIComponent(L.sym)+"&tf="+L.tf).then(function(r){return r.json();}).then(function(j){
  var t=j.today||{},a=j.total||{},p=j.tape||{},now=Math.round(Date.now()/1000);
  var fresh=p.last_trade&&(now-p.last_trade)<180;
  var pill=$("dTape");if(pill){pill.className="pill "+(fresh?"on":"off");pill.textContent=fresh?"лента: идёт":(p.trades?"лента: молчит":"лента: нет данных");}
  var dv=Number(t.delta||0);
  box.innerHTML='<span>Дельта за сессию<b class="'+(dv>=0?"win":"loss")+'">'+(dv>=0?"+":"")+rub(dv)+'</b></span><span>Баров с дельтой<b>'+rub(t.bars||0)+'</b></span><span>Всего в базе<b>'+rub(a.bars||0)+'</b></span><span>Сделок в ленте<b>'+rub(p.trades||0)+'</b></span><span>Последний тик<b>'+(p.last_trade?fmtTs(p.last_trade,60):"нет")+'</b></span><span>Записано<b>'+rub(window.DSTATF||0)+'</b></span>';
  var warn="";
  if(!p.trades){var codes=Object.keys(p.http||{}).map(function(k){return k+"×"+p.http[k];}).join(", ");warn="⚠ Лента не даёт данных. Коды: "+(codes||"нет")+(p.errors&&p.errors.length?(" · "+p.errors.join(" | ")):"");}
  else if(!fresh)warn="Лента замолчала "+Math.round((now-p.last_trade)/60)+" мин назад — рынок закрыт или обрыв. Накопленное сохранено.";
  var e2=$("dWarn");if(!e2){var host=box.parentNode;if(host){e2=document.createElement("div");e2.id="dWarn";e2.className="note";e2.style.marginTop="8px";host.appendChild(e2);}}
  if(e2){e2.textContent=warn;e2.style.color=warn?"#8a5a06":"";}
 }).catch(function(){var pill=$("dTape");if(pill){pill.className="pill off";pill.textContent="лента: нет связи";}});}
function pollStatus(){fetch("/api/status").then(function(r){return r.json();}).then(function(j){
 var w=$("ws");w.textContent="WS: "+(j.ws?"ok":"off")+" | свечи: "+((j.bars&&j.bars.ok)?"live":"off")+" | сделок "+j.trades;
 w.classList.toggle("bad",!j.ws);
 $("dPill").className="pill "+(j.delta.paused?"off":"on");$("dPill").textContent=j.delta.paused?"пауза":"копится";
 T("dLast",j.delta.last?("сброс "+fmtTs(j.delta.last,60)):"сброса ещё не было");
 T("dTag",L.sym+" · "+(TFN[L.tf]||L.tf));window.DSTATF=j.delta.flushed;deltaCard();
 if(curTab==="chart"){loadLive();refreshChartStrategy();}}).catch(function(){});}
function loadSpecs(){return fetch("/api/specs").then(function(r){return r.json();}).then(function(arr){SPECS={};arr.forEach(function(s){SPECS[s.fam]=s;});renderSpecTbl();updateSpec();});}
function renderSpecTbl(){var tb=$("specTbl").querySelector("tbody");if(!tb)return;tb.innerHTML="";
 FAMS.forEach(function(f){var s=SPECS[f.fam]||{tick:0,tick_value:0,margin:0};
  var ok=Number(s.tick)>0&&Number(s.tick_value)>0&&Number(s.margin)>0;
  var tr=document.createElement("tr");if(f.fam===H.fam)tr.className="cur";
  var src=s.source==="api"?'<span class="pill on">API</span>':(s.source==="manual"?'<span class="pill">вручную</span>':'<span class="pill off">не задано</span>');
  var when=s.updated?fmtTs(s.updated,60):"";
  tr.innerHTML='<td><b>'+f.name+'</b></td><td>'+(s.symbol||"—")+'</td><td><input type="number" data-fam="'+f.fam+'" data-k="tick" step="0.01" min="0" value="'+(s.tick||"")+'"></td><td><input type="number" data-fam="'+f.fam+'" data-k="tick_value" step="0.01" min="0" value="'+(s.tick_value||"")+'"></td><td><input type="number" data-fam="'+f.fam+'" data-k="margin" step="10" min="0" value="'+(s.margin||"")+'"></td><td>'+src+(when?'<div class="note">'+when+'</div>':'')+(ok?'':'<div class="note" style="color:#8a5a06">заполни</div>')+'</td>';
  tb.appendChild(tr);});
 tb.querySelectorAll("input").forEach(function(inp){inp.onchange=function(){saveSpec(inp.dataset.fam);};});}
function saveSpec(fam){var row={fam:fam};
 ["tick","tick_value","margin"].forEach(function(k){var e2=$("specTbl").querySelector('input[data-fam="'+fam+'"][data-k="'+k+'"]');row[k]=e2?Number(e2.value)||0:0;});
 fetch("/api/specs/set",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(row)})
 .then(function(r){return r.json();}).then(function(j){if(j.spec){SPECS[fam]=j.spec;renderSpecTbl();updateSpec();toast("Спецификация "+fam+" сохранена");
  if(H.fam===fam){if(H.applied.t1)applyT1();if(H.applied.t2)applyT2();}
  if(L.stratOn)applyChartStrategy(true);}});}
function updateSpec(){var e=$("specInfo");if(!e)return;var s=SPECS[H.fam];var f=FAMS.find(function(x){return x.fam===H.fam;})||{name:H.fam};
 T("specTag",f.name);colSummary();
 if(!s||!(Number(s.tick)>0&&Number(s.tick_value)>0&&Number(s.margin)>0)){e.innerHTML="<b>"+f.name+"</b> · нажми «Взять из API» или заполни шаг, стоимость шага и ГО вручную.";return;}
 var tick=Number(s.tick),tv=Number(s.tick_value),mg=Number(s.margin);
 var cap=Number($("mCap").value)||300000,rp=Number($("mRisk").value)||2;
 var maxQ=Math.floor(cap/mg),riskRub=cap*rp/100,byRisk=Math.floor(riskRub/(10*tv));
 var src=s.source==="api"?("API, контракт "+(s.symbol||"—")+(s.updated?", "+fmtTs(s.updated,60):"")):"вручную";
 e.innerHTML="<b>"+f.name+"</b> · шаг "+num(tick)+" = "+num(tv)+" ₽ · ГО "+rub(mg)+" ₽ · источник: "+src+"<br>Пример: 109800 → 109900 = "+(100/tick).toFixed(0)+" шагов = "+rub(100/tick*tv)+" ₽ на контракт. По ГО влезает <b>"+maxQ+"</b> контр., по риску при стопе 10 шагов — <b>"+byRisk+"</b>. В дело идёт меньшее.<br><span style='color:#8a5a06'>Склеенная история за год считается по текущей спецификации.</span>";}
function syncSpecs(silent){var btn=$("specSync");if(btn){btn.disabled=true;btn.textContent="Беру из API…";}
 fetch("/api/specs/sync",{method:"POST",headers:{"Content-Type":"application/json"},body:"{}"})
 .then(function(r){return r.json();}).then(function(j){
  if(btn){btn.disabled=false;btn.textContent="⟳ Взять из API";}
  if(j.specs){SPECS={};j.specs.forEach(function(s){SPECS[s.fam]=s;});renderSpecTbl();updateSpec();}
  if(!silent)toast(j.note||("Обновлено: "+(j.updated||0)));
  if(H.applied.t1)applyT1();if(H.applied.t2)applyT2();if(L.stratOn)applyChartStrategy(true);})
 .catch(function(){if(btn){btn.disabled=false;btn.textContent="⟳ Взять из API";}if(!silent)toast("Не удалось взять из API");});}
function showRaw(){var box=$("specRawBox");if(!box)return;if(box.style.display!=="none"){box.style.display="none";return;}
 box.style.display="";box.textContent="Запрашиваю поля…";var s=SPECS[H.fam]||{},sym=s.symbol||"";
 fetch("/api/instrument?fam="+H.fam+(sym?"&symbol="+encodeURIComponent(sym):"")).then(function(r){return r.json();})
 .then(function(j){box.textContent="Контракт: "+j.symbol+"\nНормализовано: "+JSON.stringify(j.norm)+"\nОшибки: "+JSON.stringify(j.errors)+"\n\nСырой ответ:\n"+JSON.stringify(j.raw,null,1);})
 .catch(function(e){box.textContent="Ошибка: "+e;});}
function tokPaint(j){var p=$("tokPill"),m=$("tokMsg"),e=$("boot");
 if(p){p.className="pill "+(j.ok?"on":"off");p.textContent=j.ok?"работает":"отказ";}
 if(e){var base=e.textContent.split(" · ")[0];e.textContent=base+(j.ok?" · токен ok":" · токен отказ");e.classList.toggle("bad",!j.ok);}
 if(m){if(j.ok){m.innerHTML="Access-токен получен, лента и свечи авторизованы. Длина refresh-токена: "+(j.token_len||0)+" симв.";m.style.color="";}
  else{var d=(j.diag&&j.diag.length)?j.diag[j.diag.length-1]:null;
   var why=d?("последний ответ: "+(d.status!=null?("HTTP "+d.status):"сеть/таймаут")+" · "+(d.body||"")):"ответов нет";
   m.innerHTML="<b style='color:#8a1414'>Обмен refresh-токена не проходит.</b> "+why+"<br>Выпиши новый токен и вставь в поле ниже.";}}
}
function tokCheck(){fetch("/api/token").then(function(r){return r.json();}).then(tokPaint).catch(function(){});}
function tokDiag(){var b=$("tokDiagBox");if(!b)return;if(b.style.display!=="none"){b.style.display="none";return;}
 b.style.display="";b.textContent="Проверяю…";
 fetch("/api/token/diag").then(function(r){return r.json();}).then(function(j){
  b.textContent="Длина токена: "+j.token_len+" · окончание: …"+j.token_tail+"\nСвечи WS: "+(j.bars_ok?"ok":"нет")+" · Лента WS: "+(j.ws?"ok":"нет")+"\n\nHTTP-история:\n"+JSON.stringify(j.http_history,null,1)+"\n\nOAuth попытки:\n"+j.oauth.map(function(o){return o.mode+" "+o.url+"\n  → "+(o.status!=null?("HTTP "+o.status):"сеть/таймаут")+"  "+(o.body||"");}).join("\n\n");})
 .catch(function(e){b.textContent="Ошибка: "+e;});}
function tokSave(){var v=$("tokInput").value.trim();if(v.length<20){toast("Скопируй токен целиком");return;}
 var b=$("tokSave");b.disabled=true;b.textContent="Сохраняю…";
 fetch("/api/token/set",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({token:v})})
 .then(function(r){return r.json().then(function(j){return{ok:r.ok,j:j};});})
 .then(function(res){b.disabled=false;b.textContent="Сохранить и переподключить";
  if(!res.ok||res.j.error){toast(res.j.error||"Не удалось сохранить");return;}
  $("tokInput").value="";tokPaint(res.j);toast(res.j.ok?"Токен принят, сокеты переподключаются":"Токен сохранён, но отвергнут — смотри диагностику");
  if(res.j.ok)setTimeout(function(){if(curTab==="chart")loadLive();},2500);})
 .catch(function(e){b.disabled=false;b.textContent="Сохранить и переподключить";toast(String(e));});}
var COLK="col54";var COLST={spec:true,strat:true};
try{var _cs=localStorage.getItem(COLK);if(_cs)COLST=Object.assign(COLST,JSON.parse(_cs));}catch(e){}
function colSave(){try{localStorage.setItem(COLK,JSON.stringify(COLST));}catch(e){}}
function colMake(card,key,inner){if(!card||card.dataset.col)return;card.dataset.col=key;card.classList.add("col-card");
 var h=card.querySelector("h3");if(!h)return;h.classList.add("col-h");
 var chev=document.createElement("span");chev.className="col-chev";chev.textContent="▾";h.appendChild(chev);
 var ht=document.createElement("span");ht.className="col-hint";h.appendChild(ht);
 var sum=document.createElement("div");sum.className="col-sum";sum.id="sum_"+key;h.parentNode.insertBefore(sum,h.nextSibling);
 var wrap=document.createElement("div");wrap.className="col-wrap";var inn=document.createElement("div");inn.className="col-in";
 inner.forEach(function(n){inn.appendChild(n);});wrap.appendChild(inn);sum.parentNode.insertBefore(wrap,sum.nextSibling);
 h.addEventListener("click",function(e){var t=e.target,tag=(t.tagName||"").toLowerCase();
  if(tag==="button"||tag==="select"||tag==="input"||tag==="option"||tag==="label"||t.closest("button,select,input,label"))return;
  COLST[key]=!COLST[key];colSave();colPaint();});colPaint();}
function colPaint(){["spec","strat"].forEach(function(k){var card=document.querySelector('.col-card[data-col="'+k+'"]');if(!card)return;
  card.classList.toggle("is-col",!!COLST[k]);var ht=card.querySelector(".col-hint");if(ht)ht.textContent=COLST[k]?"развернуть":"свернуть";});
 colSummary();var b=$("colAll");if(b)b.textContent=(COLST.spec&&COLST.strat)?"Развернуть всё":"Свернуть всё";}
function colToggleAll(){var both=COLST.spec&&COLST.strat;COLST.spec=!both;COLST.strat=!both;colSave();colPaint();}
function colOpen(key){if(COLST[key]){COLST[key]=false;colSave();colPaint();}}
function colSummary(){
 var s=SPECS[H.fam]||{},f=FAMS.find(function(x){return x.fam===H.fam;})||{name:H.fam},e1=$("sum_spec");
 if(e1){var ok=Number(s.tick)>0&&Number(s.tick_value)>0&&Number(s.margin)>0;
  e1.innerHTML=ok?('<span>'+f.name+'</span><span>шаг <b>'+num(s.tick)+'</b></span><span>стоимость шага <b>'+num(s.tick_value)+' ₽</b></span><span>ГО <b>'+rub(s.margin)+' ₽</b></span><span>контракт <b>'+(s.symbol||"—")+'</b></span>'):('<span>'+f.name+'</span><span style="color:#8a5a06">спецификация не заполнена</span>');}
 var e2=$("sum_strat");
 if(e2){var on=[];if(H.applied.t1)on.push("Тест1");if(H.applied.t2)on.push("Тест2");if(H.applied.surge)on.push("Перебой");
  var cap=Number($("mCap").value)||300000,rp=Number($("mRisk").value)||2;
  e2.innerHTML='<span>применено <b>'+((on.length)?on.join(" + "):"ничего")+'</b></span><span>капитал <b>'+rub(cap)+' ₽</b></span><span>риск <b>'+rp+'%</b></span><span>объём неправоты × <b>'+(Number($("t1Vol").value)||1.2)+'</b></span><span>тейки <b>'+(Number($("t1R1").value)||2)+'R / '+(Number($("t1R2").value)||4)+'R</b></span>';}}
function colInit(){
 var fam=$("famSel"),specCard=fam?fam.closest(".card"):null;
 if(specCard){var h=specCard.querySelector("h3"),inner=[],n=h?h.nextSibling:null;
  while(n){var nx=n.nextSibling;inner.push(n);n=nx;}colMake(specCard,"spec",inner);}
 var b1=$("btnT1"),stCard=b1?b1.closest(".card"):null;
 if(stCard){var inner2=[],g=stCard.querySelector(".grid");if(g)inner2.push(g);if(inner2.length)colMake(stCard,"strat",inner2);}
 var nav=document.querySelector("nav"),snd=$("snd");
 if(nav&&snd&&!$("colAll")){var b=document.createElement("button");b.id="colAll";b.onclick=colToggleAll;nav.insertBefore(b,snd);}
 ["mCap","mRisk","t1Vol","t1R1","t1R2"].forEach(function(id){var e2=$(id);if(e2)e2.addEventListener("input",colSummary);});
 colPaint();}
function reloadHist(){if(H.poll){clearInterval(H.poll);H.poll=null;}
 H.ready=false;H.trades=[];H.applied.t1=false;H.applied.t2=false;H.applied.surge=false;H.t2=null;H.tests=null;H.surge=null;H.sel=-1;
 clearResults("");$("hProg").style.width="0%";syncApplied();startHist(true);}
function csvExport(sfx){
 var list=(sfx==="L"?((L.strat&&L.strat.trades)||[]):H.trades);
 if(!list.length){toast("Нет сделок");return;}
 var head="n,direction,entry_time,entry,stop,t1,t2,exit_time,exit_price,steps,result_r,qty,pnl_rub,equity,note";
 var rows=list.map(function(t,i){return [i+1,t.direction,new Date(t.entry_time*1000).toISOString(),t.entry,t.stop,t.target1||"",t.target||"",new Date(t.exit_time*1000).toISOString(),t.exit_price,t.steps!=null?t.steps:"",t.result_r,t.qty,t.pnl_rub,t.equity,'"'+String(t.note||"").replace(/"/g,"'")+'"'].join(",");});
 var b=new Blob(["\ufeff"+head+"\n"+rows.join("\n")],{type:"text/csv;charset=utf-8"}),a=document.createElement("a");
 a.href=URL.createObjectURL(b);a.download="trades.csv";document.body.appendChild(a);a.click();document.body.removeChild(a);toast("CSV сохранён");}
function boot(){
 $("navChart").onclick=function(){switchTab("chart");};$("navHist").onclick=function(){switchTab("hist");};$("navJournal").onclick=function(){switchTab("journal");};
 $("snd").onclick=function(){sound=!sound;this.textContent=sound?"🔔 Звук вкл":"🔇 Звук выкл";if(sound)beep("ok");};
 $("fsLive").onclick=function(){toggleFs("panelLive");};$("fsHist").onclick=function(){toggleFs("panelHist");};
 $("btnT1").onclick=function(){if(H.applied.t1)removeT1();else applyT1();};
 $("btnT2").onclick=function(){if(H.applied.t2)removeT2();else applyT2();};
 $("btnSurge").onclick=function(){if(H.applied.surge)removeSurge();else applySurge();};
 $("resT1").onclick=function(){useSource("t1");};$("resT2").onclick=function(){useSource("t2");};
 $("famSel").onchange=function(){H.fam=this.value;H.ready=false;H.view=null;H.viewT=null;H.trades=[];
  H.applied.t1=false;H.applied.t2=false;H.applied.surge=false;H.t2=null;H.surge=null;H.sel=-1;
  clearResults("");syncApplied();renderSpecTbl();updateSpec();
  var f=FAMS.find(function(x){return x.fam===H.fam;})||{name:H.fam};
  $("hTitle").innerHTML=f.name+" · история 2026 <span class='tag' id='hRange'>—</span><span class='tag' id='hContracts'>—</span><span class='grow'></span><button class='ghost mini' id='hReload'>↻ Обновить</button>";
  $("hReload").onclick=reloadHist;setBox("hStatus","Загружаю "+f.name+"…");startHist(false);};
 ["pNarrow","pWide","pVmult","pSess","pPos","pOut","pSkip","pNvol","pMaxT","eFrac","eBuf","eEma","eBe","eWait","eT1"].forEach(function(id){$(id).onchange=function(){if(H.applied.t2)applyT2();if(H.applied.surge)applySurge();if(L.stratOn)applyChartStrategy(true);};});
 $("pMid").onchange=function(){if(H.applied.t2)applyT2();if(L.stratOn)applyChartStrategy(true);};
 $("pSurge").onchange=function(){if(H.applied.surge)applySurge();if(L.stratOn)applyChartStrategy(true);};
 ["mCap","mRisk","fDays","fHours","fStop","t1Vol","t1Out","t1Wait","t1Frac","t1Buf","t1R1","t1R2","t1Part","t1Life","t1End","t1Close"].forEach(function(id){$(id).onchange=function(){updateSpec();if(H.applied.t1)applyT1();if(H.applied.t2)applyT2();if(L.stratOn)applyChartStrategy(true);};});
 $("t1New").onchange=function(){if(H.applied.t1)applyT1();};
 $("honest").onchange=function(){if(H.applied.t1)applyT1();};
 $("adjRoll").onchange=function(){H.ready=false;H._reapply=true;H.view=null;H.viewT=null;setBox("hStatus","Пересобираю серию…");startHist(false);};
 $("inspPrev").onclick=function(){if(H.sel>0)selectTradeGen("hist",H.sel-1);};
 $("inspNext").onclick=function(){if(H.sel>=0&&H.sel<H.trades.length-1)selectTradeGen("hist",H.sel+1);};
 $("inspPrevL").onclick=function(){if(L.sel>0)selectTradeGen("live",L.sel-1);};
 $("inspNextL").onclick=function(){var n=tradesOf("live").length;if(L.sel>=0&&L.sel<n-1)selectTradeGen("live",L.sel+1);};
 $("hReload").onclick=reloadHist;
 $("csvBtn").onclick=function(){csvExport("");};$("csvBtnL").onclick=function(){csvExport("L");};
 $("tokCheckBtn").onclick=tokCheck;$("tokDiagBtn").onclick=tokDiag;$("tokSave").onclick=tokSave;
 $("dPause").onchange=function(){fetch("/api/delta/ctl",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({paused:this.checked})}).then(function(){toast("Обновлено");pollStatus();});};
 $("dFlush").onclick=function(){fetch("/api/delta/flush",{method:"POST"}).then(function(r){return r.json();}).then(function(j){toast("Записано: "+j.written);pollStatus();});};
 $("dExport").onclick=function(){window.location="/api/delta/export?symbol="+encodeURIComponent(L.sym)+"&tf="+L.tf;};
 $("jSearch").oninput=renderJournal;$("jFilter").onchange=renderJournal;
 $("jClear").onclick=function(){if(!confirm("Удалить все сделки?"))return;fetch("/api/trades/clear",{method:"POST"}).then(loadJournal);};
 fetch("/api/version").then(function(r){return r.json();}).then(function(v){T("boot","сервер "+v.version);}).catch(function(){T("boot","сервер недоступен");$("boot").classList.add("bad");});
 fetch("/api/meta").then(function(r){return r.json();}).then(function(m){
  SYMBOLS=m.symbols||["RIH7"];FAMS=m.families||[{fam:"RI",name:"RTS"}];
  if(m.tf_names)Object.keys(m.tf_names).forEach(function(k){TFN[k]=m.tf_names[k];});
  L.sym=SYMBOLS[0];
  var fs=$("famSel");fs.innerHTML="";FAMS.forEach(function(f){fs.appendChild(new Option(f.name,f.fam));});fs.value=H.fam;
  bindToolbar("live");bindToolbar("hist");loadDraw("live");loadDraw("hist");
  $("specSync").onclick=function(){syncSpecs(false);};$("specRaw").onclick=showRaw;
  loadSpecs().then(function(){syncSpecs(true);});
  clearResults("L");clearResults("");
  if(!plotlyOK()){var s=document.createElement("script");s.src="https://cdn.plot.ly/plotly-2.35.2.min.js";
   s.onload=function(){loadLive();};
   s.onerror=function(){var s2=document.createElement("script");s2.src="https://cdn.jsdelivr.net/npm/plotly.js-dist-min@2.35.2/plotly.min.js";s2.onload=function(){loadLive();};s2.onerror=function(){showErr("Plotly не загрузился");};document.head.appendChild(s2);};
   document.head.appendChild(s);}
  else loadLive();})
 .catch(function(){SYMBOLS=["RIH7"];L.sym="RIH7";FAMS=[{fam:"RI",name:"RTS"}];bindToolbar("live");bindToolbar("hist");if(plotlyOK())loadLive();});
 syncApplied();syncResBtns();colInit();tokCheck();setInterval(tokCheck,180000);
 pollStatus();setInterval(pollStatus,15000);}
if(document.readyState==="loading")document.addEventListener("DOMContentLoaded",boot);else boot();
</script></body></html>"""

@app.route("/")
def index(): return APP_HTML

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.getenv("PORT", 8080)), threaded=True)
