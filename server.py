#!/usr/bin/env python3
"""TradeDesk Pro v4.1 – Full NSE + BSE (.BO) Support, Manual Days, MACD/SuperTrend/BB Squeeze, Deep Fundamentals & 30 ETFs.
No installs needed (Python 3.8+). Run: python server.py -> open http://localhost:8765
"""
import json, os, time, math, csv, io, gzip, threading, http.client, urllib.request, urllib.parse, http.cookiejar
from concurrent.futures import ThreadPoolExecutor
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from datetime import datetime, timezone, timedelta

UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/124 Safari/537.36"}
HERE = os.path.dirname(os.path.abspath(__file__))
IST = timezone(timedelta(hours=5, minutes=30))
S = {"universe": [], "scan": {}, "progress": [0, 0], "updated": None, "scanning": False}
QC = {}; SKIP = {}; FC = {}
_tl = threading.local()

# BSE-only popular stocks (add more .BO tickers here anytime)
BSE_EXTRA = [
    ("NSE.BO", "National Stock Exchange of India Ltd (BSE: 544937)"),
]

# Top 30 Liquid NSE ETFs (Broad Market, Sectoral, Commodity, Global & Liquid)
NSE_ETFS = [
    ("NIFTYBEES", "Nippon India ETF Nifty 50 BeES"),
    ("BANKBEES", "Nippon India ETF Nifty Bank BeES"),
    ("JUNIORBEES", "Nippon India ETF Nifty Next 50 Junior BeES"),
    ("MID150BEES", "Nippon India ETF Nifty Midcap 150"),
    ("GOLDBEES", "Nippon India ETF Gold BeES"),
    ("SILVERBEES", "Nippon India Silver ETF"),
    ("ITBEES", "Nippon India ETF Nifty IT"),
    ("PHARMABEES", "Nippon India Nifty Pharma ETF"),
    ("PSUBNKBEES", "Nippon India ETF Nifty PSU Bank BeES"),
    ("AUTOBEES", "Nippon India Nifty Auto ETF"),
    ("CONSUMBEES", "Nippon India ETF Nifty India Consumption"),
    ("INFRABEES", "Nippon India ETF Nifty Infrastructure BeES"),
    ("CPSEETF", "CPSE ETF (Central PSU Basket)"),
    ("MON100", "Motilal Oswal Nasdaq 100 ETF"),
    ("MAFANG", "Mirae Asset NYSE FANG+ ETF"),
    ("TATAGOLD", "Tata Gold Exchange Traded Fund"),
    ("TATSILV", "Tata Silver Exchange Traded Fund"),
    ("GOLDIETF", "ICICI Prudential Gold ETF"),
    ("SILVERIETF", "ICICI Prudential Silver ETF"),
    ("HDFCGOLD", "HDFC Gold Exchange Traded Fund"),
    ("HDFCSILVER", "HDFC Silver ETF"),
    ("LIQUIDBEES", "Nippon India ETF Liquid BeES"),
    ("LIQUIDCASE", "Zerodha Nifty 1D Rate Liquid ETF"),
    ("SENSEXBEES", "Nippon India ETF BSE Sensex"),
    ("LOWVOLIETF", "ICICI Prudential Nifty 100 Low Vol 30 ETF"),
    ("ALPHA", "Kotak Nifty Alpha 50 ETF"),
    ("MIDCAPETF", "Mirae Asset Nifty Midcap 150 ETF"),
    ("HNGSNGBEES", "Nippon India ETF Hang Seng BeES"),
    ("NV20BEES", "Nippon India ETF Nifty 50 Value 20"),
    ("DIVOPPBEES", "Nippon India ETF Dividend Opportunities 50"),
]
ETF_SET = {x[0] for x in NSE_ETFS}
BSE_SET = {x[0] for x in BSE_EXTRA}

def yget(path):
    for n in range(4):
        try:
            c = getattr(_tl, "c", None) or http.client.HTTPSConnection("query1.finance.yahoo.com", timeout=12)
            _tl.c = c
            c.request("GET", path, headers={**UA, "Accept-Encoding": "gzip"})
            r = c.getresponse(); b = r.read()
            if r.status == 404: raise KeyError(path)
            if r.status == 429: time.sleep(2.0 * (n + 1)); continue
            if r.status != 200: raise ValueError(r.status)
            return gzip.decompress(b) if r.getheader("Content-Encoding") == "gzip" else b
        except KeyError: raise
        except Exception:
            _tl.c = None
            if n == 3: raise
            time.sleep(0.5 * (n + 1))
    raise ValueError("rate limited")

def save_cache():
    try:
        json.dump(S["scan"], open(os.path.join(HERE, "scan.json"), "w"))
        json.dump(SKIP, open(os.path.join(HERE, "skip.json"), "w"))
        json.dump(FC, open(os.path.join(HERE, "fund_cache.json"), "w"))
    except Exception: pass

def load_cache():
    try:
        p = os.path.join(HERE, "scan.json")
        if os.path.exists(p):
            S["scan"] = json.load(open(p))
            S["scan_ts"] = os.path.getmtime(p)
            S["updated"] = datetime.fromtimestamp(S["scan_ts"], IST).strftime("%d %b %H:%M IST") + " (cached)"
            if S["scan"] and not any("st_dir" in a and "macd_sig" in a for a in list(S["scan"].values())[:20]):
                S["scan"] = {}; S["scan_ts"] = 0
        sp = os.path.join(HERE, "skip.json")
        if os.path.exists(sp): SKIP.update(json.load(open(sp)))
        fp = os.path.join(HERE, "fund_cache.json")
        if os.path.exists(fp): FC.update(json.load(open(fp)))
    except Exception: pass

def get(url, headers=None, timeout=12):
    req = urllib.request.Request(url, headers={**UA, **(headers or {})})
    return urllib.request.urlopen(req, timeout=timeout).read()

def market_state():
    n = datetime.now(IST); m = n.hour * 60 + n.minute
    if n.weekday() >= 5: return "CLOSED (weekend)"
    if 555 <= m < 560: return "PRE-OPEN"
    return "OPEN" if 555 <= m <= 930 else "CLOSED"

def load_universe():
    u = []
    try:
        raw = get("https://nsearchives.nseindia.com/content/equities/EQUITY_L.csv", {"Referer": "https://www.nseindia.com/"}).decode()
        rows = csv.DictReader(io.StringIO(raw))
        u = [(r["SYMBOL"].strip(), r["NAME OF COMPANY"].strip()) for r in rows if r.get(" SERIES", r.get("SERIES", "")).strip() in ("EQ", "BE")]
    except Exception as e:
        print("NSE CSV fallback to local universe.json:", e)
        p = os.path.join(HERE, "universe.json")
        if os.path.exists(p): u = [tuple(x) for x in json.load(open(p))]
    seen = set(); merged = []
    for sym, nm in BSE_EXTRA + NSE_ETFS + u:
        if sym not in seen:
            seen.add(sym); merged.append((sym, nm))
    if len(merged) > 500:
        try: json.dump(merged, open(os.path.join(HERE, "universe.json"), "w"))
        except Exception: pass
    return merged

def chart(sym, rng="1y", itv="1d", idx=False):
    if idx or sym.endswith(".NS") or sym.endswith(".BO"):
        candidates = [sym]
    else:
        candidates = [sym + ".NS", sym + ".BO"]
    last_err = None
    for t in candidates:
        try:
            d = json.loads(yget(f"/v8/finance/chart/{urllib.parse.quote(t)}?range={rng}&interval={itv}"))
            r = d["chart"]["result"][0]; q = r["indicators"]["quote"][0]; ts = r["timestamp"]
            c = [(ts[i], q["open"][i], q["high"][i], q["low"][i], q["close"][i], q["volume"][i] or 0)
                 for i in range(len(ts)) if q["close"][i] is not None and q["high"][i] is not None and q["open"][i] is not None]
            return r["meta"], c
        except Exception as e:
            last_err = e
    raise last_err

def ema(v, n):
    k = 2 / (n + 1); e = v[0]; out = []
    for x in v: e = x * k + e * (1 - k); out.append(e)
    return out

def rsi(c, n=14):
    g = l = 0
    for i in range(1, n + 1):
        d = c[i] - c[i - 1]; g += max(d, 0); l += max(-d, 0)
    g /= n; l /= n
    for i in range(n + 1, len(c)):
        d = c[i] - c[i - 1]; g = (g * (n - 1) + max(d, 0)) / n; l = (l * (n - 1) + max(-d, 0)) / n
    return 100 if l == 0 else 100 - 100 / (1 + g / l)

def adx(hi, lo, cl, n=14):
    if len(cl) < n + 2: return 0.0
    tr = [0.0]; pdm = [0.0]; mdm = [0.0]
    for i in range(1, len(cl)):
        up = hi[i] - hi[i-1]; dn = lo[i-1] - lo[i]
        tr.append(max(hi[i]-lo[i], abs(hi[i]-cl[i-1]), abs(lo[i]-cl[i-1])))
        pdm.append(up if up > dn and up > 0 else 0.0)
        mdm.append(dn if dn > up and dn > 0 else 0.0)
    def rma(v, n):
        a = sum(v[1:n+1]) / n; out = [0.0]*n + [a]
        for i in range(n+1, len(v)): a = (a*(n-1) + v[i]) / n; out.append(a)
        return out
    str_ = rma(tr, n); sp = rma(pdm, n); sm = rma(mdm, n)
    dx = []
    for i in range(n, len(cl)):
        if str_[i] == 0: dx.append(0.0); continue
        pdi = 100 * sp[i] / str_[i]; mdi = 100 * sm[i] / str_[i]
        dx.append(100 * abs(pdi - mdi) / (pdi + mdi) if (pdi + mdi) else 0.0)
    return sum(dx[-n:]) / n if len(dx) >= n else 0.0

def macd_calc(cl):
    e12 = ema(cl, 12); e26 = ema(cl, 26)
    line = [e12[i] - e26[i] for i in range(len(cl))]
    sig = ema(line, 9)
    hist = line[-1] - sig[-1]
    prev_hist = line[-2] - sig[-2] if len(line) > 1 else hist
    if line[-1] > sig[-1] and prev_hist <= 0: state = "Bullish Crossover"
    elif line[-1] > sig[-1] and hist > prev_hist: state = "Bullish Expanding"
    elif line[-1] > sig[-1]: state = "Bullish"
    elif line[-1] < sig[-1] and prev_hist >= 0: state = "Bearish Crossover"
    else: state = "Bearish"
    return round(line[-1], 2), round(sig[-1], 2), state

def supertrend_calc(hi, lo, cl, period=10, mult=3.0):
    n = len(cl)
    if n < period + 2: return "UP", cl[-1] * 0.95
    tr = [hi[0] - lo[0]] + [max(hi[i]-lo[i], abs(hi[i]-cl[i-1]), abs(lo[i]-cl[i-1])) for i in range(1, n)]
    atr = [sum(tr[:period])/period] * period
    for i in range(period, n): atr.append((atr[-1]*(period-1) + tr[i]) / period)
    hl2 = [(hi[i]+lo[i])/2 for i in range(n)]
    ub = [hl2[i] + mult*atr[i] for i in range(n)]
    lb = [hl2[i] - mult*atr[i] for i in range(n)]
    st = [0.0]*n; d = 1
    for i in range(1, n):
        if ub[i] < ub[i-1] or cl[i-1] > ub[i-1]: ub[i] = ub[i]
        else: ub[i] = ub[i-1]
        if lb[i] > lb[i-1] or cl[i-1] < lb[i-1]: lb[i] = lb[i]
        else: lb[i] = lb[i-1]
        if d == 1 and cl[i] < lb[i]: d = -1
        elif d == -1 and cl[i] > ub[i]: d = 1
        st[i] = lb[i] if d == 1 else ub[i]
    return ("UP" if d == 1 else "DOWN"), round(st[-1], 2)

def bb_squeeze_calc(cl, n=20):
    if len(cl) < n + 10: return False, 0.0
    def bw(sl):
        m = sum(sl)/len(sl); sd = math.sqrt(sum((x-m)**2 for x in sl)/len(sl))
        return (4*sd)/m*100 if m else 0
    cur = bw(cl[-n:])
    past = [bw(cl[i-n:i]) for i in range(len(cl)-10, len(cl))]
    avg_bw = sum(past)/len(past) if past else cur
    return (cur < avg_bw * 0.82 or cur < 6.0), round(cur, 1)

def detect_candles(op, hi, lo, cl):
    if len(cl) < 4: return "None", 0
    o1, h1, l1, c1 = op[-1], hi[-1], lo[-1], cl[-1]
    o2, h2, l2, c2 = op[-2], hi[-2], lo[-2], cl[-2]
    o3, h3, l3, c3 = op[-3], hi[-3], lo[-3], cl[-3]
    rng1 = max(h1 - l1, 1e-6); body1 = abs(c1 - o1)
    rng2 = max(h2 - l2, 1e-6); body2 = abs(c2 - o2)
    up_wick = h1 - max(o1, c1); dn_wick = min(o1, c1) - l1
    if c1 > o1 and body1 / rng1 >= 0.78 and up_wick / rng1 <= 0.12: return "Bullish Marubozu", 10
    if c2 < o2 and c1 > o1 and c1 >= o2 and o1 <= c2 and body1 > body2 * 1.05: return "Bullish Engulfing", 10
    if c3 < o3 and abs(c2 - o2) < rng2 * 0.35 and c1 > o1 and c1 > (o3 + c3) / 2: return "Morning Star", 9
    if dn_wick >= body1 * 2.0 and up_wick <= body1 * 0.6 and (c1 - l1) / rng1 >= 0.65: return "Hammer (Bullish)", 8
    if h1 <= h2 and l1 >= l2 and rng1 < rng2 * 0.75: return "Inside Bar Coil", 7
    if c2 > o2 and c1 < o1 and c1 <= o2 and o1 >= c2 and body1 > body2 * 1.05: return "Bearish Engulfing", -8
    if up_wick >= body1 * 2.0 and dn_wick <= body1 * 0.6 and (h1 - c1) / rng1 >= 0.65: return "Shooting Star", -7
    if c1 > o1 and body1 / rng1 >= 0.55: return "Strong Green", 4
    return "Neutral", 0

def sl_mult_for_days(N):
    return round(min(3.8, 0.65 + 0.45 * math.sqrt(max(1, N))), 2)

def next_bday(d):
    d += timedelta(days=1)
    while d.weekday() >= 5: d += timedelta(days=1)
    return d

def deadline(N):
    n = datetime.now(IST); d = n.date()
    if n.weekday() >= 5 or n.hour * 60 + n.minute >= 915: d = next_bday(d)
    for _ in range(max(0, N - 1)): d = next_bday(d)
    return datetime(d.year, d.month, d.day, 15, 15, tzinfo=IST)

def analyze(sym, meta, cd):
    if len(cd) < 40: return None
    cl = [x[4] for x in cd]; op = [x[1] for x in cd]; hi = [x[2] for x in cd]; lo = [x[3] for x in cd]; vo = [x[5] for x in cd]
    px = meta.get("regularMarketPrice") or cl[-1]
    if px is None or px < 1.0: return None
    atr = sum(max(hi[i]-lo[i], abs(hi[i]-cl[i-1]), abs(lo[i]-cl[i-1])) for i in range(max(1,len(cl)-14), len(cl))) / min(14, len(cl)-1)
    if atr <= 0: atr = px * 0.02
    e9 = ema(cl, 9)[-1]; e20 = ema(cl, 20)[-1]
    e50s = ema(cl, 50); e50 = e50s[-1]; e50p = e50s[-11] if len(e50s) > 11 else e50
    r = rsi(cl)
    try: adx_v = adx(hi, lo, cl)
    except Exception: adx_v = 0.0
    macd_l, macd_s, macd_state = macd_calc(cl)
    st_dir, st_val = supertrend_calc(hi, lo, cl)
    bb_sq, bb_bw = bb_squeeze_calc(cl)
    candle_name, candle_pts = detect_candles(op, hi, lo, cl)

    h20 = max(hi[-21:-1]) if len(hi) > 21 else max(hi)
    h20_prev3 = max(hi[-24:-4]) if len(hi) > 24 else h20
    l20 = min(lo[-20:]) if len(lo) >= 20 else min(lo)
    l5 = min(lo[-6:-1]) if len(lo) > 6 else min(lo)
    h5 = max(hi[-6:-1]) if len(hi) > 6 else max(hi)
    avgv = sum(vo[-21:-1])/20 if len(vo) > 21 else (sum(vo)/len(vo) if vo else 1)
    cur_vol = int(vo[-1]) if vo else 0
    vr = (cur_vol / avgv) if avgv else 1.0
    turnover = avgv * px
    prev = cl[-2] if len(cl) > 1 else px
    chg = (px - prev)/prev*100 if prev else 0
    h52 = meta.get("fiftyTwoWeekHigh") or max(hi)
    l52 = meta.get("fiftyTwoWeekLow") or min(lo)
    dist = (h20 - px)/px*100 if px else 0
    is_etf = sym in ETF_SET

    up = px > e50 and e20 >= e50*0.99
    strong_up = up and e50 >= e50p*0.997 and (e9 > e20 or px > e9)
    down = px < e50 and e20 <= e50*1.005

    setup = "None"; signal = "WAIT"; stage = "NONE"
    if up and (px > h20 or (max(cl[-3:]) > h20_prev3 and px >= h20_prev3 * 0.99)):
        setup, signal, stage = "Recent Breakout", "BUY", "RECENT_BREAKOUT"
    elif up and 0 <= dist <= 3.5 and (vr >= 1.0 or bb_sq or r >= 50):
        setup, signal, stage = "Going to Breakout", "BUY", "ABOUT_TO_BREAKOUT"
    elif up and px <= e20*1.03 and r < 62:
        setup, signal, stage = "Pullback", "BUY", "PULLBACK"
    elif up and st_dir == "UP" and "Bullish" in macd_state and 48 <= r <= 72:
        setup, signal, stage = "Momentum", "BUY", "MOMENTUM"
    elif down and px < l20:
        setup, signal, stage = "Breakdown", "SELL", "BREAKDOWN"
    elif down and st_dir == "DOWN" and "Bearish" in macd_state:
        setup, signal, stage = "Downtrend", "SELL", "BREAKDOWN"

    sc, why = 0, []
    if signal == "BUY":
        if strong_up: sc += 16; why.append(f"Strong Uptrend (EMA9>20>50, ADX {adx_v:.0f})")
        elif up: sc += 10; why.append("Price above 50-EMA")
        if stage == "RECENT_BREAKOUT": sc += 18; why.append("Fresh breakout above 20-day high")
        elif stage == "ABOUT_TO_BREAKOUT": sc += 15; why.append(f"Coiling {dist:.1f}% below 20-day high")
        elif stage == "PULLBACK": sc += 14; why.append("Pullback to 20-EMA support")
        elif stage == "MOMENTUM": sc += 12; why.append("Trend + Momentum aligned")
        if st_dir == "UP": sc += 10; why.append(f"SuperTrend BULLISH (support ₹{st_val})")
        if "Bullish" in macd_state: sc += 10; why.append(f"MACD: {macd_state}")
        if bb_sq: sc += 8; why.append(f"Bollinger Squeeze active (BW {bb_bw}%) – big move loading")
        if vr >= 1.5: sc += 12; why.append(f"Massive volume surge {vr:.1f}x ({cur_vol/1e5:.1f}L shares)")
        elif vr >= 1.15: sc += 6; why.append(f"Volume {vr:.1f}x normal")
        if 48 <= r <= 72: sc += 6; why.append(f"Healthy RSI ({r:.0f})")
        if candle_pts > 0: sc += candle_pts; why.append(f"Candlestick: {candle_name}")
        if r > 77: sc -= 12; why.append(f"RSI {r:.0f} overheated")
    elif signal == "SELL":
        if st_dir == "DOWN": sc += 15; why.append(f"SuperTrend BEARISH (resistance ₹{st_val})")
        if "Bearish" in macd_state: sc += 12; why.append(f"MACD: {macd_state}")
        if stage == "BREAKDOWN": sc += 18; why.append("Broke below 20-day support")
        if vr >= 1.3: sc += 8
    else:
        sc = 22
    sc = max(0, min(100, sc))

    risk = min(max(px - (l5 - 0.2*atr), 0.8*atr), 2.4*atr) if signal != "SELL" else min(max((h5 + 0.2*atr) - px, 0.8*atr), 2.4*atr)
    entry = px if stage != "ABOUT_TO_BREAKOUT" else h20*1.002
    sl = max(0.05, entry - risk) if signal != "SELL" else entry + risk
    t1 = entry + 1.8*risk if signal != "SELL" else max(0.05, entry - 1.8*risk)
    t2 = entry + 3.0*risk if signal != "SELL" else max(0.05, entry - 3.0*risk)
    act = ("BUY NOW" if sc >= 55 and stage != "ABOUT_TO_BREAKOUT" else f"BUY ABOVE {entry:.2f}" if sc >= 52 else "WATCH") if signal == "BUY" else ("SELL NOW" if signal == "SELL" and sc >= 55 else "NO TRADE")
    status = f"{setup} · SuperTrend {st_dir} · MACD {macd_state}"

    return dict(
        sym=sym, px=round(px,2), chg=round(chg,2), score=round(sc), rsi=round(r), adx=round(adx_v,1),
        vol=cur_vol, avgv=int(avgv), vr=round(vr,1), atr=round(atr,2),
        macd_l=macd_l, macd_s=macd_s, macd_sig=macd_state, st_dir=st_dir, st_val=st_val, bb_sq=bb_sq, bb_bw=bb_bw,
        setup=setup, stage=stage, candle=candle_name, penny=(px <= 50 and not is_etf), etf=is_etf,
        signal=signal, act=act, status=status,
        entry=round(entry,2), sl=round(sl,2), t1=round(t1,2), t2=round(t2,2),
        e9=round(e9,2), e20=round(e20,2), e50=round(e50,2), h20=round(h20,2), sup=round(l20,2),
        h52=round(h52,2), l52=round(l52,2), turn=round(turnover/1e7,3),
        why=why, spark=[round(x,2) for x in cl[-40:]]
    )

def scan_one(item):
    sym = item[0]
    try:
        m, cd = chart(sym, "1y"); a = analyze(sym, m, cd)
        if a and a["px"] >= 1.0:
            a["name"] = item[1]; S["scan"][sym] = a; SKIP.pop(sym, None)
    except KeyError:
        SKIP[sym] = time.time()
    except Exception:
        pass
    S["progress"][0] += 1

def scan_all(subset=None, force_full=False):
    if S["scanning"]: return
    S["scanning"] = True
    try:
        if force_full: SKIP.clear()
        if not S["universe"]: S["universe"] = load_universe()
        now = time.time()
        todo = subset or [u for u in S["universe"] if now - SKIP.get(u[0], 0) > 7 * 86400]
        todo.sort(key=lambda u: (u[0] not in BSE_SET, u[0] not in ETF_SET, u[0] not in S["scan"]))
        S["progress"] = [0, len(todo)]
        with ThreadPoolExecutor(12) as ex: list(ex.map(scan_one, todo))
        S["updated"] = datetime.now(IST).strftime("%d %b %H:%M IST"); S["scan_ts"] = time.time(); save_cache()
    finally: S["scanning"] = False

def need_scan():
    ts = S.get("scan_ts")
    if not S["scan"] or not ts or time.time() - ts > 20 * 3600: return True
    n = datetime.now(IST); t = datetime.fromtimestamp(ts, IST)
    return n.weekday() < 5 and n.hour >= 16 and (t.date() < n.date() or t.hour < 16)

def scanner_loop():
    load_cache()
    while True:
        if need_scan(): scan_all()
        time.sleep(300)

S["live"] = {}; S["watch"] = {}
_cj = http.cookiejar.CookieJar(); _op = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(_cj)); _crumb = [None]
def _crumb_get():
    if not _crumb[0]:
        try: _op.open(urllib.request.Request("https://fc.yahoo.com", headers=UA), timeout=8)
        except Exception: pass
        _crumb[0] = _op.open(urllib.request.Request("https://query1.finance.yahoo.com/v1/test/getcrumb", headers=UA), timeout=8).read().decode()
    return _crumb[0]

def bquote(syms):
    formatted = [x if (x.endswith(".NS") or x.endswith(".BO")) else x + ".NS" for x in syms]
    u = "https://query1.finance.yahoo.com/v7/finance/quote?symbols=" + urllib.parse.quote(",".join(formatted)) + "&crumb=" + urllib.parse.quote(_crumb_get())
    for r in json.loads(_op.open(urllib.request.Request(u, headers=UA), timeout=8).read())["quoteResponse"]["result"]:
        if r.get("regularMarketPrice"):
            raw_sym = r["symbol"]
            key = raw_sym if raw_sym.endswith(".BO") else raw_sym[:-3]
            S["live"][key] = {"sym": key, "px": r["regularMarketPrice"], "chg": round(r.get("regularMarketChangePercent") or 0, 2), "t": time.time()}

def live_update(syms):
    syms = list(dict.fromkeys(syms)); ch = [syms[i:i + 40] for i in range(0, len(syms), 40)]
    def one(c):
        try: bquote(c)
        except Exception: _crumb[0] = None
    with ThreadPoolExecutor(6) as ex: list(ex.map(one, ch))

def price_loop():
    while True:
        try:
            now = time.time()
            hl = sorted([a for a in S["scan"].values() if a.get("score", 0) >= 50], key=lambda a: -a.get("vol", 0))[:100]
            syms = [a["sym"] for a in hl] + [x for x, t in S["watch"].items() if now - t < 180]
            if syms: live_update(syms)
        except Exception: pass
        time.sleep(10 if market_state() == "OPEN" else 60)

def quote(sym, idx=False):
    k = (sym, idx)
    if k in QC and time.time() - QC[k][0] < 8: return QC[k][1]
    m, cd = chart(sym, "5d", "1d", idx)
    px = m.get("regularMarketPrice"); pc = m.get("chartPreviousClose") or cd[-2][4]
    q = {"sym": sym, "px": px, "chg": round((px - pc) / pc * 100, 2), "ts": m.get("regularMarketTime")}
    QC[k] = (time.time(), q); return q

def grade_fundamentals(f, px):
    if not f: return "N/A", 50, [], []
    pts = 50; pros = []; cons = []
    roe = f.get("roe"); rev = f.get("rev_growth"); eg = f.get("earn_growth"); mgn = f.get("margin")
    opm = f.get("op_margin"); de = f.get("debt_eq"); cr = f.get("curr_ratio"); fcf = f.get("fcf")
    pe = f.get("pe"); tgt = f.get("target_px"); div = f.get("div")
    if roe is not None:
        if roe >= 0.15: pts += 16; pros.append(f"Strong Return on Equity (ROE {roe*100:.1f}%) – efficient capital use")
        elif roe >= 0.10: pts += 8; pros.append(f"Healthy ROE ({roe*100:.1f}%)")
        elif roe < 0: pts -= 15; cons.append(f"Negative ROE ({roe*100:.1f}%) – loss-making business")
    if rev is not None:
        if rev >= 0.12: pts += 14; pros.append(f"Strong Revenue Growth (+{rev*100:.1f}% YoY)")
        elif rev > 0: pts += 5
        else: pts -= 10; cons.append(f"Shrinking Revenue ({rev*100:.1f}% YoY)")
    if eg is not None:
        if eg >= 0.15: pts += 10; pros.append(f"Accelerating Earnings Growth (+{eg*100:.1f}% YoY)")
        elif eg < -0.10: pts -= 8; cons.append(f"Declining Earnings ({eg*100:.1f}% YoY)")
    if mgn is not None:
        if mgn >= 0.12: pts += 8; pros.append(f"High Net Profit Margin ({mgn*100:.1f}%)")
        elif mgn < 0: pts -= 10; cons.append(f"Negative Profit Margin ({mgn*100:.1f}%)")
    if opm is not None and opm >= 0.15:
        pts += 5; pros.append(f"Strong Operating Margin ({opm*100:.1f}%)")
    if de is not None:
        if de < 50: pts += 8; pros.append(f"Low Debt-to-Equity ({de:.0f}%) – safe balance sheet")
        elif de > 150: pts -= 10; cons.append(f"High Debt load (Debt/Eq {de:.0f}%)")
    if cr is not None and cr >= 1.5:
        pts += 4; pros.append(f"Strong short-term liquidity (Current Ratio {cr:.2f}x)")
    if fcf is not None:
        if fcf > 0: pts += 6; pros.append(f"Positive Free Cash Flow (₹{fcf/1e7:,.0f} Cr)")
        else: cons.append("Negative Free Cash Flow")
    if pe is not None:
        if 5 <= pe <= 30: pts += 6; pros.append(f"Reasonable Valuation (P/E {pe:.1f}x)")
        elif pe > 65: cons.append(f"Expensive Valuation (P/E {pe:.1f}x)")
    if tgt and px and tgt > px * 1.08:
        pros.append(f"Analyst Consensus Target ₹{tgt:.0f} (+{(tgt/px-1)*100:.1f}% upside)")
    if div and div >= 0.015:
        pros.append(f"Dividend Yield {div*100:.2f}%")
    pts = max(0, min(100, pts))
    grade = "A (Strong)" if pts >= 75 else "B (Good)" if pts >= 58 else "C (Average)" if pts >= 42 else "Weak"
    return grade, pts, pros, cons

def fundamentals(sym, px=None):
    c = FC.get(sym)
    if c and time.time() - c.get("_t", 0) < 7 * 86400 and "pros" in c: return c
    candidates = [sym] if (sym.endswith(".NS") or sym.endswith(".BO")) else [sym + ".NS", sym + ".BO"]
    for t in candidates:
        try:
            u = f"https://query1.finance.yahoo.com/v10/finance/quoteSummary/{urllib.parse.quote(t)}?modules=financialData,defaultKeyStatistics,summaryDetail,assetProfile&crumb={urllib.parse.quote(_crumb_get())}"
            r = json.loads(_op.open(urllib.request.Request(u, headers=UA), timeout=10).read())["quoteSummary"]["result"][0]
            g = lambda mod, k: (r.get(mod, {}).get(k) or {}).get("raw")
            f = {
                "pe": g("summaryDetail", "trailingPE"), "fpe": g("summaryDetail", "forwardPE"),
                "pb": g("defaultKeyStatistics", "priceToBook"), "roe": g("financialData", "returnOnEquity"),
                "debt_eq": g("financialData", "debtToEquity"), "curr_ratio": g("financialData", "currentRatio"),
                "rev_growth": g("financialData", "revenueGrowth"), "earn_growth": g("financialData", "earningsGrowth"),
                "margin": g("financialData", "profitMargins"), "op_margin": g("financialData", "operatingMargins"),
                "fcf": g("financialData", "freeCashflow"), "target_px": g("financialData", "targetMeanPrice"),
                "div": g("summaryDetail", "dividendYield"), "mcap": g("summaryDetail", "marketCap"),
                "sector": r.get("assetProfile", {}).get("sector"), "industry": r.get("assetProfile", {}).get("industry"),
                "_t": time.time()
            }
            f["grade"], f["fscore"], f["pros"], f["cons"] = grade_fundamentals(f, px)
            FC[sym] = f; return f
        except Exception:
            _crumb[0] = None
    return None

def verdict(a, f):
    s = a.get("score", 0); sig = a.get("signal", "WAIT")
    fund_bad = f and not a.get("etf") and ((f.get("roe") or 0) < 0 or (f.get("rev_growth") or 0) < -0.1)
    if sig == "SELL" and s >= 55: return "SELL"
    if sig == "BUY" and s >= 65 and not fund_bad: return "STRONG BUY"
    if sig == "BUY" and s >= 50: return "BUY (watch entry)"
    if s >= 38: return "HOLD / WATCH"
    return "AVOID"

def holding_advice(a, avg, qty):
    px = a["px"]; pl = (px - avg) / avg * 100; up = px > a["e50"]
    if px < a["sl"] and px < a["e50"] and pl < 0:
        act = "SELL / EXIT"; msg = ["Below 50-EMA & support: trend is bearish.", f"Exit near ₹{px} or on bounce to ₹{a['e20']}."]
    elif pl < -5 and up and a["rsi"] < 48:
        act = "AVERAGE (small)"; msg = [f"Down {abs(pl):.1f}% but long trend is UP.", f"Add max 50% qty with hard SL below ₹{a['sup']}."]
    elif pl < 0 and not up:
        act = "HOLD with strict SL"; msg = [f"Below 50-EMA. Do not average. Hard SL at ₹{a['sup']}."]
    elif pl >= 0 and a["rsi"] > 75:
        act = "BOOK PARTIAL PROFIT"; msg = ["RSI stretched; book 50% and trail SL on rest."]
    else:
        act = "HOLD"; msg = [f"Trend intact (SuperTrend {a.get('st_dir')}). Trail SL at ₹{max(a['e20'], a['sl']):.2f}."]
    return {"action": act, "pl_pct": round(pl, 2), "pl_amt": round((px - avg) * qty, 2), "notes": msg}

def quick_list(goal, cap, N, rk, cat="all", minv=100000, n=50):
    N = max(1, min(180, int(N)))
    dl = deadline(N); mk = market_state(); res = []
    cands = sorted(S["scan"].values(), key=lambda a: (-(a.get("stage") in ("RECENT_BREAKOUT", "ABOUT_TO_BREAKOUT")), -(a.get("signal") == "BUY"), -a.get("score", 0), -a.get("vol", 0)))
    sl_mult = sl_mult_for_days(N)
    for a in cands:
        px_base = a.get("px", 0); cur_vol = a.get("vol", 0)
        if cat == "etf" and not a.get("etf"): continue
        if cat == "penny" and not a.get("penny"): continue
        if cat == "small" and px_base > 200: continue
        if cat == "breakout" and a.get("stage") != "RECENT_BREAKOUT": continue
        if cat == "near" and a.get("stage") != "ABOUT_TO_BREAKOUT": continue
        if cat != "etf" and minv > 0 and cur_vol < minv: continue
        if cat == "etf" and minv > 0 and cur_vol < min(minv, 50000): continue
        if a.get("rsi", 50) > 82: continue
        lv = S["live"].get(a["sym"]); px = lv["px"] if lv else px_base; chg = lv["chg"] if lv else a.get("chg", 0)
        if px is None or px < 1.0: continue
        if cat != "etf" and a.get("signal") != "SELL" and px < a.get("e50", px) * 0.96: continue
        atr = a.get("atr") or px * 0.02
        sd = sl_mult * atr
        qty = max(1, int(min(cap // px, cap * rk / 100 // max(sd, 0.01)))) if cap >= px else 0
        if qty < 1: continue
        need = goal / qty
        sig = a.get("signal", "WAIT")
        if sig == "WAIT" and a.get("score", 0) < 40 and cat != "etf": continue
        expected_range = atr * math.sqrt(N) * 1.1
        ratio = need / max(expected_range, 0.01)
        p_est = max(25, min(85, round(78 - 22 * max(0, ratio - 0.5))))
        if mk != "OPEN": act, c, note = "PLAN FOR NEXT SESSION", "hold", a.get("status")
        elif sig == "BUY": act, c, note = a.get("act", "BUY NOW"), "buy", a.get("status")
        elif sig == "SELL": act, c, note = "SELL / SHORT", "sell", a.get("status")
        else: act, c, note = "WATCH", "hold", a.get("status")
        t1 = px + need if sig != "SELL" else max(0.05, px - need)
        sl = max(0.05, px - sd) if sig != "SELL" else px + sd
        why = [f"Needs +{need/px*100:.2f}% in {N}d (expected {N}d range ~±{expected_range/px*100:.1f}%)"] + (a.get("why") or [])[:4]
        res.append(dict(
            sym=a["sym"], name=a.get("name",""), px=round(px,2), chg=chg,
            vol=cur_vol, avgv=a.get("avgv", 0), vr=a.get("vr", 1.0),
            macd_sig=a.get("macd_sig",""), st_dir=a.get("st_dir",""), bb_sq=a.get("bb_sq", False),
            entry=round(px,2), sl=round(sl,2), t1=round(t1,2),
            qty=qty, cost=round(qty*px), gain=round(qty*need), loss=round(qty*sd),
            p=p_est, score=a.get("score",0), act=act, c=c, note=note, why=why, spark=a.get("spark"),
            candle=a.get("candle","Neutral"), stage=a.get("stage","NONE"), setup=a.get("setup",""),
            penny=a.get("penny", False), etf=a.get("etf", False),
            days=N, dl=int(dl.timestamp()*1000), dl_txt=dl.strftime("%a %d %b, 3:15 PM"), signal=sig
        ))
        if len(res) >= n: break
    return {"market": mk, "items": res, "scanned": len(S["scan"]), "universe": len(S["universe"])}

def vwap_of(day):
    v = sum(x[5] for x in day)
    return sum(((x[2] + x[3] + x[4]) / 3) * x[5] for x in day) / v if v else (day[-1][4] if day else None)

def sessions(cd):
    o = {}
    for x in cd: o.setdefault(datetime.fromtimestamp(x[0], IST).date(), []).append(x)
    return [o[k] for k in sorted(o)]

IDX = {"NIFTY": ("^NSEI", 50, 4), "BANKNIFTY": ("^NSEBANK", 100, 3), "FINNIFTY": ("^CNXFIN", 50, 3), "MIDCPNIFTY": ("^NSEMDCP50", 75, 3)}
LOTS = {"NIFTY": 65, "BANKNIFTY": 30, "FINNIFTY": 60, "MIDCPNIFTY": 120}
def ncdf(x): return 0.5 * (1 + math.erf(x / math.sqrt(2)))
def bs(S_, K, T, sg, ce, r=0.065):
    if T <= 0 or sg <= 0: return max(S_ - K, 0) if ce else max(K - S_, 0)
    v = sg * math.sqrt(T); d1 = (math.log(S_ / K) + (r + 0.5 * sg * sg) * T) / v; d2 = d1 - v
    return S_ * ncdf(d1) - K * math.exp(-r * T) * ncdf(d2) if ce else K * math.exp(-r * T) * ncdf(-d2) - S_ * ncdf(-d1)

def calendar(sym):
    now = datetime.now(IST); d = now.date()
    def last_tue(y, m):
        x = datetime(y + (m == 12), m % 12 + 1, 1).date() - timedelta(days=1)
        while x.weekday() != 1: x -= timedelta(days=1)
        return x
    mo = []; y, m = d.year, d.month
    for _ in range(4):
        t = last_tue(y, m)
        if t >= d: mo.append(t)
        m += 1
        if m == 13: m, y = 1, y + 1
    if sym != "NIFTY": return mo[:3]
    x = d
    while x.weekday() != 1: x += timedelta(days=1)
    return sorted(set([x + timedelta(days=7 * i) for i in range(3)]) | set(mo[:2]))[:4]

def fno2(goal, cap, rk, lot_over):
    now = datetime.now(IST); mk = market_state(); out = {}
    try: vix = quote("^INDIAVIX", True)["px"]
    except Exception: vix = 14.0
    for name, (t, step, _) in IDX.items():
        try:
            m, cd = chart(t, "5d", "5m", True); cl = [x[4] for x in cd]; px = m["regularMarketPrice"]
            ss = sessions(cd); day = ss[-1]; prev = ss[-2] if len(ss) > 1 else day
            pc = prev[-1][4]; vw = vwap_of(day) or px; e9, e21 = ema(cl, 9)[-1], ema(cl, 21)[-1]
            score = (2 if px > vw else -2) + (1 if e9 > e21 else -1)
            prim = "CE" if score >= 2 else "PE" if score <= -2 else None
            bias = "BULLISH" if score >= 2 else "BEARISH" if score <= -2 else "NEUTRAL"
            lot = lot_over.get(name) or LOTS[name]; atm = round(px / step) * step; cards = []
            for ed in calendar(name)[:2]:
                dte = max(0, (ed - now.date()).days); T = max(dte, 0.5) / 365; sg = vix / 100; trades = {}
                for side in ("CE", "PE"):
                    e0 = max(5.0, round(bs(px, atm, T, sg, side == "CE"), 2))
                    act = "BUY NOW" if (prim == side and mk == "OPEN") else ("PLAN NEXT SESSION" if prim == side else "AVOID")
                    trades[side] = dict(strike=atm, entry=e0, p_sl=round(e0*0.75, 2), p_t1=round(e0*1.3, 2), act=act)
                cards.append(dict(date=ed.strftime("%a %d %b %Y"), dte=dte, trades=trades))
            out[name] = dict(px=round(px, 2), chg=round((px-pc)/pc*100, 2), vix=round(vix, 1), score=score, bias=bias, prim=prim, lot=lot, spark=[round(x, 1) for x in cl[-50:]], expiries=cards)
        except Exception as e: out[name] = {"error": str(e)}
    return {"market": mk, "live": False, "lots": dict(LOTS), "indices": out}

def monitor(pos):
    out = []
    for p in pos:
        try:
            sym = p["sym"]; S["watch"][sym] = time.time(); lv = S["live"].get(sym)
            if not lv or time.time() - lv["t"] > 15: live_update([sym]); lv = S["live"].get(sym)
            px = lv["px"]; en, sl, t1 = p["entry"], p["sl"], p["t1"]; pl = (px - en) * p["qty"]
            act, lvl, why = ("EXIT NOW", "sell", "SL hit") if px <= sl else (("SELL (TARGET HIT)", "buy", "Target hit!") if px >= t1 else ("HOLD", "hold", f"SL ₹{sl} · T1 ₹{t1}"))
            out.append(dict(id=p["id"], sym=sym, px=px, pl=round(pl, 2), act=act, lvl=lvl, why=why))
        except Exception as e: out.append(dict(id=p.get("id"), sym=p.get("sym"), act="NO DATA", lvl="hold", why=str(e)[:50], px=None, pl=0))
    return out

class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def send(self, obj, code=200, ctype="application/json"):
        b = obj if isinstance(obj, bytes) else json.dumps(obj).encode()
        self.send_response(code); self.send_header("Content-Type", ctype); self.send_header("Access-Control-Allow-Origin", "*"); self.end_headers(); self.wfile.write(b)
    def do_GET(self):
        u = urllib.parse.urlparse(self.path); q = {k: v[0] for k, v in urllib.parse.parse_qs(u.query).items()}; p = u.path
        try:
            if p in ("/", "/index.html"): return self.send(open(os.path.join(HERE, "index.html"), "rb").read(), ctype="text/html; charset=utf-8")
            if p == "/api/status": return self.send({"v": 8, "market": market_state(), "progress": S["progress"], "updated": S["updated"], "scanning": S["scanning"], "count": len(S["scan"]), "universe": len(S["universe"])})
            if p == "/api/rescan":
                threading.Thread(target=scan_all, kwargs={"force_full": q.get("full") == "1"}, daemon=True).start()
                return self.send({"ok": 1})
            if p == "/api/quick":
                return self.send(quick_list(float(q.get("goal", 1000)), float(q.get("capital", 50000)),
                                            int(q.get("days", 5)), float(q.get("risk", 2)),
                                            q.get("cat", "all"), int(q.get("minv", 100000)), int(q.get("n", 50))))
            if p == "/api/monitor": return self.send(monitor(json.loads(q.get("p", "[]"))))
            if p == "/api/quotes":
                ss = [x for x in q.get("s", "").split(",")[:60] if x]; now = time.time()
                for x in ss: S["watch"][x] = now
                miss = [x for x in ss if x not in S["live"] or now - S["live"][x]["t"] > 20]
                if miss: live_update(miss)
                return self.send([S["live"][x] for x in ss if x in S["live"]])
            if p == "/api/search":
                t = q.get("q", "").upper()
                if not S["universe"]: S["universe"] = load_universe()
                r = [x for x in S["universe"] if t in x[0] or t in x[1].upper()][:15]
                return self.send([{"sym": a, "name": b, "etf": a in ETF_SET} for a, b in r])
            if p == "/api/analyze":
                sym = q["symbol"].upper().strip()
                m, cd = chart(sym, "1y"); a = analyze(sym, m, cd)
                if not a: return self.send({"error": "Not enough history or invalid NSE/BSE symbol"}, 404)
                a["name"] = m.get("longName") or sym; f = fundamentals(sym, a["px"]); a["fund"] = f; a["verdict"] = verdict(a, f)
                N = max(1, min(180, int(q.get("days", 5))))
                sd = sl_mult_for_days(N) * a["atr"]
                tgt = a["px"] + (sd * 1.8 if a["signal"] != "SELL" else -sd * 1.8)
                a["custom_hz"] = {"N": N, "dl": deadline(N).strftime("%a %d %b"), "sl": round(max(0.05, a["px"]-sd), 2), "t": round(max(0.05, tgt), 2), "pct": round(abs(tgt-a["px"])/a["px"]*100, 1)}
                if q.get("avg"): a["holding"] = holding_advice(a, float(q["avg"]), float(q.get("qty", 1)))
                return self.send(a)
            if p == "/api/fno": return self.send(fno2(float(q.get("goal", 2000)), float(q.get("capital", 30000)), float(q.get("risk", 10)), {"NIFTY": int(q.get("lotN") or 0), "BANKNIFTY": int(q.get("lotB") or 0)}))
            self.send({"error": "not found"}, 404)
        except Exception as e: self.send({"error": str(e)}, 500)

if __name__ == "__main__":
    threading.Thread(target=scanner_loop, daemon=True).start(); threading.Thread(target=price_loop, daemon=True).start()
    port = int(os.environ.get("PORT", 8765))
    print(f"TradeDesk Pro v4.1 running: http://localhost:{port}")
    ThreadingHTTPServer(("0.0.0.0", port), H).serve_forever()