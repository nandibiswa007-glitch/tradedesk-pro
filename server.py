#!/usr/bin/env python3
"""TradeDesk Pro v3 – Full NSE + Penny Stocks + Candlestick & Breakout Engine + F&O.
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
QC = {}
SKIP = {}
FC = {}  # fundamental cache
_tl = threading.local()

def yget(path):
    for n in range(3):
        try:
            c = getattr(_tl, "c", None) or http.client.HTTPSConnection("query1.finance.yahoo.com", timeout=10)
            _tl.c = c
            c.request("GET", path, headers={**UA, "Accept-Encoding": "gzip"})
            r = c.getresponse(); b = r.read()
            if r.status == 404: raise KeyError(path)
            if r.status == 429: time.sleep(1.5 * (n + 1)); continue
            if r.status != 200: raise ValueError(r.status)
            return gzip.decompress(b) if r.getheader("Content-Encoding") == "gzip" else b
        except KeyError: raise
        except Exception:
            _tl.c = None
            if n == 2: raise
            time.sleep(0.3)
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
            # Auto-upgrade cache if missing v3 fields (candle / stage)
            if S["scan"] and not any("candle" in a for a in list(S["scan"].values())[:20]):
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
    try:
        raw = get("https://nsearchives.nseindia.com/content/equities/EQUITY_L.csv", {"Referer": "https://www.nseindia.com/"}).decode()
        rows = csv.DictReader(io.StringIO(raw))
        u = [(r["SYMBOL"].strip(), r["NAME OF COMPANY"].strip()) for r in rows if r.get(" SERIES", r.get("SERIES", "")).strip() == "EQ"]
        if len(u) > 500:
            json.dump(u, open(os.path.join(HERE, "universe.json"), "w")); return u
    except Exception as e: print("NSE list failed:", e)
    p = os.path.join(HERE, "universe.json")
    return [tuple(x) for x in json.load(open(p))] if os.path.exists(p) else []

def chart(sym, rng="6mo", itv="1d", idx=False):
    t = sym if idx else sym + ".NS"
    d = json.loads(yget(f"/v8/finance/chart/{urllib.parse.quote(t)}?range={rng}&interval={itv}"))
    r = d["chart"]["result"][0]; q = r["indicators"]["quote"][0]; ts = r["timestamp"]
    c = [(ts[i], q["open"][i], q["high"][i], q["low"][i], q["close"][i], q["volume"][i] or 0)
         for i in range(len(ts)) if q["close"][i] is not None and q["high"][i] is not None and q["open"][i] is not None]
    return r["meta"], c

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

def detect_candles(op, hi, lo, cl):
    """Detect high-probability candlestick patterns on the latest 1-3 daily bars."""
    if len(cl) < 4: return "None", 0
    o1, h1, l1, c1 = op[-1], hi[-1], lo[-1], cl[-1]
    o2, h2, l2, c2 = op[-2], hi[-2], lo[-2], cl[-2]
    o3, h3, l3, c3 = op[-3], hi[-3], lo[-3], cl[-3]
    rng1 = max(h1 - l1, 1e-6); body1 = abs(c1 - o1)
    rng2 = max(h2 - l2, 1e-6); body2 = abs(c2 - o2)
    up_wick = h1 - max(o1, c1); dn_wick = min(o1, c1) - l1

    # Bullish Marubozu (strong breakout candle)
    if c1 > o1 and body1 / rng1 >= 0.78 and up_wick / rng1 <= 0.12:
        return "Bullish Marubozu", 10
    # Bullish Engulfing
    if c2 < o2 and c1 > o1 and c1 >= o2 and o1 <= c2 and body1 > body2 * 1.05:
        return "Bullish Engulfing", 10
    # Morning Star (3-bar reversal)
    if c3 < o3 and abs(c2 - o2) < rng2 * 0.35 and c1 > o1 and c1 > (o3 + c3) / 2:
        return "Morning Star", 9
    # Hammer / Pin Bar (strong rejection of lows)
    if dn_wick >= body1 * 2.0 and up_wick <= body1 * 0.6 and (c1 - l1) / rng1 >= 0.65:
        return "Hammer (Bullish)", 8
    # Inside Bar Coil (tight compression before breakout)
    if h1 <= h2 and l1 >= l2 and rng1 < rng2 * 0.75:
        return "Inside Bar Coil", 7
    # Bearish Engulfing
    if c2 > o2 and c1 < o1 and c1 <= o2 and o1 >= c2 and body1 > body2 * 1.05:
        return "Bearish Engulfing", -8
    # Shooting Star
    if up_wick >= body1 * 2.0 and dn_wick <= body1 * 0.6 and (h1 - c1) / rng1 >= 0.65:
        return "Shooting Star", -7
    if c1 > o1 and body1 / rng1 >= 0.55:
        return "Strong Green", 4
    return "Neutral", 0

def bdays_ahead(n):
    d = datetime.now(IST).date(); k = 0
    while k < n:
        d += timedelta(days=1)
        if d.weekday() < 5: k += 1
    return d.strftime("%d %b")

HZ = (1, 2, 3, 5, 7, 10); SLN = {1: 0.8, 2: 1.0, 3: 1.2, 5: 1.5, 7: 1.8, 10: 2.0}
GRID = [0.3, 0.5, 0.75, 1.0, 1.5, 2.0, 3.0, 4.0]

def hitstats(cl, hi, lo):
    n = len(cl); e = ema(cl, 20)
    tr = [0] + [max(hi[i] - lo[i], abs(hi[i] - cl[i - 1]), abs(lo[i] - cl[i - 1])) for i in range(1, n)]
    acc = {N: [[0, 0, 0.0] for _ in GRID] for N in HZ}; cnt = 0
    for i in range(20, n - 10):
        if cl[i] <= e[i]: continue
        atr = sum(tr[i - 13:i + 1]) / 14
        if atr <= 0: continue
        cnt += 1; en = cl[i]; mh = -1e18; ml = 1e18; CH = []; CL = []
        for d in range(1, 11): mh = max(mh, hi[i + d]); ml = min(ml, lo[i + d]); CH.append(mh); CL.append(ml)
        for N in HZ:
            st = en - SLN[N] * atr; stopped = CL[N - 1] <= st
            for k, m in enumerate(GRID):
                tg = en + m * atr; reached = CH[N - 1] >= tg
                if reached and stopped:
                    dw = next(d for d in range(1, N + 1) if hi[i + d] >= tg)
                    dl = next(d for d in range(1, N + 1) if lo[i + d] <= st)
                    win = dw < dl
                else: win = reached
                r = m if win else (-SLN[N] if stopped else (cl[i + N] - en) / atr)
                q = acc[N][k]; q[0] += win; q[1] += 1; q[2] += r
    if cnt < 20: return None
    return {"n": cnt, "t": {str(N): [[round(q[0] / q[1], 3), round(q[2] / q[1], 3)] for q in acc[N]] for N in HZ}}

def horizons(hr, px, atr, up):
    out = []
    if hr and up:
        for N in (1, 2, 3, 5, 7):
            tab = hr.get("t", {}).get(str(N))
            if not tab: continue
            best = None
            for k, m in enumerate(GRID):
                if tab[k][0] >= 0.52 and tab[k][1] > 0: best = (m, tab[k])
            if best:
                m, (p, e) = best
                out.append(dict(N=N, sl=round(px - SLN.get(N, 1.2) * atr, 2), t=round(px + m * atr, 2),
                                pct=round(m * atr / px * 100, 1), p=round(p * 100), dl=deadline(N).strftime("%a %d %b"), source="history"))
    have = {z["N"] for z in out}
    for N, mult in ((1, 1.2), (2, 1.8), (3, 2.4)):
        if N in have: continue
        sl_dist = SLN.get(N, 1.0) * atr
        tgt = px + (mult * atr if up else -mult * atr)
        out.append(dict(N=N, sl=round(px - sl_dist if up else px + sl_dist, 2), t=round(tgt, 2),
                        pct=round(abs(tgt - px) / px * 100, 1), p=None, dl=deadline(N).strftime("%a %d %b"), source="atr"))
    return sorted(out, key=lambda z: z["N"])[:5]

def analyze(sym, meta, cd):
    if len(cd) < 45: return None
    cl = [x[4] for x in cd]; op = [x[1] for x in cd]; hi = [x[2] for x in cd]; lo = [x[3] for x in cd]; vo = [x[5] for x in cd]
    px = meta.get("regularMarketPrice") or cl[-1]
    if px is None or px < 1.0: return None  # Penny stocks ₹1+ allowed
    atr = sum(max(hi[i]-lo[i], abs(hi[i]-cl[i-1]), abs(lo[i]-cl[i-1])) for i in range(max(1,len(cl)-14), len(cl))) / min(14, len(cl)-1)
    if atr <= 0: atr = px * 0.02
    e9 = ema(cl, 9)[-1]; e20 = ema(cl, 20)[-1]
    e50s = ema(cl, 50); e50 = e50s[-1]; e50p = e50s[-11] if len(e50s) > 11 else e50
    r = rsi(cl)
    try: adx_v = adx(hi, lo, cl)
    except Exception: adx_v = 0.0
    h20 = max(hi[-21:-1]) if len(hi) > 21 else max(hi)
    h20_prev3 = max(hi[-24:-4]) if len(hi) > 24 else h20
    l10 = min(lo[-10:]) if len(lo) >= 10 else min(lo)
    l20 = min(lo[-20:]) if len(lo) >= 20 else min(lo)
    h5 = max(hi[-6:-1]) if len(hi) > 6 else max(hi)
    l5 = min(lo[-6:-1]) if len(lo) > 6 else min(lo)
    avgv = sum(vo[-21:-1])/20 if len(vo) > 21 else (sum(vo)/len(vo) if vo else 1)
    vr = (vo[-1]/avgv) if avgv else 1.0
    vdry = sum(vo[-3:])/3 < avgv*0.9 if avgv else False
    rng5 = (max(hi[-5:]) - min(lo[-5:])) / px * 100
    rng20 = (max(hi[-20:]) - min(lo[-20:])) / px * 100
    coiling = rng5 < rng20 * 0.55
    turnover = avgv * px
    prev = cl[-2] if len(cl) > 1 else px
    chg = (px - prev)/prev*100 if prev else 0
    ret5 = (px/cl[-6]-1)*100 if len(cl) > 6 else 0
    ret20 = (px/cl[-21]-1)*100 if len(cl) > 21 else 0
    h52 = meta.get("fiftyTwoWeekHigh") or max(hi)
    l52 = meta.get("fiftyTwoWeekLow") or min(lo)
    dist = (h20 - px)/px*100 if px else 0

    candle_name, candle_pts = detect_candles(op, hi, lo, cl)

    up = px > e50 and e20 >= e50*0.99
    rising = e50 >= e50p * 0.997
    strong_up = up and rising and (e9 > e20 or px > e9)
    down = px < e50 and e20 <= e50*1.005
    strong_down = down and (e9 < e20 or px < e9)

    # Precise Breakout Stage Classification
    setup = "None"; signal = "WAIT"; stage = "NONE"
    if up and (px > h20 or (max(cl[-3:]) > h20_prev3 and px >= h20_prev3 * 0.99)):
        setup, signal, stage = "Recent Breakout", "BUY", "RECENT_BREAKOUT"
    elif up and 0 <= dist <= 3.5 and (vr >= 1.0 or coiling or r >= 50):
        setup, signal, stage = "Going to Breakout", "BUY", "ABOUT_TO_BREAKOUT"
    elif up and px <= e20*1.03 and r < 62:
        setup, signal, stage = "Pullback", "BUY", "PULLBACK"
    elif up and px > e9 and 48 <= r <= 72 and (vr >= 1.1 or ret5 > 0.8):
        setup, signal, stage = "Momentum", "BUY", "MOMENTUM"
    elif down and px < l20:
        setup, signal, stage = "Breakdown", "SELL", "BREAKDOWN"
    elif down and (px - l20)/px*100 < 2.5:
        setup, signal, stage = "Near breakdown", "SELL", "BREAKDOWN"
    elif down and px >= e20*0.97 and r > 40:
        setup, signal, stage = "Rally to resistance", "SELL", "RALLY_RES"
    elif r > 78 or px > h20*1.05:
        setup, signal = "Extended", "WAIT"
    elif r < 25 and down:
        setup, signal = "Oversold", "WAIT"

    if signal == "BUY":
        if stage == "RECENT_BREAKOUT":
            entry = px; elo, ehi = h20, px*1.015
            status = f"BUY NOW – Recent breakout. Avoid chase above {ehi:.2f}"
        elif stage == "ABOUT_TO_BREAKOUT":
            entry = h20*1.002; elo, ehi = px, entry*1.01
            status = f"GOING TO BREAKOUT – Buy above {entry:.2f} (or accumulate near {px:.2f})"
        elif stage == "PULLBACK":
            entry = min(px, e20*1.005); elo = max(e50, e20-0.7*atr); ehi = e20*1.02
            status = "BUY / limit near 20-EMA – pullback in uptrend"
        else:
            entry = px; elo, ehi = e9, px*1.012
            status = "BUY NOW – short-term momentum"
        risk = min(max(entry - (l5 - 0.2*atr), 0.8*atr), 2.4*atr)
        sl = max(0.05, entry - risk); t1 = entry + 1.8*risk; t2 = entry + 3.0*risk
        days1, days2, tstop = 1, 2, 3
    elif signal == "SELL":
        if setup == "Breakdown":
            entry = px; elo, ehi = px*0.99, l20; status = "SELL NOW – breakdown"
        elif setup == "Near breakdown":
            entry = l20*0.999; elo, ehi = entry*0.99, entry; status = f"SELL below {entry:.2f}"
        else:
            entry = px; elo, ehi = e20*0.985, px; status = "SELL – rally into resistance"
        risk = min(max((h5 + 0.2*atr) - entry, 0.8*atr), 2.4*atr)
        sl = entry + risk; t1 = max(0.05, entry - 1.8*risk); t2 = max(0.05, entry - 3.0*risk)
        days1, days2, tstop = 1, 2, 3
    else:
        entry = px; elo = ehi = px
        risk = atr; sl = max(0.05, px - atr); t1 = px + 1.8*atr; t2 = px + 3*atr
        days1 = days2 = tstop = 3; status = "No clear 1-3 day directional setup"

    drift = min(max(abs(cl[-1]-cl[-6])/5 if len(cl)>6 else atr*0.4, 0.25*atr), 0.75*atr)
    if signal != "WAIT":
        days1 = max(1, min(3, math.ceil(abs(t1-entry)/max(drift, 0.01))))
        days2 = max(days1, min(3, math.ceil(abs(t2-entry)/max(drift, 0.01))))
        tstop = 3

    warn = ""
    if signal == "BUY" and entry < h52 < t1:
        warn = f"52w high {h52:.2f} is below Target 1 – book partial near {h52:.2f}"
    if px <= 50:
        warn = ("Penny stock (high volatility – use strict SL). " + warn).strip()

    sc, why = 0, []
    hr = hitstats(cl, hi, lo)
    hz = horizons(hr, px, atr, signal != "SELL")

    if signal == "BUY":
        if strong_up: sc += 20; why.append(f"Strong uptrend (ADX {adx_v:.0f})")
        elif up: sc += 12; why.append("Price above 50-EMA")
        if stage == "RECENT_BREAKOUT": sc += 22; why.append("Fresh breakout above 20-day high")
        elif stage == "ABOUT_TO_BREAKOUT": sc += 18; why.append(f"Coiling {dist:.1f}% below 20-day high (ready to break out)")
        elif stage == "PULLBACK": sc += 16; why.append(f"Pullback to 20-EMA, RSI {r:.0f}")
        elif stage == "MOMENTUM": sc += 15; why.append("Momentum + trend alignment")
        if vr >= 1.5: sc += 12; why.append(f"Heavy volume {vr:.1f}x normal (institutional/smart buying)")
        elif vr >= 1.15: sc += 6; why.append(f"Above-average volume ({vr:.1f}x)")
        if coiling: sc += 8; why.append("Tight volatility squeeze before move")
        if 48 <= r <= 72: sc += 8; why.append(f"Healthy RSI ({r:.0f})")
        if candle_pts > 0: sc += candle_pts; why.append(f"Candlestick: {candle_name}")
        elif candle_pts < 0: sc += candle_pts; why.append(f"Caution candle: {candle_name}")
        if r > 77: sc -= 12; why.append(f"RSI {r:.0f} overheated")
    elif signal == "SELL":
        if strong_down: sc += 18; why.append(f"Downtrend (ADX {adx_v:.0f})")
        elif down: sc += 10
        if stage == "BREAKDOWN": sc += 18; why.append("Broke below 20-day support")
        if vr >= 1.3: sc += 8
        if candle_pts < 0: sc += abs(candle_pts); why.append(f"Bearish candle: {candle_name}")
    else:
        sc = 25 if setup == "Extended" else 18

    if setup == "Pullback" and vdry: sc += 6; why.append("Volume drying on dip")
    sc = max(0, min(100, sc))

    if signal != "WAIT" and sc < 50:
        act = "WATCH"; status = f"Setup visible (score {sc}) – wait for volume/price trigger"
    else:
        if signal == "BUY":
            if stage in ("RECENT_BREAKOUT", "MOMENTUM") or (stage == "PULLBACK" and px <= e20*1.01): act = "BUY NOW"
            else: act = f"BUY ABOVE {entry:.2f}" if stage == "ABOUT_TO_BREAKOUT" else f"BUY LIMIT {entry:.2f}"
        elif signal == "SELL":
            act = "SELL NOW" if setup == "Breakdown" else f"SELL BELOW {entry:.2f}"
        else:
            act = "NO TRADE"

    return dict(
        sym=sym, px=round(px,2), chg=round(chg,2), score=round(sc), rsi=round(r), adx=round(adx_v,1),
        vr=round(vr,1), atr=round(atr,2), setup=setup, stage=stage, candle=candle_name, penny=(px <= 50),
        signal=signal, act=act, status=status,
        entry=round(entry,2), entry_lo=round(elo,2), entry_hi=round(ehi,2),
        sl=round(sl,2), t1=round(t1,2), t2=round(t2,2),
        target=round(t1,2), target2=round(t2,2), target_days=days1, target_days2=days2, tstop=tstop,
        e9=round(e9,2), e20=round(e20,2), e50=round(e50,2), h20=round(h20,2), sup=round(l20,2),
        h52=round(h52,2), l52=round(l52,2), turn=round(turnover/1e7,3),
        days1=days1, days2=days2, d1=bdays_ahead(days1), d2=bdays_ahead(days2),
        tstop_date=bdays_ahead(tstop), warn=warn, why=why, hr=hr, hz=hz,
        ret5=round(ret5,1), ret20=round(ret20,1), spark=[round(x,2) for x in cl[-40:]],
        risk_pts=round(abs(entry-sl),2), rr=round(abs(t1-entry)/max(abs(entry-sl),0.01),2)
    )

def scan_one(item):
    sym = item[0]
    try:
        m, cd = chart(sym, "1y"); a = analyze(sym, m, cd)
        # Allow penny stocks (₹1+) and lower turnover (₹2 Lakh/day = 0.02 Cr)
        if a and a["px"] >= 1.0 and a.get("turn", 0) >= 0.02:
            a["name"] = item[1]; S["scan"][sym] = a; SKIP.pop(sym, None)
        else:
            SKIP[sym] = time.time(); S["scan"].pop(sym, None)
    except KeyError: SKIP[sym] = time.time()
    except Exception: pass
    S["progress"][0] += 1

def scan_all(subset=None, force_full=False):
    if S["scanning"]: return
    S["scanning"] = True
    try:
        if force_full: SKIP.clear()
        if not S["universe"]: S["universe"] = load_universe()
        now = time.time()
        todo = subset or [u for u in S["universe"] if now - SKIP.get(u[0], 0) > 7 * 86400]
        todo.sort(key=lambda u: u[0] not in S["scan"])
        S["progress"] = [0, len(todo)]
        with ThreadPoolExecutor(48) as ex: list(ex.map(scan_one, todo))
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
def _safe(f, *a):
    try: return f(*a)
    except Exception: return None

_cj = http.cookiejar.CookieJar(); _op = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(_cj)); _crumb = [None]
def _crumb_get():
    if not _crumb[0]:
        try: _op.open(urllib.request.Request("https://fc.yahoo.com", headers=UA), timeout=8)
        except Exception: pass
        _crumb[0] = _op.open(urllib.request.Request("https://query1.finance.yahoo.com/v1/test/getcrumb", headers=UA), timeout=8).read().decode()
    return _crumb[0]

def bquote(syms):
    u = "https://query1.finance.yahoo.com/v7/finance/quote?symbols=" + urllib.parse.quote(",".join(x + ".NS" for x in syms)) + "&crumb=" + urllib.parse.quote(_crumb_get())
    for r in json.loads(_op.open(urllib.request.Request(u, headers=UA), timeout=8).read())["quoteResponse"]["result"]:
        if r.get("regularMarketPrice"):
            S["live"][r["symbol"][:-3]] = {"sym": r["symbol"][:-3], "px": r["regularMarketPrice"], "chg": round(r.get("regularMarketChangePercent") or 0, 2), "t": time.time()}

def live_update(syms):
    syms = list(dict.fromkeys(syms)); ch = [syms[i:i + 40] for i in range(0, len(syms), 40)]
    def one(c):
        try: bquote(c)
        except Exception:
            _crumb[0] = None
            for x in c:
                q = _safe(quote, x)
                if q: S["live"][x] = {"sym": x, "px": q["px"], "chg": q["chg"], "t": time.time()}
    with ThreadPoolExecutor(8) as ex: list(ex.map(one, ch))

def hot_list(n=150):
    c = [a for a in S["scan"].values() if a.get("score", 0) >= 45]
    c.sort(key=lambda a: (-a.get("score", 0), -a.get("turn", 0))); return c[:n]

def price_loop():
    k = 0
    while True:
        try:
            now = time.time(); hl = hot_list()
            syms = [a["sym"] for a in hl] + [x for x, t in S["watch"].items() if now - t < 180]
            if syms: live_update(syms)
            if market_state() == "OPEN" and k % 6 == 0 and hl:
                with ThreadPoolExecutor(16) as ex: list(ex.map(lambda a: _safe(scalp_calc, a["sym"], False, "15m"), hl[:60]))
            k += 1
        except Exception: pass
        time.sleep(6 if market_state() == "OPEN" else 45)

def quote(sym, idx=False):
    k = (sym, idx)
    if k in QC and time.time() - QC[k][0] < 8: return QC[k][1]
    m, cd = chart(sym, "5d", "1d", idx)
    px = m.get("regularMarketPrice"); pc = m.get("chartPreviousClose") or cd[-2][4]
    q = {"sym": sym, "px": px, "chg": round((px - pc) / pc * 100, 2), "ts": m.get("regularMarketTime")}
    QC[k] = (time.time(), q); return q

def grade_fundamentals(f):
    if not f: return "N/A", 50
    pts = 50
    roe = f.get("roe"); rev = f.get("rev_growth"); mgn = f.get("margin"); de = f.get("debt_eq"); pe = f.get("pe")
    if roe is not None: pts += 18 if roe >= 0.15 else (8 if roe >= 0.08 else -15)
    if rev is not None: pts += 15 if rev >= 0.12 else (6 if rev > 0 else -12)
    if mgn is not None: pts += 10 if mgn >= 0.10 else (4 if mgn > 0 else -12)
    if de is not None: pts += 8 if de < 60 else (-10 if de > 150 else 0)
    if pe is not None and 5 <= pe <= 40: pts += 5
    pts = max(0, min(100, pts))
    grade = "A (Strong)" if pts >= 75 else "B (Good)" if pts >= 58 else "C (Average)" if pts >= 42 else "Weak"
    return grade, pts

def fundamentals(sym):
    c = FC.get(sym)
    if c and time.time() - c.get("_t", 0) < 7 * 86400: return c
    try:
        u = f"https://query1.finance.yahoo.com/v10/finance/quoteSummary/{sym}.NS?modules=financialData,defaultKeyStatistics,summaryDetail,assetProfile&crumb={urllib.parse.quote(_crumb_get())}"
        r = json.loads(_op.open(urllib.request.Request(u, headers=UA), timeout=10).read())["quoteSummary"]["result"][0]
        g = lambda mod, k: (r.get(mod, {}).get(k) or {}).get("raw")
        f = {"pe": g("summaryDetail", "trailingPE"), "pb": g("defaultKeyStatistics", "priceToBook"), "roe": g("financialData", "returnOnEquity"),
             "debt_eq": g("financialData", "debtToEquity"), "rev_growth": g("financialData", "revenueGrowth"), "margin": g("financialData", "profitMargins"),
             "div": g("summaryDetail", "dividendYield"), "mcap": g("summaryDetail", "marketCap"), "sector": r.get("assetProfile", {}).get("sector"), "_t": time.time()}
        f["grade"], f["fscore"] = grade_fundamentals(f)
        FC[sym] = f; return f
    except Exception: _crumb[0] = None; return None

def verdict(a, f):
    s = a.get("score", 0); sig = a.get("signal", "WAIT")
    fund_bad = f and ((f.get("roe") or 0) < 0 or (f.get("rev_growth") or 0) < -0.1)
    if sig == "SELL" and s >= 58: return "SELL"
    if sig == "BUY" and s >= 65 and not fund_bad: return "STRONG BUY"
    if sig == "BUY" and s >= 52: return "BUY (watch entry)"
    if s >= 40: return "HOLD / WATCH"
    return "AVOID"

def holding_advice(a, avg, qty):
    px = a["px"]; pl = (px - avg) / avg * 100; up = px > a["e50"]
    if px < a["sl"] and px < a["e50"] and pl < 0:
        act = "SELL / EXIT"; msg = ["Price is below its 50-day average and support: trend has turned down.", f"Exit near {px}, or on any bounce toward {a['e20']}."]
    elif pl < -5 and up and a["rsi"] < 48:
        act = "AVERAGE (small)"; msg = [f"Down {abs(pl):.1f}% but long trend is up (above 50-EMA).", f"Add at most 50% of current qty with hard stop below {a['sup']}."]
    elif pl < 0 and not up:
        act = "HOLD with strict stop / reduce"; msg = [f"Below 50-EMA. Do not average. Hard stop at {a['sup']}."]
    elif pl >= 0 and a["rsi"] > 75:
        act = "BOOK PARTIAL PROFIT"; msg = ["RSI stretched; book half and trail stop on the rest."]
    else:
        act = "HOLD"; msg = [f"Trend intact. Trail stop at {max(a['e20'], a['sl']):.2f}. Targets {a['t1']} / {a['t2']}."]
    return {"action": act, "pl_pct": round(pl, 2), "pl_amt": round((px - avg) * qty, 2), "notes": msg}

def vwap_of(day):
    v = sum(x[5] for x in day)
    return sum(((x[2] + x[3] + x[4]) / 3) * x[5] for x in day) / v if v else (day[-1][4] if day else None)

def sessions(cd):
    o = {}
    for x in cd: o.setdefault(datetime.fromtimestamp(x[0], IST).date(), []).append(x)
    return [o[k] for k in sorted(o)]

SC = {}
FALLBACK = ["RELIANCE", "HDFCBANK", "ICICIBANK", "INFY", "TCS", "SBIN", "AXISBANK", "TATAMOTORS", "ITC", "LT", "BHARTIARTL", "KOTAKBANK", "MARUTI", "BAJFINANCE", "ONGC", "NTPC", "TATASTEEL", "ADANIPORTS", "WIPRO", "HINDALCO"]
MINB = {"5m": 10, "15m": 4, "1h": 2}; TFM = {"5m": 5, "15m": 15, "1h": 60}; IV = {"5m": "5m", "15m": "15m", "1h": "60m"}

def scalp_calc(sym, idx=False, tf="5m"):
    k = (sym, idx, tf)
    if k in SC and time.time() - SC[k][0] < {"5m": 30, "15m": 60, "1h": 120}[tf]: return SC[k][1]
    m, cd = chart(sym, "1mo" if tf == "1h" else "5d", IV[tf], idx)
    ss = sessions(cd); day = ss[-1]
    if len(day) < MINB[tf] or len(cd) < 30: return None
    cl = [x[4] for x in cd]; hi = [x[2] for x in cd]; lo = [x[3] for x in cd]; vo = [x[5] for x in cd]
    px = m.get("regularMarketPrice") or cl[-1]
    vw = vwap_of(day); e9, e21 = ema(cl, 9)[-1], ema(cl, 21)[-1]; r = rsi(cl[-80:], 7)
    atr = sum(max(hi[i] - lo[i], abs(hi[i] - cl[i - 1]), abs(lo[i] - cl[i - 1])) for i in range(-14, 0)) / 14
    vr = (sum(vo[-3:]) / 3) / max(1, sum(vo[-23:-3]) / 20)
    rh, rl = max(hi[-7:-1]), min(lo[-7:-1])
    lg = sh = 0; wl = []; ws = []
    if px > vw: lg += 2; wl.append("Above VWAP: buyers in control")
    elif px < vw: sh += 2; ws.append("Below VWAP: sellers in control")
    if e9 > e21: lg += 2; wl.append("EMA9 > EMA21: short-term uptrend")
    elif e9 < e21: sh += 2; ws.append("EMA9 < EMA21: short-term downtrend")
    if 52 <= r <= 75: lg += 1; wl.append(f"Momentum rising (RSI7 {r:.0f})")
    if 25 <= r <= 48: sh += 1; ws.append(f"Momentum falling (RSI7 {r:.0f})")
    if vr >= 1.3:
        if px > vw: lg += 1; wl.append(f"Volume surge {vr:.1f}x")
        else: sh += 1; ws.append(f"Volume surge {vr:.1f}x")
    if px > rh: lg += 1; wl.append("Broke above recent high")
    if px < rl: sh += 1; ws.append("Broke below recent low")
    sig = "BUY" if lg >= 5 and lg - sh >= 3 and r < 80 else "SELL" if sh >= 5 and sh - lg >= 3 and r > 20 else "HOLD"
    why = wl if sig == "BUY" else ws if sig == "SELL" else [f"Wait for close above {rh:.2f} (buy) or below {rl:.2f} (sell)."]
    risk = max(atr, px * 0.0025); d = 1 if sig == "BUY" else -1
    pc = ss[-2][-1][4] if len(ss) > 1 else cl[0]
    a = dict(sym=sym, px=round(px, 2), chg=round((px - pc) / pc * 100, 2), sig=sig, strength=max(lg, sh), rsi=round(r), vr=round(vr, 1),
             vwap=round(vw, 2), atr=round(atr, 2), e9=round(e9, 2), e21=round(e21, 2), risk=round(risk, 2), buy_above=round(rh, 2), sell_below=round(rl, 2),
             entry=round(px, 2), sl=round(px - d * risk, 2), t1=round(px + d * 1.5 * risk, 2), t2=round(px + d * 2.5 * risk, 2), why=why,
             spark=[round(x, 2) for x in cl[-40:]])
    nb = max(1, round(1.5 * risk / max(0.6 * atr, 1e-6))); mins = nb * TFM[tf]
    a["tf"] = tf; a["eta"] = f"{mins} min" if mins < 90 else f"{mins/60:.1f} hours"
    SC[k] = (time.time(), a); return a

def scalp_list(goal, cap, lev, tf="5m", rk=2.0):
    top = sorted(S["scan"].values(), key=lambda a: -a["turn"])[:60]
    uni = [(a["sym"], a.get("name", "")) for a in top] or [(x, x) for x in FALLBACK]
    def one(it):
        try:
            a = scalp_calc(it[0], False, tf); return {**a, "name": it[1]} if a else None
        except Exception: return None
    with ThreadPoolExecutor(16) as ex: rs = [a for a in ex.map(one, uni) if a]
    for a in rs:
        if a["sig"] == "HOLD": continue
        gain = abs(a["t1"] - a["entry"]); qty = math.ceil(goal / gain)
        qg = qty; qty = min(qty, int(cap * lev // a["entry"]), int(cap * rk / 100 // max(a["risk"], 0.01)))
        if qty < 1: a["sig"] = "HOLD"; a["why"] = ["Capital too small for even 1 share."]; continue
        a.update(qty=qty, cost=round(qty * a["entry"]), gain=round(qty * gain), loss=round(qty * a["risk"]), full=qty * gain >= goal * 0.95, limit="" if qty == qg else "capital/risk limit")
    rs.sort(key=lambda a: (a["sig"] != "HOLD", a["strength"]), reverse=True)
    try: n = scalp_calc("^NSEI", True, tf); mood = {"sig": n["sig"], "px": n["px"], "vwap": n["vwap"]}
    except Exception: mood = None
    return {"market": market_state(), "mood": mood, "tf": tf, "items": rs}

# =============================== F&O ===============================
IDX = {"NIFTY": ("^NSEI", 50, 6), "BANKNIFTY": ("^NSEBANK", 100, 3), "FINNIFTY": ("^CNXFIN", 50, 3), "MIDCPNIFTY": ("^NSEMDCP50", 75, 3)}
LOTS = {"NIFTY": 65, "BANKNIFTY": 30, "FINNIFTY": 60, "MIDCPNIFTY": 120}
_lt = [0]
def ncdf(x): return 0.5 * (1 + math.erf(x / math.sqrt(2)))
def bs(S_, K, T, sg, ce, r=0.065):
    if T <= 0 or sg <= 0: return max(S_ - K, 0) if ce else max(K - S_, 0)
    v = sg * math.sqrt(T); d1 = (math.log(S_ / K) + (r + 0.5 * sg * sg) * T) / v; d2 = d1 - v
    return S_ * ncdf(d1) - K * math.exp(-r * T) * ncdf(d2) if ce else K * math.exp(-r * T) * ncdf(-d2) - S_ * ncdf(-d1)
def delta_of(S_, K, T, sg, ce):
    if T <= 0 or sg <= 0: return 1.0 if (S_ > K) == ce else 0.0
    d1 = (math.log(S_ / K) + (0.065 + 0.5 * sg * sg) * T) / (sg * math.sqrt(T)); return ncdf(d1) if ce else ncdf(d1) - 1

def load_lots():
    if time.time() - _lt[0] < 6 * 3600: return
    _lt[0] = time.time()
    try:
        raw = get("https://nsearchives.nseindia.com/content/fo/fo_mktlots.csv", {"Referer": "https://www.nseindia.com/"}).decode()
        for row in csv.reader(io.StringIO(raw)):
            r = [c.strip() for c in row]
            if len(r) > 2:
                for c in r[2:]:
                    if c.isdigit(): LOTS[r[1]] = int(c); break
    except Exception: pass

_ns = {"op": None, "t": 0}; CH = {}; CHLOCK = threading.Lock()
def nse_json(url):
    if not _ns["op"] or time.time() - _ns["t"] > 240:
        op = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
        op.open(urllib.request.Request("https://www.nseindia.com/option-chain", headers={**UA, "Accept": "text/html,*/*", "Accept-Language": "en-US,en;q=0.9"}), timeout=8).read()
        _ns["op"], _ns["t"] = op, time.time()
    h = {**UA, "Accept": "application/json, text/plain, */*", "Accept-Language": "en-US,en;q=0.9", "Referer": "https://www.nseindia.com/option-chain"}
    return json.loads(_ns["op"].open(urllib.request.Request(url, headers=h), timeout=10).read())

def parse_rows(rows, e0):
    out = {}
    for r in rows:
        k = r.get("strikePrice")
        if k is None: continue
        e = r.get("expiryDate") or r.get("expiryDates") or (r.get("CE") or r.get("PE") or {}).get("expiryDate") or e0
        for side in ("CE", "PE"):
            o = r.get(side)
            if o and o.get("lastPrice") is not None and e:
                out.setdefault(e, {}).setdefault(float(k), {})[side] = {"ltp": o.get("lastPrice") or 0, "oi": o.get("openInterest") or 0, "iv": o.get("impliedVolatility") or 0, "vol": o.get("totalTradedVolume") or 0}
    return out

def get_chain(sym):
    with CHLOCK:
        c = CH.get(sym)
        if c and time.time() - c[0] < 25: return c[1]
        chain = {}
        try:
            exps = nse_json(f"https://www.nseindia.com/api/option-chain-contract-info?symbol={sym}")["expiryDates"][:IDX[sym][2]]
            for e in exps:
                try: chain.update(parse_rows(nse_json(f"https://www.nseindia.com/api/option-chain-v3?type=Indices&symbol={sym}&expiry={urllib.parse.quote(e)}")["records"]["data"], e))
                except Exception: pass
            if not chain: chain = parse_rows(nse_json(f"https://www.nseindia.com/api/option-chain-indices?symbol={sym}")["records"]["data"], None)
        except Exception: chain = {}
        CH[sym] = (time.time() + (0 if chain else 95), chain); return chain

def calendar(sym):
    now = datetime.now(IST); d = now.date()
    def last_tue(y, m):
        x = datetime(y + (m == 12), m % 12 + 1, 1).date() - timedelta(days=1)
        while x.weekday() != 1: x -= timedelta(days=1)
        return x
    mo = []; y, m = d.year, d.month
    for _ in range(5):
        t = last_tue(y, m)
        if t > d or (t == d and now.hour * 60 + now.minute < 930): mo.append(t)
        m += 1
        if m == 13: m, y = 1, y + 1
    if sym != "NIFTY": return mo[:IDX[sym][2]]
    x = d
    while x.weekday() != 1: x += timedelta(days=1)
    if x == d and now.hour * 60 + now.minute >= 930: x += timedelta(days=7)
    wk = [x + timedelta(days=7 * i) for i in range(4)]
    return sorted(set(wk) | set(mo[:3]))[:IDX[sym][2]]

SPC = {}; DCC = {}
def spot(name):
    c = SPC.get(name)
    if c and time.time() - c[0] < 8: return c[1]
    t = IDX[name][0]; m, cd = chart(t, "5d", "5m", True)
    if name not in DCC or time.time() - DCC[name][0] > 3600: DCC[name] = (time.time(), chart(t, "6mo", "1d", True)[1])
    dd = DCC[name][1]; dc = [x[4] for x in dd]
    ss = sessions(cd); day = ss[-1]; prev = ss[-2] if len(ss) > 1 else day
    cl = [x[4] for x in cd]; px = m["regularMarketPrice"]; pc = prev[-1][4]; vw = vwap_of(day) or px
    trs = [max(dd[i][2] - dd[i][3], abs(dd[i][2] - dc[i - 1]), abs(dd[i][3] - dc[i - 1])) for i in range(1, len(dd))]
    ph, pl_ = max(x[2] for x in prev), min(x[3] for x in prev); P = (ph + pl_ + pc) / 3
    orb = day[:3]; oh, ol = max(x[2] for x in orb), min(x[3] for x in orb)
    rh = max(x[2] for x in day[-7:-1]) if len(day) > 7 else max(x[2] for x in day); rl = min(x[3] for x in day[-7:-1]) if len(day) > 7 else min(x[3] for x in day)
    lv = {"Prev day high": ph, "Prev day low": pl_, "Pivot": P, "R1": 2 * P - pl_, "S1": 2 * P - ph, "VWAP": vw}
    sp = dict(px=px, pc=pc, chg=round((px - pc) / pc * 100, 2), vw=vw, e9=ema(cl, 9)[-1], e21=ema(cl, 21)[-1], rsi=rsi(cl[-60:]) if len(cl) > 40 else 50, d20=ema(dc, 20)[-1], d50=ema(dc, 50)[-1], dpx=dc[-1],
              atr=sum(trs[-14:]) / 14, oh=oh, ol=ol, rh=rh, rl=rl, lv=lv, spark=[round(x, 1) for x in cl[-60:]])
    SPC[name] = (time.time(), sp); return sp

def build_trade(side, K, S0, e0, T, Tx, sg, A, mult, lot, goal, cap, rk, ltp_live):
    ce = side == "CE"; d = 1 if ce else -1
    def pr(Sx): return max(0.05, e0 + bs(Sx, K, Tx, sg, ce) - bs(S0, K, T, sg, ce))
    i_sl, i_t1, i_t2 = S0 - d * A * mult[0], S0 + d * A * mult[1], S0 + d * A * mult[2]
    p_sl, p_t1, p_t2 = max(pr(i_sl), 0.65 * e0), pr(i_t1), pr(i_t2)
    cost_l, pro_l, loss_l = e0 * lot, (p_t1 - e0) * lot, (e0 - p_sl) * lot
    lg = math.ceil(goal / pro_l) if pro_l > 0 else 0; lc = int(cap // cost_l) if cost_l > 0 else 0; lr = int(cap * rk / 100 // loss_l) if loss_l > 0 else 99
    lots = max(0, min(lg, lc, lr)); lim = "" if lots == lg else "capital" if lots == lc else "max-loss limit"
    why_no = f"Capital too low (1 lot ≈ ₹{cost_l:,.0f})." if lc < 1 else (f"1 lot risks ₹{loss_l:,.0f} > max loss." if lr < 1 else "")
    return dict(side=side, strike=K, entry=round(e0, 2), live=ltp_live, delta=round(delta_of(S0, K, T, sg, ce), 2), iv=round(sg * 100, 1), p_sl=round(p_sl, 2), p_t1=round(p_t1, 2), p_t2=round(p_t2, 2),
                i_sl=round(i_sl, 1), i_t1=round(i_t1, 1), i_t2=round(i_t2, 1), lots=lots, qty=lots * lot, cost=round(lots * cost_l), profit1=round(lots * pro_l), profit2=round(lots * (p_t2 - e0) * lot),
                loss=round(lots * loss_l), maxloss=round(lots * cost_l), be=round(K + e0 if ce else K - e0, 1), rr=round(pro_l / loss_l, 2) if loss_l > 0 else 0, limit=lim, why_no=why_no, lot=lot)

def fno2(goal, cap, rk, lot_over):
    load_lots(); now = datetime.now(IST); mins = now.hour * 60 + now.minute; mk = market_state(); out = {}
    try: vix = quote("^INDIAVIX", True)["px"]
    except Exception: vix = 14.0
    anylive = False
    for name in IDX:
        try:
            sp = spot(name); chain = get_chain(name); live = bool(chain); anylive |= live
            lot = lot_over.get(name) or LOTS[name]; px = sp["px"]; step = IDX[name][1]; atm = round(px / step) * step
            exps = sorted({datetime.strptime(e, "%d-%b-%Y").date() for e in chain})[:IDX[name][2]] if live else calendar(name)
            pcr = None; lv = dict(sp["lv"])
            if live and exps:
                ch0 = chain.get(exps[0].strftime("%d-%b-%Y"), {}); near = {k: v for k, v in ch0.items() if abs(k - px) <= px * 0.08}
                co = sum(v.get("CE", {}).get("oi", 0) for v in near.values()); po = sum(v.get("PE", {}).get("oi", 0) for v in near.values())
                if co > 0: pcr = round(po / co, 2)
            sig = []
            def add(t, v): sig.append({"t": t, "v": v})
            add("Above VWAP" if px > sp["vw"] else "Below VWAP", 2 if px > sp["vw"] else -2)
            add("EMA9 > EMA21" if sp["e9"] > sp["e21"] else "EMA9 < EMA21", 1 if sp["e9"] > sp["e21"] else -1)
            add("Daily above 20-EMA" if sp["dpx"] > sp["d20"] else "Daily below 20-EMA", 1 if sp["dpx"] > sp["d20"] else -1)
            add("20-EMA > 50-EMA" if sp["d20"] > sp["d50"] else "20-EMA < 50-EMA", 1 if sp["d20"] > sp["d50"] else -1)
            if pcr is not None:
                if pcr > 1.15: add(f"PCR {pcr} bullish", 1)
                elif pcr < 0.85: add(f"PCR {pcr} bearish", -1)
            score = sum(x["v"] for x in sig); prim = "CE" if score >= 3 else "PE" if score <= -3 else None
            bias = "STRONGLY BULLISH" if score >= 5 else "BULLISH" if score >= 3 else "STRONGLY BEARISH" if score <= -5 else "BEARISH" if score <= -3 else "NEUTRAL"
            trig = {"CE": max(sp["rh"], sp["vw"]), "PE": min(sp["rl"], sp["vw"])}; A = sp["atr"]
            cards = []
            for ed in exps:
                dt = datetime(ed.year, ed.month, ed.day, 15, 30, tzinfo=IST); T = max((dt - now).total_seconds(), 1200) / (365 * 86400); dte = (ed - now.date()).days
                monthly = (ed + timedelta(days=7)).month != ed.month
                if dte <= 1: sty, mult, hold, exit_by = "Same-day trade", (0.30, 0.45, 0.75), 0.1, "3:15 PM today"
                elif dte <= 10: sty, mult, hold, exit_by = "1–2 day trade", (0.5, 0.8, 1.3), 1.0, "3:15 PM tomorrow"
                else: sty, mult, hold, exit_by = "2–3 day swing", (0.7, 1.2, 2.0), 2.0, "within 3 trading days"
                Tx = max(T - hold / 365, 1200 / (365 * 86400)); ch = chain.get(ed.strftime("%d-%b-%Y"), {}); trades = {}
                for side in ("CE", "PE"):
                    ce = side == "CE"; cand = [atm, atm + step] if ce else [atm, atm - step]; best = None
                    nowok = (px >= trig[side] * 0.9995) if ce else (px <= trig[side] * 1.0005)
                    S0 = px if (nowok and prim == side) else trig[side]
                    for K in cand:
                        o = ch.get(float(K), {}).get(side)
                        sg = (o["iv"] / 100 if o and o.get("iv") else vix / 100) or vix / 100
                        ltp = o["ltp"] if o and o["ltp"] > 0 else round(bs(px, K, T, sg, ce), 2)
                        e0 = max(0.05, ltp + bs(S0, K, T, sg, ce) - bs(px, K, T, sg, ce))
                        tr = build_trade(side, K, S0, e0, T, Tx, sg, A, mult, lot, goal, cap, rk, bool(o and o["ltp"] > 0))
                        if best is None or (tr["lots"] >= 1 and tr["entry"] >= 5): best = tr; break
                    tr = best; blocks = [tr["why_no"]] if tr["why_no"] else []
                    if tr["entry"] < 5: blocks.append("Premium < ₹5")
                    opp = "above" if ce else "below"
                    if prim == side:
                        if blocks: act, cl_, note = "AVOID", "sell", "; ".join(blocks)
                        elif mk != "OPEN": act, cl_, note = "PLAN FOR NEXT SESSION", "hold", f"If {name} opens {opp} {trig[side]:.0f}, buy {tr['qty']} qty."
                        elif nowok: act, cl_, note = "BUY NOW", "buy", f"Entry near ₹{tr['entry']:.2f}."
                        else: act, cl_, note = "WAIT FOR TRIGGER", "hold", f"Buy when {name} trades {opp} {trig[side]:.0f}."
                    elif prim is None:
                        act, cl_, note = ("AVOID", "sell", "; ".join(blocks)) if blocks else ("WAIT FOR TRIGGER", "hold", f"No clear trend. Wait for {opp} {trig[side]:.0f}.")
                    else: act, cl_, note = "AVOID", "sell", f"Against today's trend ({bias.lower()})."
                    tr.update(act=act, c=cl_, note=note, trig=round(trig[side], 1), exit_by=exit_by); trades[side] = tr
                cards.append(dict(date=ed.strftime("%a %d %b %Y"), kind="Monthly" if monthly else "Weekly", dte=dte, style=sty, exit_by=exit_by, trades=trades))
            out[name] = dict(px=round(px, 2), chg=sp["chg"], vwap=round(sp["vw"], 1), rsi=round(sp["rsi"]), vix=round(vix, 1), score=score, bias=bias, prim=prim, signals=sig, pcr=pcr, atr=round(A, 1), lot=lot,
                             levels=sorted([{"n": k, "v": round(v, 1)} for k, v in lv.items()], key=lambda z: -z["v"]), spark=sp["spark"], expiries=cards, live=live)
        except Exception as e: out[name] = {"error": str(e)}
    return {"market": mk, "live": anylive, "lots": dict(LOTS), "indices": out}

def next_bday(d):
    d += timedelta(days=1)
    while d.weekday() >= 5: d += timedelta(days=1)
    return d

def deadline(N):
    n = datetime.now(IST); d = n.date()
    if n.weekday() >= 5 or n.hour * 60 + n.minute >= 915: d = next_bday(d)
    for _ in range(N - 1): d = next_bday(d)
    return datetime(d.year, d.month, d.day, 15, 15, tzinfo=IST)

def interp(tab, m):
    if m <= GRID[0]: return tab[0]
    for i in range(1, len(GRID)):
        if m <= GRID[i]:
            f = (m - GRID[i - 1]) / (GRID[i] - GRID[i - 1]); return [tab[i - 1][j] + (tab[i][j] - tab[i - 1][j]) * f for j in (0, 1)]
    return None

def quick_list(goal, cap, N, rk, minp, cat="all", n=50):
    dl = deadline(N); mk = market_state(); res = []; needs = []; st = {"unreach": 0, "lowp": 0, "cand": 0}
    cands = sorted(S["scan"].values(), key=lambda a: (-(a.get("stage") in ("RECENT_BREAKOUT", "ABOUT_TO_BREAKOUT")), -(a.get("signal") == "BUY"), -a.get("score", 0), -a.get("vr", 0)))
    for a in cands:
        px_base = a.get("px", 0)
        if cat == "penny" and px_base > 50: continue
        if cat == "small" and px_base > 200: continue
        if cat == "breakout" and a.get("stage") != "RECENT_BREAKOUT": continue
        if cat == "near" and a.get("stage") != "ABOUT_TO_BREAKOUT": continue
        min_turn = 0.02 if cat in ("penny", "small") else 0.10
        if a.get("turn", 0) < min_turn or a.get("rsi", 50) > 82: continue
        lv = S["live"].get(a["sym"]); px = lv["px"] if lv else px_base; chg = lv["chg"] if lv else a.get("chg", 0)
        if px is None or px < 1.0: continue
        if a.get("signal") != "SELL" and px < a.get("e50", px) * 0.96: continue
        atr = a.get("atr") or px * 0.025
        sd = SLN.get(N, 1.2) * atr
        qty = int(min(cap // px, cap * rk / 100 // max(sd, 0.01)))
        if qty < 1: continue
        st["cand"] += 1
        need = goal / qty; needs.append(need / px * 100)
        hr = a.get("hr"); v = None
        if hr and hr.get("t") and str(N) in hr["t"]: v = interp(hr["t"][str(N)], need / atr)
        if v and (v[0]*100 < minp or v[1] <= 0):
            st["lowp"] += 1
            if a.get("score", 0) < 52 and a.get("stage") not in ("RECENT_BREAKOUT", "ABOUT_TO_BREAKOUT"): continue
            v = None
        if not v:
            move_atr = need / atr
            p_est = max(0.35, min(0.75, 0.64 - 0.08*max(0, move_atr-1.2)))
            v = (p_est, 0.4)
            if a.get("score", 0) < 42 and a.get("signal") not in ("BUY", "SELL"):
                st["unreach"] += 1; continue
        sig = a.get("signal", "WAIT")
        if mk != "OPEN": act, c, note = "PLAN FOR NEXT SESSION", "hold", a.get("status") or "Review at next open."
        elif sig == "BUY": act, c, note = a.get("act", "BUY NOW"), "buy", a.get("status") or "Breakout / momentum setup"
        elif sig == "SELL": act, c, note = "SELL / SHORT", "sell", a.get("status") or "Downside setup"
        else: act, c, note = "WATCH", "hold", "Wait for trigger"
        t1 = px + need if sig != "SELL" else max(0.05, px - need)
        sl = max(0.05, px - sd) if sig != "SELL" else px + sd
        why = [f"Needs +{need/px*100:.2f}% (₹{need:.2f}/sh) · Daily ATR ~{atr/px*100:.1f}%"] + (a.get("why") or [])[:3]
        conf = 0.40*(v[0]*100) + 0.45*a.get("score", 50) + (15 if a.get("stage") in ("RECENT_BREAKOUT", "ABOUT_TO_BREAKOUT") else 0)
        res.append(dict(
            sym=a["sym"], name=a.get("name",""), px=round(px,2), chg=chg,
            entry=round(px,2), sl=round(sl,2), t1=round(t1,2),
            qty=qty, cost=round(qty*px), gain=round(qty*need), loss=round(qty*sd),
            p=round(v[0]*100), ev=round(qty*atr*v[1],2), score=a.get("score",0),
            act=act, c=c, note=note, why=why, spark=a.get("spark"),
            candle=a.get("candle","Neutral"), stage=a.get("stage","NONE"), setup=a.get("setup",""), penny=(px <= 50),
            need_pct=round(need/px*100,2), days=N, dl=int(dl.timestamp()*1000), dl_txt=dl.strftime("%a %d %b, 3:15 PM"),
            conf=round(conf,1), signal=sig, target_days=N
        ))
        if len(res) >= n * 2: break
    res.sort(key=lambda a: -a["conf"]); needs.sort()
    st["need_pct"] = round(needs[len(needs) // 2], 2) if needs else None
    return {"market": mk, "items": res[:n], "stats": st}

def tmin(dt):
    d0 = datetime(2020, 1, 6, tzinfo=IST).date(); d = dt.date(); k = (d - d0).days
    return ((k // 7) * 5 + min(k % 7, 5)) * 375 + (min(max(dt.hour * 60 + dt.minute - 555, 0), 375) if d.weekday() < 5 else 0)

def monitor(pos):
    out = []; now = datetime.now(IST); mk = market_state()
    for p in pos:
        try:
            sym = p["sym"]; S["watch"][sym] = time.time(); lv = S["live"].get(sym)
            if not lv or time.time() - lv["t"] > 15: live_update([sym]); lv = S["live"].get(sym)
            px = lv["px"]; en, sl, t1 = p["entry"], p["sl"], p["t1"]; pl = (px - en) * p["qty"]
            dl = datetime.fromtimestamp(p["dl"] / 1000, IST); t0 = datetime.fromtimestamp(p["t0"] / 1000, IST)
            tot = max(1, tmin(dl) - tmin(t0)); fr = (tmin(now) - tmin(t0)) / tot; prog = (px - en) / (t1 - en) if t1 > en else 0
            act, lvl, why, trail = "HOLD", "hold", f"Plan intact. Stop ₹{sl:.2f}, target ₹{t1:.2f}.", None
            if px <= sl: act, lvl, why = "EXIT NOW", "sell", "Stop-loss hit. Exit now."
            elif px >= t1: act, lvl, why = "SELL (TARGET HIT)", "buy", "Target hit! Book profit."
            elif now >= dl - timedelta(minutes=20): act, lvl, why = "EXIT NOW (TIME UP)", "sell", "Time limit reached."
            elif prog >= 0.5: trail = round(en, 2); why = f"Halfway to target. Trail SL to ₹{en:.2f}."
            out.append(dict(id=p["id"], sym=sym, px=px, pl=round(pl, 2), pl_pct=round((px / en - 1) * 100, 2), prog=round(prog * 100), act=act, lvl=lvl, why=why, trail=trail))
        except Exception as e: out.append(dict(id=p.get("id"), sym=p.get("sym"), act="NO DATA", lvl="hold", why=str(e)[:60], px=None, pl=0, pl_pct=0, prog=0, trail=None))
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
            if p == "/api/status": return self.send({"v": 6, "market": market_state(), "progress": S["progress"], "updated": S["updated"], "scanning": S["scanning"], "count": len(S["scan"])})
            if p == "/api/rescan":
                threading.Thread(target=scan_all, kwargs={"force_full": q.get("full") == "1"}, daemon=True).start()
                return self.send({"ok": 1})
            if p == "/api/quick":
                return self.send(quick_list(float(q.get("goal", 500)), float(q.get("capital", 50000)),
                                            (int(q.get("days", 2)) if int(q.get("days", 2)) in HZ else 2),
                                            float(q.get("risk", 2)), float(q.get("minp", 40)),
                                            q.get("cat", "all"), int(q.get("n", 50))))
            if p == "/api/monitor": return self.send(monitor(json.loads(q.get("p", "[]"))))
            if p == "/api/quotes":
                ss = [x for x in q.get("s", "").split(",")[:60] if x]; now = time.time()
                for x in ss: S["watch"][x] = now
                miss = [x for x in ss if x not in S["live"] or now - S["live"][x]["t"] > 20]
                if miss: live_update(miss)
                return self.send([S["live"][x] for x in ss if x in S["live"]])
            if p == "/api/search":
                t = q.get("q", "").upper(); r = [x for x in S["universe"] if t in x[0] or t in x[1].upper()][:12]
                return self.send([{"sym": a, "name": b} for a, b in r])
            if p == "/api/analyze":
                sym = q["symbol"].upper().replace(".NS", ""); m, cd = chart(sym, "1y"); a = analyze(sym, m, cd)
                if not a: return self.send({"error": "Not enough history"}, 404)
                a["name"] = m.get("longName") or sym; f = fundamentals(sym); a["fund"] = f; a["verdict"] = verdict(a, f)
                if q.get("avg"): a["holding"] = holding_advice(a, float(q["avg"]), float(q.get("qty", 1)))
                return self.send(a)
            if p == "/api/intra": return self.send(scalp_list(float(q.get("goal", 500)), float(q.get("capital", 50000)), float(q.get("lev", 1)), q.get("tf", "5m") if q.get("tf") in TFM else "5m", float(q.get("risk", 2))))
            if p == "/api/fno": return self.send(fno2(float(q.get("goal", 2000)), float(q.get("capital", 30000)), float(q.get("risk", 10)), {"NIFTY": int(q.get("lotN") or 0), "BANKNIFTY": int(q.get("lotB") or 0)}))
            self.send({"error": "not found"}, 404)
        except Exception as e: self.send({"error": str(e)}, 500)

if __name__ == "__main__":
    threading.Thread(target=scanner_loop, daemon=True).start(); threading.Thread(target=price_loop, daemon=True).start()
    port = int(os.environ.get("PORT", 8765))
    print(f"TradeDesk Pro v3 running: http://localhost:{port}")
    ThreadingHTTPServer(("0.0.0.0", port), H).serve_forever()