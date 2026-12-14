"""
NSE + BSE Auto Screener  ->  index.html + data.json
Data: official NSE / BSE bhavcopy (exchange-adjusted previous close) + NSE live feed. No Yahoo.
Install:  pip install pandas requests numpy
"""
import io, json, os, re, sys, time, bisect, threading, webbrowser, datetime as dt, requests, numpy as np, pandas as pd
from urllib.parse import quote
from concurrent.futures import ThreadPoolExecutor

IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120 Safari/537.36",
      "Accept-Language": "en-US,en;q=0.9"}
CACHE = "cache"; os.makedirs(CACHE, exist_ok=True)
HF, NF, UF, OF = (f"{CACHE}/{n}" for n in ("history.csv.gz", "names.csv", "universe.csv", "holidays.txt"))
COLS = ["date", "ex", "code", "sym", "prev", "open", "high", "low", "close", "vol"]
DT = {"date": str, "ex": str, "code": str, "sym": str}

ERR, T0, BUDGET = 0, time.time(), 90       # fast runs: stop quickly if blocked, max 90 s of downloads per run (the rest continues next run)

def get(s, url):
    global ERR
    if ERR >= 4: return None
    try:
        r = s.get(url, timeout=(5, 12))
        if r.status_code == 200 and len(r.content) > 500: ERR = 0; return r
        if r.status_code == 404: return None
        ERR += 1
    except Exception: ERR += 1
    return None

def csv_text(r, key, what):
    """CSV text from the real header line onward; None (with a printed hint) if the reply is not the expected file."""
    global ERR
    lines = r.text.splitlines()
    k = next((i for i, l in enumerate(lines[:30]) if key in l and l.count(",") >= 5), None)
    if k is None:
        ERR += 1; print(f"{what}: unexpected reply, first 200 chars: {r.text[:200]!r}"); return None
    return "\n".join(lines[k:])

def num(x, c): return pd.to_numeric(x[c].astype(str).str.strip(), errors="coerce")

def nse_bhav(s, d):                      # all NSE equities, one day (official)
    r = get(s, f"https://nsearchives.nseindia.com/products/content/sec_bhavdata_full_{d:%d%m%Y}.csv")
    if r is None: return None
    t = csv_text(r, "SYMBOL", "NSE daily file")
    if t is None: return None
    x = pd.read_csv(io.StringIO(t)); x.columns = [c.strip() for c in x.columns]
    x = x[x["SERIES"].astype(str).str.strip() == "EQ"]
    sym = x["SYMBOL"].astype(str).str.strip()
    out = pd.DataFrame({"date": d.isoformat(), "ex": "NSE", "code": sym, "sym": sym, "prev": num(x, "PREV_CLOSE"),
                        "open": num(x, "OPEN_PRICE"), "high": num(x, "HIGH_PRICE"), "low": num(x, "LOW_PRICE"),
                        "close": num(x, "CLOSE_PRICE"), "vol": num(x, "TTL_TRD_QNTY")})
    return out.dropna(subset=["prev", "close"])

def bse_bhav(s, d, skip):                # BSE-only equities, one day (official)
    r = get(s, f"https://www.bseindia.com/download/BhavCopy/Equity/BhavCopy_BSE_CM_0_0_0_{d:%Y%m%d}_F_0000.CSV")
    if r is None: return None
    t = csv_text(r, "FinInstrmId", "BSE daily file")
    if t is None: return None
    x = pd.read_csv(io.StringIO(t)); x.columns = [c.strip() for c in x.columns]
    if "FinInstrmTp" in x: x = x[x["FinInstrmTp"].astype(str).str.strip() == "STK"]
    x = x[~x["ISIN"].isin(skip)]
    out = pd.DataFrame({"date": d.isoformat(), "ex": "BSE", "code": x["FinInstrmId"].astype(str).str.strip(),
                        "sym": x["TckrSymb"].astype(str).str.strip(), "name": x["FinInstrmNm"].astype(str).str.strip(),
                        "prev": num(x, "PrvsClsgPric"), "open": num(x, "OpnPric"), "high": num(x, "HghPric"),
                        "low": num(x, "LwPric"), "close": num(x, "ClsPric"), "vol": num(x, "TtlTradgVol")})
    return out.dropna(subset=["prev", "close"])

def nse_equity_list(s):
    try:
        s.get("https://www.nseindia.com", timeout=10)
        d = pd.read_csv(io.StringIO(s.get("https://nsearchives.nseindia.com/content/equities/EQUITY_L.csv", timeout=15).text))
        d.columns = [c.strip() for c in d.columns]
        u = pd.DataFrame({"symbol": d["SYMBOL"].str.strip(), "name": d["NAME OF COMPANY"], "isin": d["ISIN NUMBER"]})
        u.to_csv(UF, index=False); return u
    except Exception as e:
        print("NSE stock list failed, using saved copy:", e)
        return pd.read_csv(UF) if os.path.exists(UF) else pd.DataFrame(columns=["symbol", "name", "isin"])

def update_history(s, uni):
    h = pd.read_csv(HF, dtype=DT) if os.path.exists(HF) else pd.DataFrame(columns=COLS)
    hol = set(open(OF).read().split()) if os.path.exists(OF) else set()
    names = pd.read_csv(NF, dtype=str) if os.path.exists(NF) else pd.DataFrame(columns=["ex", "code", "name"])
    have, today, skip = set(h["date"]), dt.datetime.now(IST).date(), set(uni["isin"])
    new, nm, maybe = [], [], set()
    b = requests.Session(); b.headers.update({**UA, "Referer": "https://www.bseindia.com/"})
    todo = [(i, today - dt.timedelta(days=i)) for i in range(175)]
    todo = [(i, d) for i, d in todo if d.weekday() <= 4 and d.isoformat() not in have and d.isoformat() not in hol]
    def one(t):
        i, d = t
        if ERR >= 4 or time.time() - T0 > BUDGET: return i, d, None, None, True
        return i, d, nse_bhav(s, d), bse_bhav(b, d, skip), False
    with ThreadPoolExecutor(4) as p: res = list(p.map(one, todo))
    if any(r[4] for r in res): print("Download limit reached (or exchange not responding): the rest continues in the next run")
    for i, d, a, c, skipped in res:
        if skipped: continue
        if a is None:
            if c is None and i >= 3: maybe.add(d.isoformat())      # looks like a market holiday
            continue
        new.append(a[COLS])
        if c is not None: new.append(c[COLS]); nm.append(c[["ex", "code", "name"]])
    if new:
        h = pd.concat([h] + new, ignore_index=True)
        h = h[h["date"].isin(sorted(h["date"].unique())[-120:])]
        h.to_csv(HF, index=False); open(OF, "w").write("\n".join(sorted(hol | maybe)))
    if nm: pd.concat([names] + nm).drop_duplicates(["ex", "code"], keep="last").to_csv(NF, index=False)
    return h

def nse_live(s):                         # NSE live feed (works only if NSE lets the server in)
    s.headers.update({"Accept": "application/json", "Referer": "https://www.nseindia.com/market-data/live-equity-market"})
    try: s.get("https://www.nseindia.com/market-data/live-equity-market", timeout=10)
    except Exception: pass
    rows, seen, td, why = [], set(), None, []
    for ix in ("NIFTY TOTAL MARKET", "NIFTY 500", "NIFTY SMALLCAP 250", "NIFTY MICROCAP 250", "NIFTY MIDCAP 150"):
        try:
            r = s.get("https://www.nseindia.com/api/equity-stockIndices", params={"index": ix}, timeout=15)
            if r.status_code != 200: why.append(f"{ix}: HTTP {r.status_code}"); continue
            j = r.json(); td = dt.datetime.strptime(j["timestamp"][:11], "%d-%b-%Y").date()
        except Exception as e: why.append(f"{ix}: {type(e).__name__}"); continue
        for d in j.get("data", []):
            if d["symbol"] in seen or d["symbol"].startswith("NIFTY") or not d.get("lastPrice") or not d.get("previousClose"): continue
            seen.add(d["symbol"])
            rows.append({"date": td.isoformat(), "ex": "NSE", "code": d["symbol"], "sym": d["symbol"], "prev": float(d["previousClose"]),
                         "open": float(d.get("open") or 0), "high": float(d.get("dayHigh") or 0), "low": float(d.get("dayLow") or 0),
                         "close": float(d["lastPrice"]), "vol": float(d.get("totalTradedVolume") or 0),
                         "pc30": d.get("perChange30d"), "name": (d.get("meta") or {}).get("companyName"), "src": "N"})
        if len(rows) >= 700: break       # Total Market already covers the rest
    if len(rows) < 100: raise ValueError("; ".join(why)[:90] or "too little data")
    return pd.DataFrame(rows), td

# ---------------- Google Finance prices for stocks the NSE live feed does not cover ----------------
GWORK, DIAG = 5, {}
_tl = threading.local(); _gl = threading.Lock()

def g_num(x):
    try: return float(re.sub(r"[^\d.]", "", x))
    except Exception: return None

def g_parse(html):
    """(price, previous close, day high, day low, unix time) from a Google Finance quote page"""
    m = re.search(r'data-last-price="([\d.]+)"', html) or re.search(r'class="[^"]*YMlKec[^"]*"[^>]*>([^<]+)<', html)
    price = g_num(m.group(1)) if m else None
    m = re.search(r'Previous close</div>.*?class="P6K39c">([^<]+)<', html, re.S)
    prev = g_num(m.group(1)) if m else None
    hi = lo = None
    m = re.search(r'Day range</div>.*?class="P6K39c">([^<]+)<', html, re.S)
    if m:
        p = re.findall(r"[\d,]+\.?\d*", m.group(1))
        if len(p) >= 2: lo, hi = g_num(p[0]), g_num(p[1])
    m = re.search(r'data-last-normal-market-timestamp="(\d+)"', html)
    return price, prev, hi, lo, (int(m.group(1)) if m else None)

def mk_row(it, price, prev, hi, lo, vol, d, src, op=None):
    ex, code, sym, last_close = it
    prev = prev or last_close
    if not price or not prev or d is None: return None
    if not (0.4 < price / prev < 2.5) or not (0.7 < prev / last_close < 1.43): return None   # wrong page / parse error
    return {"date": d.isoformat(), "ex": ex, "code": code, "sym": sym, "prev": prev, "open": float(op) if op else float("nan"), "high": hi or price,
            "low": lo or price, "close": price, "vol": float(vol) if vol else float("nan"), "pc30": None, "name": None, "src": src}

def sess():
    if not hasattr(_tl, "s"):
        _tl.s = requests.Session(); _tl.s.headers.update({**UA, "Accept": "application/json,text/html", "Cookie": "CONSENT=YES+cb; SOCS=CAI"})
    return _tl.s

def g_one(it, ST):                       # Google Finance page: price only (no volume there)
    if time.time() - ST["t0"] > ST["budget"] or ST["run"] >= 40: return None
    ex, code, sym, _ = it
    url = f"https://www.google.com/finance/quote/{quote(sym if ex == 'NSE' else code, safe='')}:{'NSE' if ex == 'NSE' else 'BOM'}?hl=en"
    price = prev = hi = lo = ts = None; why = ""
    time.sleep(0.15)                     # go gently, Google blocks fast crawlers
    try:
        r = sess().get(url, timeout=(6, 15))
        if r.status_code != 200: why = f"HTTP {r.status_code}"
        else:
            price, prev, hi, lo, ts = g_parse(r.text)
            if not price: why = "consent/captcha page" if ("consent.google" in r.url or "unusual traffic" in r.text) else "price not found in page"
    except Exception as e: why = type(e).__name__
    with _gl:
        if not price: ST["bad"] += 1; ST["run"] += 1; ST.setdefault("why", why); return None
        ST["ok"] += 1; ST["run"] = 0
    if ts: d = dt.datetime.fromtimestamp(ts, IST).date()
    else:
        n = dt.datetime.now(IST); d = n.date() if n.weekday() < 5 and n.hour * 60 + n.minute >= 555 else None
    return mk_row(it, price, prev, hi, lo, None, d, "G")

# ---------------- TradingView scanner: ONE request returns every NSE/BSE stock with price, day range and volume ----------------
TVURL = "https://scanner.tradingview.com/india/scan"
def norm(x): return re.sub(r"[^A-Z0-9]", "_", str(x).upper())

def tv_fill(h, live):
    n = dt.datetime.now(IST)
    if n.weekday() > 4 or n.hour * 60 + n.minute < 555:
        DIAG["TradingView"] = "skipped (market not open yet today)"; return live
    cols = ["name", "close", "change_abs", "high", "low", "open", "volume", "exchange", "update_mode"]
    out, i, mode = {}, 0, ""
    hd = {**UA, "Origin": "https://www.tradingview.com", "Referer": "https://www.tradingview.com/", "Content-Type": "application/json"}
    while i < 9000:
        body = {"filter": [{"left": "type", "operation": "in_range", "right": ["stock", "dr", "fund"]}], "options": {"lang": "en"},
                "markets": ["india"], "symbols": {"query": {"types": []}, "tickers": []}, "columns": cols,
                "sort": {"sortBy": "volume", "sortOrder": "desc"}, "range": [i, i + 1000]}
        r = requests.post(TVURL, data=json.dumps(body), headers=hd, timeout=20)
        if r.status_code != 200: raise ValueError(f"HTTP {r.status_code}")
        data = r.json().get("data", [])
        for it in data:
            d = dict(zip(cols, it["d"])); mode = mode or str(d.get("update_mode") or "")
            if d.get("name"): out[(d["exchange"], norm(d["name"]))] = d
        if len(data) < 1000: break
        i += 1000
    eod = h["date"].max(); x = h[h["date"] == eod]
    if live is not None and len(live):
        got = set(zip(live["ex"], live["code"].astype(str)))
        x = x[[(a, str(b)) not in got for a, b in zip(x["ex"], x["code"])]]
    rows = []
    for r in x.itertuples():
        d = out.get((r.ex, norm(r.sym))) or out.get((r.ex, norm(r.code)))
        if not d or not d.get("close"): continue
        price = float(d["close"]); prev = price - float(d.get("change_abs") or 0)
        if abs(price - r.close) < 0.006 and abs(prev - r.prev) < 0.006: continue     # same session as the official data, nothing new
        o = mk_row((r.ex, str(r.code), r.sym, r.close), price, prev, d.get("high"), d.get("low"), d.get("volume"), n.date(), "T", op=d.get("open"))
        if o: rows.append(o)
    DIAG["TradingView"] = f"{len(rows)} fresh of {len(out)} listed" + (", 15-min delayed" if "delayed" in mode else (", real-time" if mode else ""))
    print("TradingView", DIAG["TradingView"])
    if not rows: return live
    g = pd.DataFrame(rows); g = g[g["date"] > eod]
    if live is not None and len(live) and len(g): g = g[g["date"] >= live["date"].max()]
    return pd.concat([live, g], ignore_index=True) if (live is not None and len(live)) else g

def quote_fill(h, live, fn, label, budget, gmax):
    """Today's price for every stock still without a live price, most traded first."""
    eod = h["date"].max(); x = h[h["date"] == eod]
    if live is not None and len(live):
        got = set(zip(live["ex"], live["code"].astype(str)))
        x = x[[(a, str(b)) not in got for a, b in zip(x["ex"], x["code"])]]
    x = x.assign(t=x["close"] * x["vol"].fillna(0)).sort_values("t", ascending=False).head(gmax)
    items = [(r.ex, str(r.code), r.sym, r.close) for r in x.itertuples()]
    ST = {"ok": 0, "bad": 0, "run": 0, "t0": time.time(), "budget": budget}
    print(f"{label}: trying {len(items)} stocks")
    with ThreadPoolExecutor(GWORK) as p: out = [o for o in p.map(lambda it: fn(it, ST), items) if o]
    DIAG[label] = f"{len(out)} fresh, {ST['ok']} read, {ST['bad']} failed" + ((f" (stopped, reason: {ST.get('why')})" if ST["run"] >= 40 else (f" (first failure: {ST['why']})" if ST.get("why") else "")))
    print(label, DIAG[label])
    if not out: return live
    g = pd.DataFrame(out); g = g[g["date"] > eod]
    if live is not None and len(live) and len(g): g = g[g["date"] >= live["date"].max()]
    return pd.concat([live, g], ignore_index=True) if (live is not None and len(live)) else g

def build(h, uni, names, live=None, td=None):
    h = h[(h["prev"] > 0) & (h["close"] > 0)]
    eod_last, lv = (h["date"].max() if len(h) else ""), {}
    if live is not None and len(live):                     # today's live candle (NSE feed or Google Finance)
        nw = live[live["date"] > eod_last]
        if len(nw):
            h = pd.concat([h, nw[COLS]], ignore_index=True)
            lv = {(r.ex, str(r.code)): {"G": 2, "T": 3}.get(r.src, 1) for r in nw.itertuples()}
    dates = sorted(h["date"].unique())
    nm = {("NSE", r.symbol): r.name for r in uni.itertuples()}
    nm.update({(r.ex, str(r.code)): r.name for r in names.itertuples()})
    lrow = {}
    if live is not None:
        lrow = {r.code: r for r in live.itertuples() if r.ex == "NSE"}
        for c_, r_ in lrow.items(): nm.setdefault(("NSE", c_), r_.name if isinstance(r_.name, str) and r_.name else c_)
    rows = []
    for (ex, code), g in h.groupby(["ex", "code"], sort=False):
        g = g.sort_values("date"); lastd = g["date"].iloc[-1]
        if lastd < eod_last: continue                      # did not trade recently: skip stale stock
        dl = dates[:bisect.bisect_right(dates, lastd)]
        r, ds, ratio = g.iloc[-1], g["date"].values, (g["close"] / g["prev"]).values
        def ret(n):
            m = np.isin(ds, dl[-n:])
            return round(float(ratio[m].prod() - 1) * 100, 2) if len(dl) >= n and m.sum() >= max(1, n // 2) else None
        prior, l20 = np.isin(ds, dl[-21:-1]), np.isin(ds, dl[-20:])
        avg = g["vol"].values[prior].mean() if prior.any() else 0
        vok = bool(pd.notna(r["vol"]))
        vr = r["vol"] / avg if (avg and vok) else None
        rng = r["high"] - r["low"]; cp = (r["close"] - r["low"]) / rng if rng > 0 else 0.5
        hi20 = g["high"].values[prior].max() if prior.any() else r["high"]
        d1, w, mo, q = ret(1), ret(5), ret(21), ret(63)
        adj = np.cumprod(ratio); ma = pd.Series(adj).rolling(10, min_periods=10).mean().values; k = 0
        for v_ in (adj > ma)[::-1]:                       # days in a row closing above the 10-day average = steady climb
            if v_: k += 1
            else: break
        k = min(k, 100); base = adj[-k - 1] if 0 < k < len(adj) else 1.0
        gg = round(float(adj[-1] / base - 1) * 100, 1) if k else None
        gd = k if (gg is not None and gg > 0) else 0; us = 0
        for v_ in ratio[::-1]:                             # strict streak: days in a row without a down close
            if v_ >= 1: us += 1
            else: break
        lr = lrow.get(code) if ex == "NSE" else None
        if mo is None and lr is not None and pd.notna(lr.pc30): mo = round(float(lr.pc30), 2)   # NSE's own 30-day change
        sc = sum([d1 >= 1.5, (vr or 0) >= 1.5, cp >= 0.8, r["close"] > hi20,
                  r["close"] > g["close"].values[l20].mean() and (w or 0) > 0])
        p, sl = float(r["close"]), round(float(r["low"]), 2)
        gp = round((r["open"] / r["prev"] - 1) * 100, 2) if pd.notna(r["open"]) and r["open"] > 0 and r["prev"] > 0 else None   # gap at the open
        rows.append({"s": r["sym"], "n": nm.get((ex, str(code)), r["sym"]), "e": ex, "p": round(p, 2), "d": d1,
                     "v": int(r["vol"]) if vok else None, "vr": round(float(vr), 2) if vr else None, "w": w, "m": mo, "q": q, "sc": int(sc), "gd": gd, "gg": gg, "us": us, "gp": gp, "cp": int(round(cp * 100)), "hb": int(r["close"] > hi20), "dk": lastd, "sl": sl,
                     "tg": round(p + 1.5 * (p - sl), 2), "lv": lv.get((ex, str(code)), 0),
                     "dd": dt.date.fromisoformat(lastd).strftime("%d %b"),
                     "g": f"{code}:NSE" if ex == "NSE" else f"{code}:BOM"})
    return rows


HTML = """<!doctype html><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1">
<title>Market Screener</title><link rel=manifest href=manifest.json><meta name=theme-color content="#3b5bdb"><link rel=apple-touch-icon href=icon-192.png><meta name=apple-mobile-web-app-capable content=yes><meta name=mobile-web-app-capable content=yes><style>
:root{--bg:#f4f6fb;--card:#ffffff;--b:#e1e6f0;--t:#14182b;--m:#6a7592;--g:#0f9d58;--r:#e5384d;--a:#3b5bdb}
*{box-sizing:border-box}body{margin:0;background:radial-gradient(1200px 600px at 10% -10%,#e3eaff,transparent),var(--bg);
color:var(--t);font:700 14px system-ui,sans-serif;padding:20px}
h1{margin:0 0 4px;font-size:26px;background:linear-gradient(90deg,#6c8cff,#22d38a);-webkit-background-clip:text;color:transparent}
.sub{color:var(--m);margin-bottom:16px}.f{display:grid;grid-template-columns:repeat(auto-fit,minmax(130px,1fr));gap:10px;
background:var(--card);border:1px solid var(--b);border-radius:14px;padding:14px;margin-bottom:14px}
label{display:flex;flex-direction:column;gap:4px;color:var(--m);font-size:11px;text-transform:uppercase;letter-spacing:.05em}
input,select{background:#fff;border:1px solid var(--b);color:var(--t);border-radius:8px;padding:8px}
button{background:var(--a);border:0;color:#fff;border-radius:8px;padding:8px 12px;cursor:pointer;font-weight:600}
.chips{display:flex;gap:8px;flex-wrap:wrap;margin-bottom:12px}.chip{background:var(--card);border:1px solid var(--b);
border-radius:20px;padding:6px 12px;cursor:pointer;color:var(--m)}.chip:hover{color:var(--t);border-color:var(--a)}
.w{overflow:auto;border:1px solid var(--b);border-radius:14px;background:var(--card);max-height:70vh}
table{border-collapse:separate;border-spacing:0;width:100%}th,td{padding:9px 12px;text-align:right;white-space:nowrap;border-bottom:1px solid #edf0f7}
th{position:sticky;top:0;background:#f0f3fa;color:var(--m);cursor:pointer;font-size:12px}
td:first-child,th:first-child{text-align:left}tr:hover td{background:#f5f8ff}
.g{color:var(--g)}.r{color:var(--r)}small{color:var(--m)}
.bar{display:inline-block;height:6px;border-radius:3px;background:var(--g);vertical-align:middle;margin-left:6px}
input,select,button{font-weight:700}
tr.top td{background:linear-gradient(90deg,#d6f5e4,#eefbf3);border-top:2px solid var(--g);border-bottom:2px solid var(--g);font-size:15px}
tr.top td:first-child{border-left:2px solid var(--g);border-radius:12px 0 0 12px}
tr.top td:last-child{border-right:2px solid var(--g);border-radius:0 12px 12px 0}
tr.top:hover td{background:#c8f0da}
.tag{background:var(--g);color:#fff;border-radius:10px;padding:2px 8px;font-size:10px;margin-left:6px;box-shadow:0 0 10px rgba(15,157,88,.6)}
td:first-child,th:first-child{position:sticky;left:0;z-index:1}td:first-child{background:var(--card)}th:first-child{z-index:3}
summary{list-style:none}summary::-webkit-details-marker{display:none}
@media(max-width:600px){body{padding:12px}th,td{padding:8px 7px;font-size:12px}.nm{display:none}h1{font-size:22px}tr.top td{font-size:13px}}
a.lk{text-decoration:none}
.rf{display:inline-block;background:var(--a);color:#fff;border-radius:20px;padding:7px 14px;text-decoration:none;margin-bottom:12px;font-size:12px}
</style>
<h1>📈 NSE + BSE Screener</h1><div class=sub id=sub></div><button class=rf id=rf onclick="RF()">↻ Refresh now</button><div class=sub id=dg hidden style="font-size:11px"></div>
<div class=chips>
<span class=chip onclick="P({d:0,w:0,m:0,q:0})">🚀 Up in all timeframes</span>
<span class=chip onclick="P({d:0,vr:2})">🔊 Volume shockers</span>
<span class=chip onclick="P({w:5,m:10})">⚡ Strong momentum</span>
<span class=chip onclick="P({q:20,m:5})">🏆 Quarterly leaders</span>
<span class=chip onclick="P({w:3,m:8,q:15,sort:'q'})">🔥 High Growth Spotlight</span>
<span class=chip onclick="P({gd:10,sort:'gd'})">📈 Gaining Stocks (10+ days)</span>
<span class=chip onclick="P({ul:1,sort:'d'})">🔒 Upper Lock Today</span>
<span class=chip onclick="P({gu:4,p:20,sort:'gu'})">🌙 BTST Gap-Up Chance</span>
<span class=chip onclick="P({sc:4,p:20,v:100000,vr:1,sort:'sc'})">🌙 BTST Calls</span>
<span class=chip onclick="P({})">✖ Reset</span></div>
<div class=sub id=bt style="font-size:12px"></div>
<div class=sub style="font-size:12px">Gaining stock = days in a row the close stayed above its 10-day average (a steady climb with no real dip), with the gain over that time. Upper lock = up 5%+ today and trading at the day high (LOCKED when it sits at a 5, 10 or 20% limit). Rule-based screens, not advice.</div>
<details id=fd open><summary class=chip style="display:inline-block;margin-bottom:10px">⚙ Filters</summary><div class=f>
<label>Search<input id=q placeholder="symbol / name"></label>
<label>Exchange<select id=e><option value="">All</option><option>NSE</option><option>BSE</option></select></label>
<label>Min price ₹<input id=p type=number></label><label>Min volume<input id=v type=number></label>
<label>Vol / 20d avg ≥<input id=vr type=number step=.1></label>
<label>1D change % ≥<input id=d type=number step=.1></label>
<label>Gap-up chance ≥ (0-5)<input id=gu type=number></label>
<label>Gaining days ≥<input id=gd type=number></label>
<label>Upper lock (1 near, 2 locked)<input id=ul type=number></label>
<label>BTST score ≥<input id=sc type=number></label>
<label>Weekly % ≥<input id=w type=number step=.1></label>
<label>Monthly % ≥<input id=m type=number step=.1></label>
<label>Quarterly % ≥<input id=q3 type=number step=.1></label>
<label>Sort by<select id=s><option value=d>1D %</option><option value=w>Weekly %</option><option value=m>Monthly %</option>
<option value=q>Quarterly %</option><option value=gu>Gap-up chance</option><option value=gd>Gaining days</option><option value=ul>Upper lock</option><option value=sc>BTST score</option><option value=v>Volume</option><option value=vr>Vol ratio</option><option value=p>Price</option></select></label>
<label>&nbsp;<button onclick="R()">Apply</button></label></div></details>
<div class=w><table><thead><tr><th>Stock<th>Price<th>1D %<th>Volume<th>Weekly %<th>Monthly %<th>Quarterly %<th>BTST ★<th>Gap-up chance<th>Gaining stock<th>Upper lock today</tr></thead>
<tbody id=t></tbody></table></div>
<script>
let D=__DATA__,G="__TS__",ST=null;let key="d";
const $=i=>document.getElementById(i),n=i=>$(i).value===""?null:+$(i).value;
const H=x=>x.w>=3&&x.m>=8&&x.q>=15;const c=x=>x==null?"<small>–</small>":`<span class="${x>=0?'g':'r'}">${x>0?'+':''}${x}%</span>`;
function P(o){["d","w","m","q3","vr","p","v","sc","gu","gd","ul"].forEach(i=>$(i).value="");$("s").value=o.sort||"d";
 for(const k in o)if(k!="sort")$(k=="q"?"q3":k).value=o[k];R()}
function R(){const q=$("q").value.toLowerCase(),e=$("e").value,f={p:n("p"),v:n("v"),vr:n("vr"),d:n("d"),w:n("w"),m:n("m"),q:n("q3"),sc:n("sc"),gu:n("gu"),gd:n("gd"),ul:n("ul")};
 key=$("s").value;
 let r=D.filter(x=>(!q||(x.s+x.n).toLowerCase().includes(q))&&(!e||x.e==e)&&
  Object.entries(f).every(([k,v])=>v==null||(x[k]!=null&&x[k]>=v)));
 r.sort((a,b)=>(b[key]??-1e9)-(a[key]??-1e9));
 $("sub").textContent=`${MO()?"🟢 LIVE · auto-refresh":"⚪ Market closed"} · ${r.length} of ${D.length} stocks match · updated ${T(G)} · v20`;
 $("t").innerHTML=r.slice(0,500).map((x,i)=>`<tr class="${i<15?'top':''}"><td><b class="${x.d>=0?'g':'r'}">${x.s}</b>${i<15?'<span class=tag>#'+(i+1)+'</span>':''} <small>${x.e}${x.lv?" ● LIVE":" · EOD "+x.dd}</small><small class=nm> · ${x.n.slice(0,26)}</small>
 <td>₹${x.p.toLocaleString("en-IN")}<td>${c(x.d)}<td>${x.v==null?"<small>–</small>":x.v.toLocaleString("en-IN")}
 <td>${c(x.w)}<td>${c(x.m)}<td>${c(x.q)}<span class=bar style="width:${Math.min(Math.max(x.q||0,0),60)}px"></span><td>${"★".repeat(x.sc)}<small> ${x.sc}/5</small><td>${x.gu==null?"<small>–</small>":"★".repeat(x.gu)+"<small> "+x.gu+"/5"+(x.l30==null?"":" · last 30 min "+(x.l30>0?"+":"")+x.l30+"%")+"</small>"}<td>${x.gd?x.gd+" days · +"+x.gg+"%"+(x.us>=3?"<small> · "+x.us+" up-days straight</small>":""):"<small>–</small>"}<td>${x.ul==null?"<small>–</small>":x.ul==2?"🔒 LOCKED":x.ul==1?"⬆ near lock":"<small>–</small>"}`).join("")}
document.querySelectorAll("th").forEach((h,i)=>h.onclick=()=>{const k=[0,"p","d","v","w","m","q","sc","gu","gd","ul"][i];if(k){$("s").value=k;R()}});
P({d:0,w:0,m:0,q:0});
if(innerWidth<700)$("fd").open=false;
const GH=location.hostname.endsWith("github.io")?"https://github.com/"+location.hostname.split(".")[0]+"/"+location.pathname.split("/")[1]:"https://github.com/anas-3dot/stock";const API=GH.replace("https://github.com/","https://api.github.com/repos/");
async function RF(){const b=$("rf");let tk=localStorage.getItem("ghtk");
 if(!tk){tk=(prompt("One-time setup: paste your GitHub token (Actions: read and write, only for this repo). Create it at github.com/settings/personal-access-tokens/new")||"").trim();if(!tk)return;localStorage.setItem("ghtk",tk)}
 b.textContent="⏳ Starting...";
 try{const r=await fetch(API+"/actions/workflows/refresh.yml/dispatches",{method:"POST",headers:{Authorization:"Bearer "+tk,Accept:"application/vnd.github+json"},body:JSON.stringify({ref:"main"})});
  if(r.status==204){b.textContent="✅ Refresh started. New prices in about 3-5 minutes";let k=0;const iv=setInterval(()=>{L();if(++k>24){clearInterval(iv);b.textContent="↻ Refresh now"}},15000)}
  else{if([401,403,404].includes(r.status))localStorage.removeItem("ghtk");b.textContent="❌ GitHub said "+r.status+". Tap to try again";}}
 catch(e){b.textContent="❌ Could not reach GitHub. Tap to try again"}}
function T(g){const m=/^(.*?) (\\d\\d):(\\d\\d) IST/.exec(g||"");if(!m)return g;let h=+m[2];const p=h>=12?"PM":"AM";h=h%12||12;return m[1]+" "+h+":"+m[3]+" "+p+" IST"}
$("sub").onclick=()=>{$("dg").hidden=!$("dg").hidden};
function MO(){const t=new Date(Date.now()+(new Date().getTimezoneOffset()+330)*60000),m=t.getHours()*60+t.getMinutes();return t.getDay()>0&&t.getDay()<6&&m>=555&&m<=930}
async function L(){try{const r=await fetch("data.json?t="+Date.now(),{cache:"no-store"});const j=await r.json();D=j.rows;G=j.ts;ST=j.st||null;$("bt").textContent=j.bt&&j.bt.n?("📊 Reality check, last 3 months: stocks with these same closing signals (up 3%+, closing near the day high, volume 2x+, breakout) appeared "+j.bt.n+" times. "+j.bt.g5+"% opened 5%+ higher next day, "+j.bt.g3+"% opened 3%+ higher, "+j.bt.up+"% opened higher at all. Nobody can predict a gap for sure: use this as a shortlist, not a promise."):"";$("dg").textContent=j.diag?"Data check: "+Object.entries(j.diag).map(([k,v])=>k+" = "+v).join(" | "):"";R()}catch(e){}}
setInterval(L,60000);document.addEventListener("visibilitychange",()=>{if(!document.hidden)L()});L();
if("serviceWorker" in navigator)navigator.serviceWorker.register("sw.js");
</script>"""

ICONS = {"icon-192.png": "iVBORw0KGgoAAAANSUhEUgAAAMAAAADAAgMAAAAvsoSUAAAADFBMVEX////W3fdifOI7W9vGSPL6AAAC3UlEQVR42u2Yr3LbQBDGP8mpm46JQUBZAgpc1FfQAxR4pqCkILgFzhvYL1FWYJopaGlJnUfwAxioLNMxCPDUTmzdBpx0f6S70x7tnJBH9k/3fbt7qz1nhLgrRwISkIAEJCABCUhAAv4r4Pile49CV4EXn1u3gsABQBsJAjspwkKCwLrRna3UvaDpB2X0PS9Kd+rTPjYP4i42cdHATxZQOPwHgavYWrqIBV7FArk2MeZF6dc0Ehj+uJ1G7QciolsAwJxVfACAD7F7+hALbOyk5/wqYpoW8mdqy2V9R0sxkM9lS9rHdj7pOeMDbc99HurMZoK7Qv08vqR9bLvfxgLLtqQe0001D07MFZrHnXEl7WPfcVsO8PSx49mQ5CjvBWb6fVNHaBR4A1XG1xUAnFtA7vL5z/J80ROlLUA3pudPPVt0YShYNG3j0u9ByPxrz/nJAjqSngClSagWPvZ7uAcAfDM8Z+HElQCaOG0B4DoDMPWbrlvcTHkmWhhtqWO6qp8zauCcqETunzV2ap/U8Ijo0QhSJ0qbRumNzvPwb+lPnOrSI6LSepO4JQlj70rPqzBgvD1mjecgYIgdVbDq2m16CQATmbujexhwWPgtnV+7PLckVQCQ61mv67kF7KRsbb3jueVhI2UPi8B40k3b3Jg/LykoqWqqSGmahyUdAWAIaE1FWFKpVKx9nu0Vlmr7TuqpG8EVhI68KDyeLdMHQ8Xa49mSdDIiP/F5Rnv6f1fLK9yeLUmFqWIN4GUYqMwmSQe3Z9PDvkmbHCiLusD9Hko7kGu9mmeFpdo1AIC3ejX3ClafJyL6unKtoCeBx3MAecU/Wt775nkf8AAAb/oPN3baVr2juPIgBiwLWtLRV/8+4AQAryOArZ0276U8/Lkyh03mEX8Y85/AuJ5b2MCZ52ToTdyBlTY7cYy0GZLyglF5Vi2Vri4UagLiO+f3/Weg9IdUAhKQgAQkIAEJSEDc9Qx9+FOdN78vugAAAABJRU5ErkJggg==", "icon-512.png": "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"}
SW = ('const C="scr-v1";self.addEventListener("install",e=>self.skipWaiting());'
      'self.addEventListener("activate",e=>e.waitUntil(clients.claim()));'
      'self.addEventListener("fetch",e=>{if(e.request.method!=="GET")return;'
      'e.respondWith(fetch(e.request).then(r=>{const c=r.clone();caches.open(C).then(x=>x.put(e.request,c));return r})'
      '.catch(()=>caches.match(e.request)))});')

def write_app_files():
    import base64
    for n, b in ICONS.items(): open(n, "wb").write(base64.b64decode(b))
    open("sw.js", "w").write(SW)
    json.dump({"name": "Market Screener", "short_name": "Screener", "start_url": "./", "scope": "./",
               "display": "standalone", "background_color": "#ffffff", "theme_color": "#3b5bdb",
               "icons": [{"src": n, "sizes": n.split("-")[1][:-4] + "x" + n.split("-")[1][:-4], "type": "image/png"} for n in ICONS]},
              open("manifest.json", "w"))

# ---------------- BTST gap-up chance: closing-time signals that a stock may open 5%+ higher tomorrow ----------------
SNAP = f"{CACHE}/snap.json"

def snap_apply(rows):
    """Scores the closing signals (0-5) on the latest trading session. On weekends and holidays that is the last market day (e.g. Friday)."""
    n = dt.datetime.now(IST); today = n.date().isoformat(); mins = n.hour * 60 + n.minute
    latest = max((r.get("dk") or "" for r in rows), default="")
    sn = json.load(open(SNAP)) if os.path.exists(SNAP) else {}
    if sn.get("date") != latest: sn = {"date": latest, "p": {}}
    if latest == today and 890 <= mins <= 910 and not sn["p"]: sn["p"] = {r["g"]: r["p"] for r in rows if r["lv"]}      # the 3:00 PM prices
    json.dump(sn, open(SNAP, "w"))
    for r in rows:
        if not (r["lv"] or r.get("dk") == latest): r["gu"] = r["l30"] = r["ul"] = None; continue                      # needs the latest session's data
        dd_, cp_ = r["d"] or 0, r["cp"] or 0                # upper lock: up 5%+ and sitting at the day high
        r["ul"] = 2 if cp_ >= 100 and any(abs(dd_ - bnd) <= 0.35 for bnd in (5, 10, 20)) else (1 if dd_ >= 5 and cp_ >= 95 else 0)
        b = sn["p"].get(r["g"]); r["l30"] = round((r["p"] / b - 1) * 100, 2) if b and (latest != today or mins > 905) else None
        r["gu"] = int(sum([(r["d"] or 0) >= 3, (r["cp"] or 0) >= 90, (r["vr"] or 0) >= 2, bool(r["hb"]),
                           (r["l30"] >= 0.3) if r["l30"] is not None else (r["cp"] or 0) >= 98]))

def gap_backtest(h):
    """How often did stocks with the same closing signals open 5%+ higher the next day (last ~3 months)?"""
    x = h.sort_values(["ex", "code", "date"]).copy()
    for c in ("prev", "open", "high", "low", "close", "vol"): x[c] = pd.to_numeric(x[c], errors="coerce")
    g = x.groupby(["ex", "code"], sort=False); rng = x["high"] - x["low"]
    x["d1"] = (x["close"] / x["prev"] - 1) * 100
    x["cp"] = np.where(rng > 0, (x["close"] - x["low"]) / rng, 0.5) * 100
    x["vr"] = x["vol"] / g["vol"].transform(lambda s: s.shift(1).rolling(20, min_periods=10).mean())
    x["hb"] = x["close"] > g["high"].transform(lambda s: s.shift(1).rolling(20, min_periods=10).max())
    x["no"], x["np_"] = g["open"].shift(-1), g["prev"].shift(-1)
    s = x[(x["d1"] >= 3) & (x["cp"] >= 90) & (x["vr"] >= 2) & x["hb"] & (x["close"] >= 20) & (x["vol"] >= 1e5) & (x["no"] > 0) & (x["np_"] > 0)]
    if len(s) < 5: return None
    gap = (s["no"] / s["np_"] - 1) * 100
    return {"n": int(len(s)), "g5": round(float((gap >= 5).mean() * 100), 1), "g3": round(float((gap >= 3).mean() * 100), 1), "up": round(float((gap > 0).mean() * 100), 1)}

if __name__ == "__main__":
    s = requests.Session(); s.headers.update(UA)
    uni = nse_equity_list(s); h = update_history(s, uni)
    live = td = None
    try: live, td = nse_live(s); DIAG["NSE live"] = f"ok, {len(live)} stocks"
    except Exception as e: print("NSE live feed failed:", e); DIAG["NSE live"] = f"FAILED ({str(e)[:90]})"
    DIAG["official data up to"] = h["date"].max() if not h.empty else "none"
    if ERR >= 4: DIAG["NSE/BSE files"] = "blocked or not responding"
    if h.empty and live is None: sys.exit("No NSE/BSE data could be downloaded (the exchange may be blocking this server). Nothing published.")
    names = pd.read_csv(NF, dtype=str) if os.path.exists(NF) else pd.DataFrame(columns=["ex", "code", "name"])
    if not h.empty and time.time() - T0 < 120:
        try: live = tv_fill(h, live)
        except Exception as e: print("TradingView failed:", e); DIAG["TradingView"] = f"FAILED ({str(e)[:70]})"
        for lab, fn, bud, mx in (("Google", g_one, 25, 400),):
            try: live = quote_fill(h, live, fn, lab, bud, mx)
            except Exception as e: print(lab, "step failed:", e); DIAG[lab] = f"failed ({str(e)[:60]})"
    rows = build(h, uni, names, live, td)
    BT = None
    try: snap_apply(rows)
    except Exception as e: print("closing-signal step failed:", e)
    try:
        BF = f"{CACHE}/bt.json"; bd = h["date"].max() if not h.empty else ""
        if os.path.exists(BF) and json.load(open(BF)).get("d") == bd: BT = json.load(open(BF))["bt"]
        elif not h.empty and time.time() - T0 < 100: BT = gap_backtest(h); json.dump({"d": bd, "bt": BT}, open(BF, "w"))
    except Exception as e: print("backtest failed:", e)
    if not rows: sys.exit("No stocks could be built from the data. Nothing published.")
    TS = dt.datetime.now(IST).strftime("%d %b %Y %H:%M IST")
    st = {"nse": sum(r["lv"] == 1 for r in rows), "g": sum(r["lv"] == 2 for r in rows), "t": sum(r["lv"] == 3 for r in rows), "eod": sum(r["lv"] == 0 for r in rows)}
    json.dump({"ts": TS, "epoch": int(time.time()), "st": st, "diag": DIAG, "bt": BT, "rows": rows}, open("data.json", "w"))
    open("index.html", "w", encoding="utf-8").write(HTML.replace("__DATA__", json.dumps(rows)).replace("__TS__", TS))
    write_app_files()
    print(f"Done: {len(rows)} stocks (NSE live {st['nse']}, TradingView {st['t']}, Google {st['g']}, end-of-day only {st['eod']}) {DIAG} -> index.html")
    if not os.getenv("CI"): webbrowser.open("index.html")
