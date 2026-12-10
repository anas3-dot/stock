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

ERR, T0, BUDGET = 0, time.time(), 420      # stop quickly if blocked; max 10 min of downloads per run

def get(s, url):
    global ERR
    if ERR >= 6: return None
    try:
        r = s.get(url, timeout=(8, 25))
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
        s.get("https://www.nseindia.com", timeout=20)
        d = pd.read_csv(io.StringIO(s.get("https://nsearchives.nseindia.com/content/equities/EQUITY_L.csv", timeout=30).text))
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
    for i in range(106):
        if ERR >= 6: print("NSE/BSE is not responding (blocked?), stopping downloads"); break
        if time.time() - T0 > BUDGET: print("Download time limit reached, the rest continues in the next run"); break
        d = today - dt.timedelta(days=i)
        if d.weekday() > 4 or d.isoformat() in have or d.isoformat() in hol: continue
        a, c = nse_bhav(s, d), bse_bhav(b, d, skip)
        if a is None:
            if c is None and i >= 3: maybe.add(d.isoformat())      # looks like a market holiday
            continue
        new.append(a[COLS])
        if c is not None: new.append(c[COLS]); nm.append(c[["ex", "code", "name"]])
    if new:
        h = pd.concat([h] + new, ignore_index=True)
        h = h[h["date"].isin(sorted(h["date"].unique())[-72:])]
        h.to_csv(HF, index=False); open(OF, "w").write("\n".join(sorted(hol | maybe)))
    if nm: pd.concat([names] + nm).drop_duplicates(["ex", "code"], keep="last").to_csv(NF, index=False)
    return h

def nse_live(s):                         # NSE live feed (works only if NSE lets the server in)
    s.headers.update({"Accept": "application/json", "Referer": "https://www.nseindia.com/market-data/live-equity-market"})
    try: s.get("https://www.nseindia.com/market-data/live-equity-market", timeout=20)
    except Exception: pass
    rows, seen, td, why = [], set(), None, []
    for ix in ("NIFTY TOTAL MARKET", "NIFTY 500", "NIFTY SMALLCAP 250", "NIFTY MICROCAP 250", "NIFTY MIDCAP 150"):
        try:
            r = s.get("https://www.nseindia.com/api/equity-stockIndices", params={"index": ix}, timeout=30)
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

def mk_row(it, price, prev, hi, lo, vol, d, src):
    ex, code, sym, last_close = it
    prev = prev or last_close
    if not price or not prev or d is None: return None
    if not (0.4 < price / prev < 2.5) or not (0.7 < prev / last_close < 1.43): return None   # wrong page / parse error
    return {"date": d.isoformat(), "ex": ex, "code": code, "sym": sym, "prev": prev, "open": price, "high": hi or price,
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
            lv = {(r.ex, str(r.code)): {"G": 2}.get(r.src, 1) for r in nw.itertuples()}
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
        lr = lrow.get(code) if ex == "NSE" else None
        if mo is None and lr is not None and pd.notna(lr.pc30): mo = round(float(lr.pc30), 2)   # NSE's own 30-day change
        sc = sum([d1 >= 1.5, (vr or 0) >= 1.5, cp >= 0.8, r["close"] > hi20,
                  r["close"] > g["close"].values[l20].mean() and (w or 0) > 0])
        p, sl = float(r["close"]), round(float(r["low"]), 2)
        rows.append({"s": r["sym"], "n": nm.get((ex, str(code)), r["sym"]), "e": ex, "p": round(p, 2), "d": d1,
                     "v": int(r["vol"]) if vok else None, "vr": round(float(vr), 2) if vr else None, "w": w, "m": mo, "q": q, "sc": int(sc), "sl": sl,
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
</style>
<h1>📈 NSE + BSE Screener</h1><div class=sub id=sub></div><div class=sub id=dg hidden style="font-size:11px"></div>
<div class=chips>
<span class=chip onclick="P({d:0,w:0,m:0,q:0})">🚀 Up in all timeframes</span>
<span class=chip onclick="P({d:0,vr:2})">🔊 Volume shockers</span>
<span class=chip onclick="P({w:5,m:10})">⚡ Strong momentum</span>
<span class=chip onclick="P({q:20,m:5})">🏆 Quarterly leaders</span>
<span class=chip onclick="P({w:3,m:8,q:15,sort:'q'})">🔥 High Growth Spotlight</span>
<span class=chip onclick="P({sc:4,p:20,v:100000,vr:1,sort:'sc'})">🌙 BTST Calls</span>
<span class=chip onclick="P({})">✖ Reset</span></div>
<details id=fd open><summary class=chip style="display:inline-block;margin-bottom:10px">⚙ Filters</summary><div class=f>
<label>Search<input id=q placeholder="symbol / name"></label>
<label>Exchange<select id=e><option value="">All</option><option>NSE</option><option>BSE</option></select></label>
<label>Min price ₹<input id=p type=number></label><label>Min volume<input id=v type=number></label>
<label>Vol / 20d avg ≥<input id=vr type=number step=.1></label>
<label>1D change % ≥<input id=d type=number step=.1></label>
<label>BTST score ≥<input id=sc type=number></label>
<label>Weekly % ≥<input id=w type=number step=.1></label>
<label>Monthly % ≥<input id=m type=number step=.1></label>
<label>Quarterly % ≥<input id=q3 type=number step=.1></label>
<label>Sort by<select id=s><option value=d>1D %</option><option value=w>Weekly %</option><option value=m>Monthly %</option>
<option value=q>Quarterly %</option><option value=sc>BTST score</option><option value=v>Volume</option><option value=vr>Vol ratio</option><option value=p>Price</option></select></label>
<label>&nbsp;<button onclick="R()">Apply</button></label></div></details>
<div class=w><table><thead><tr><th>Stock<th>Price<th>1D %<th>Volume<th>Vol×<th>Weekly %<th>Monthly %<th>Quarterly %<th>BTST ★<th>SL ₹<th>Target ₹</tr></thead>
<tbody id=t></tbody></table></div>
<script>
let D=__DATA__,G="__TS__",ST=null;let key="d";
const $=i=>document.getElementById(i),n=i=>$(i).value===""?null:+$(i).value;
const H=x=>x.w>=3&&x.m>=8&&x.q>=15;const c=x=>x==null?"<small>–</small>":`<span class="${x>=0?'g':'r'}">${x>0?'+':''}${x}%</span>`;
function P(o){["d","w","m","q3","vr","p","v","sc"].forEach(i=>$(i).value="");$("s").value=o.sort||"d";
 for(const k in o)if(k!="sort")$(k=="q"?"q3":k).value=o[k];R()}
function R(){const q=$("q").value.toLowerCase(),e=$("e").value,f={p:n("p"),v:n("v"),vr:n("vr"),d:n("d"),w:n("w"),m:n("m"),q:n("q3"),sc:n("sc")};
 key=$("s").value;
 let r=D.filter(x=>(!q||(x.s+x.n).toLowerCase().includes(q))&&(!e||x.e==e)&&
  Object.entries(f).every(([k,v])=>v==null||(x[k]!=null&&x[k]>=v)));
 r.sort((a,b)=>(b[key]??-1e9)-(a[key]??-1e9));
 $("sub").textContent=`${MO()?"🟢 LIVE · auto-refresh":"⚪ Market closed"} · ${r.length} of ${D.length} stocks match · updated ${T(G)} · v16`;
 $("t").innerHTML=r.slice(0,500).map((x,i)=>`<tr class="${i<15?'top':''}"><td><b class="${x.d>=0?'g':'r'}">${x.s}</b>${i<15?'<span class=tag>#'+(i+1)+'</span>':''} <small>${x.e}${x.lv==1?" ● LIVE":x.lv==2?" ● LIVE (Google)":" · EOD "+x.dd}</small><small class=nm> · ${x.n.slice(0,26)}</small>
 <td>₹${x.p.toLocaleString("en-IN")}<td>${c(x.d)}<td>${x.v==null?"<small>–</small>":x.v.toLocaleString("en-IN")}
 <td>${x.vr??"–"}<td>${c(x.w)}<td>${c(x.m)}<td>${c(x.q)}<span class=bar style="width:${Math.min(Math.max(x.q||0,0),60)}px"></span><td>${"★".repeat(x.sc)}<small> ${x.sc}/5</small><td>${x.sl}<td>${x.tg}`).join("")}
document.querySelectorAll("th").forEach((h,i)=>h.onclick=()=>{const k=[0,"p","d","v","vr","w","m","q","sc"][i];if(k){$("s").value=k;R()}});
P({d:0,w:0,m:0,q:0});
if(innerWidth<700)$("fd").open=false;
function T(g){const m=/^(.*?) (\\d\\d):(\\d\\d) IST/.exec(g||"");if(!m)return g;let h=+m[2];const p=h>=12?"PM":"AM";h=h%12||12;return m[1]+" "+h+":"+m[3]+" "+p+" IST"}
$("sub").onclick=()=>{$("dg").hidden=!$("dg").hidden};
function MO(){const t=new Date(Date.now()+(new Date().getTimezoneOffset()+330)*60000),m=t.getHours()*60+t.getMinutes();return t.getDay()>0&&t.getDay()<6&&m>=555&&m<=930}
async function L(){try{const r=await fetch("data.json?t="+Date.now(),{cache:"no-store"});const j=await r.json();D=j.rows;G=j.ts;ST=j.st||null;$("dg").textContent=j.diag?"Data check: "+Object.entries(j.diag).map(([k,v])=>k+" = "+v).join(" | "):"";R()}catch(e){}}
setInterval(L,120000);document.addEventListener("visibilitychange",()=>{if(!document.hidden)L()});L();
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

# ---------------- Angel One SmartAPI: licensed real-time quotes for NSE + BSE (needs 4 GitHub secrets) ----------------
def totp(secret):
    import hmac, hashlib, base64, struct
    k = base64.b32decode(secret.replace(" ", "").upper() + "=" * (-len(secret.replace(" ", "")) % 8))
    hm = hmac.new(k, struct.pack(">Q", int(time.time() // 30)), hashlib.sha1).digest(); o = hm[-1] & 15
    return f"{(struct.unpack('>I', hm[o:o + 4])[0] & 0x7fffffff) % 10**6:06d}"

def angel_live(h):
    key, cid, pin, sec = (os.getenv(k) for k in ("ANGEL_API_KEY", "ANGEL_CLIENT", "ANGEL_PIN", "ANGEL_TOTP"))
    if not (key and cid and pin and sec): raise ValueError("secrets not set")
    n = dt.datetime.now(IST)
    if n.weekday() > 4 or n.hour * 60 + n.minute < 555: raise ValueError("market not open yet")
    hd = {"Content-Type": "application/json", "Accept": "application/json", "X-UserType": "USER", "X-SourceID": "WEB",
          "X-ClientLocalIP": "127.0.0.1", "X-ClientPublicIP": "127.0.0.1", "X-MACAddress": "00:00:00:00:00:00", "X-PrivateKey": key}
    base = "https://apiconnect.angelone.in/rest"
    r = requests.post(base + "/auth/angelbroking/user/v1/loginByPassword", headers=hd, timeout=30,
                      data=json.dumps({"clientcode": cid, "password": pin, "totp": totp(sec)})).json()
    if not r.get("status"): raise ValueError("login failed: " + str(r.get("message"))[:60])
    hd["Authorization"] = "Bearer " + r["data"]["jwtToken"]
    ms = requests.get("https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json", timeout=60).json()
    want = {}                                           # token -> (exchange, code, symbol)
    top = h[h["date"] == h["date"].max()] if len(h) else h
    have = {(a, str(b)) for a, b in zip(top["ex"], top["code"])}
    for x in ms:
        if x.get("exch_seg") == "NSE" and str(x.get("symbol", "")).endswith("-EQ"):
            sym = x["symbol"][:-3]
            if not have or ("NSE", sym) in have: want[x["token"]] = ("NSE", sym, sym)
        elif x.get("exch_seg") == "BSE" and ("BSE", str(x.get("token"))) in have:
            want[x["token"]] = ("BSE", str(x["token"]), str(x.get("name") or x["token"]))
    rows, toks, t0 = [], list(want), time.time()
    for i in range(0, len(toks), 50):
        if time.time() - t0 > 170: break
        part = {"NSE": [t for t in toks[i:i + 50] if want[t][0] == "NSE"], "BSE": [t for t in toks[i:i + 50] if want[t][0] == "BSE"]}
        try:
            q = requests.post(base + "/secure/angelbroking/market/v1/quote/", headers=hd, timeout=30,
                              data=json.dumps({"mode": "FULL", "exchangeTokens": {k: v for k, v in part.items() if v}})).json()
            for d in (q.get("data") or {}).get("fetched", []):
                ex, code, sym = want[str(d["symbolToken"])]
                try: day = dt.datetime.strptime(str(d.get("exchFeedTime") or d.get("exchTradeTime"))[:11], "%d-%b-%Y").date()
                except Exception:
                    try: day = dt.datetime.strptime(str(d.get("exchFeedTime"))[:11], "%d %b %Y").date()
                    except Exception: day = n.date()
                if d.get("ltp") and d.get("close"):
                    rows.append({"date": day.isoformat(), "ex": ex, "code": code, "sym": sym, "prev": float(d["close"]),
                                 "open": float(d.get("open") or 0), "high": float(d.get("high") or 0), "low": float(d.get("low") or 0),
                                 "close": float(d["ltp"]), "vol": float(d.get("tradeVolume") or 0), "pc30": None, "name": None, "src": "A"})
        except Exception: pass
        time.sleep(1.1)                                  # Angel allows about 1 quote request per second
    if len(rows) < 100: raise ValueError(f"only {len(rows)} quotes received")
    live = pd.DataFrame(rows); return live, live["date"].max()

if __name__ == "__main__":
    s = requests.Session(); s.headers.update(UA)
    uni = nse_equity_list(s); h = update_history(s, uni)
    live = td = None
    try: live, td = angel_live(h); DIAG["Angel One"] = f"ok, {len(live)} live quotes"
    except Exception as e: print("Angel One not used:", e); DIAG["Angel One"] = f"not used ({str(e)[:80]})"
    if live is None or len(live) < 500:
        try: live, td = nse_live(s); DIAG["NSE live"] = f"ok, {len(live)} stocks"
        except Exception as e: print("NSE live feed failed:", e); DIAG["NSE live"] = f"FAILED ({str(e)[:90]})"
    DIAG["official data up to"] = h["date"].max() if not h.empty else "none"
    if ERR >= 6: DIAG["NSE/BSE files"] = "blocked or not responding"
    if h.empty and live is None: sys.exit("No NSE/BSE data could be downloaded (the exchange may be blocking this server). Nothing published.")
    names = pd.read_csv(NF, dtype=str) if os.path.exists(NF) else pd.DataFrame(columns=["ex", "code", "name"])
    if not h.empty:
        for lab, fn, bud, mx in (("Google", g_one, 45, 800),):
            try: live = quote_fill(h, live, fn, lab, bud, mx)
            except Exception as e: print(lab, "step failed:", e); DIAG[lab] = f"failed ({str(e)[:60]})"
    rows = build(h, uni, names, live, td)
    if not rows: sys.exit("No stocks could be built from the data. Nothing published.")
    TS = dt.datetime.now(IST).strftime("%d %b %Y %H:%M IST")
    st = {"nse": sum(r["lv"] == 1 for r in rows), "g": sum(r["lv"] == 2 for r in rows), "eod": sum(r["lv"] == 0 for r in rows)}
    json.dump({"ts": TS, "epoch": int(time.time()), "st": st, "diag": DIAG, "rows": rows}, open("data.json", "w"))
    open("index.html", "w", encoding="utf-8").write(HTML.replace("__DATA__", json.dumps(rows)).replace("__TS__", TS))
    write_app_files()
    print(f"Done: {len(rows)} stocks (NSE live {st['nse']}, Google {st['g']}, end-of-day only {st['eod']}) {DIAG} -> index.html")
    if not os.getenv("CI"): webbrowser.open("index.html")
