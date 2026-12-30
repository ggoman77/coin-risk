#!/usr/bin/env python3
"""코인 시장 위험도 수집기. 표준 라이브러리만 사용, API 키 없음, 매매 기능 없음.
깃허브:   python3 collect.py          -> 옆의 data.json 을 읽고 새 값을 더해 저장
예약 작업: python3 collect.py --prev prev.json --hist hist.json --etf etf.json --pmi pmi.json --out out.json
값을 못 가져오면 v 를 null 로 둔다. 추측하지 않는다.
"""
import argparse, csv, io, json, os, re, statistics, time, urllib.request, zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

UTC = timezone.utc
# 지표별 (값 -> 위험 점수 0~100) 기준점. 사이는 직선으로 잇는다.
CURVE = {
    "z":     [(-0.5, 0), (0, 10), (1, 40), (2, 70), (2.5, 85), (3.5, 100)],
    "rp":    [(0.8, 0), (1, 10), (1.5, 40), (2, 70), (2.4, 85), (3, 100)],
    "ma":    [(-30, 0), (0, 30), (20, 60), (40, 85), (60, 100)],
    "w200":  [(0.6, 0), (1, 15), (1.5, 40), (2, 65), (2.4, 82), (3.5, 100)],
    "fng":   [(0, 0), (100, 100)],
    "fund":  [(-0.01, 0), (0, 15), (0.01, 40), (0.03, 70), (0.05, 85), (0.1, 100)],
    "oi":    [(-20, 0), (0, 35), (10, 60), (20, 80), (35, 100)],
    "ls":    [(0.7, 0), (1, 15), (1.5, 35), (2, 60), (2.5, 80), (3.5, 100)],
    "etf":   [(-3000, 0), (-1000, 15), (0, 40), (1000, 60), (2500, 85), (4000, 100)],
    "stb":   [(-5, 0), (0, 35), (2, 50), (5, 80), (8, 100)],
    "dom":   [(35, 100), (40, 92), (45, 80), (50, 65), (55, 45), (60, 20), (65, 0)],
    "alt":   [(0, 0), (25, 25), (50, 55), (75, 85), (100, 100)],
    "kimp":  [(-2, 0), (0, 15), (2, 35), (5, 65), (8, 85), (12, 100)],
    "kvol":  [(1, 5), (2, 25), (4, 60), (10, 85), (20, 100)],
}
WEIGHT = {"z": 10, "rp": 6, "ma": 7, "w200": 8, "fng": 14, "fund": 8, "oi": 5, "ls": 5,
          "etf": 8, "stb": 6, "dom": 5, "alt": 9, "kimp": 4, "kvol": 5}
MIN_COVER = 60  # 확인된 지표의 비중 합이 이보다 작으면 점수를 내지 않는다


def risk(key, v):
    if v is None:
        return None
    pts = CURVE[key]
    if v <= pts[0][0]:
        return pts[0][1]
    for (x0, y0), (x1, y1) in zip(pts, pts[1:]):
        if v <= x1:
            return round(y0 + (y1 - y0) * (v - x0) / (x1 - x0), 1)
    return pts[-1][1]


def total(s, keys=None):
    ks = [k for k in WEIGHT if s.get(k) is not None and (keys is None or k in keys)]
    w = sum(WEIGHT[k] for k in ks)
    if w < MIN_COVER:
        return None, len(ks)
    return round(sum(s[k] * WEIGHT[k] for k in ks) / w), len(ks)


def raw(url, tries=3):
    for i in range(tries):
        try:
            r = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            return urllib.request.urlopen(r, timeout=40).read()
        except Exception as e:
            if getattr(e, "code", 0) == 404 or i == tries - 1:
                raise
            time.sleep(20 if getattr(e, "code", 0) == 429 else 3)


def js(url):
    return json.loads(raw(url))


ERR = {}


def safe(name, fn):
    try:
        return fn()
    except Exception as e:
        ERR[name] = f"{type(e).__name__}: {e}"[:160]
        return None


def day(dt):
    return dt.strftime("%Y-%m-%d")


# ---------- 원천 데이터 ----------
def onchain():
    url = ("https://community-api.coinmetrics.io/v4/timeseries/asset-metrics?assets=btc"
           "&metrics=CapMrktCurUSD,CapMVRVCur,SplyCur&frequency=1d&start_time=2010-07-18&page_size=10000")
    rows = []
    while url:
        d = js(url)
        rows += d["data"]
        url = d.get("next_page_url")
    rows = sorted((r for r in rows if r.get("CapMrktCurUSD") and r.get("CapMVRVCur") and r.get("SplyCur")),
                  key=lambda r: r["time"])
    out, n, s1, s2 = {}, 0, 0.0, 0.0
    for r in rows:
        c = float(r["CapMrktCurUSD"]) / 1e9
        n, s1, s2 = n + 1, s1 + c, s2 + c * c
        sd = max(s2 / n - (s1 / n) ** 2, 0) ** 0.5
        rc = c / float(r["CapMVRVCur"])
        out[r["time"][:10]] = {"z": (c - rc) / sd if sd else None, "real": rc * 1e9 / float(r["SplyCur"])}
    return out


def closes():
    """바이낸스 현물 BTC 일봉. 마지막 항목은 진행 중인 봉(현재가)."""
    k = js("https://data-api.binance.vision/api/v3/klines?symbol=BTCUSDT&interval=1d&limit=1000")
    return {day(datetime.fromtimestamp(x[0] / 1000, UTC)): float(x[4]) for x in k}


def weekly():
    """바이낸스 현물 BTC 주봉 종가. 마지막은 진행 중인 주(현재가)."""
    k = js("https://data-api.binance.vision/api/v3/klines?symbol=BTCUSDT&interval=1w&limit=200")
    return [float(x[4]) for x in k]


def ethbtc():
    k = js("https://data-api.binance.vision/api/v3/klines?symbol=ETHBTC&interval=1d&limit=31")
    a, b = float(k[0][4]), float(k[-1][4])
    return {"v": round(b, 5), "chg": round((b / a - 1) * 100, 1)}


NOT_ALT = re.compile(r"wrapped|staked|bridged|restak|heloc|gold|treasury|liquidity|fund|yield|euro|eurcv|\beth?tbl\b", re.I)


def altseason():
    """시총 상위 50개 알트 중 최근 30일 동안 오르면서 비트보다 더 오른 비율(%)."""
    m = js("https://api.coingecko.com/api/v3/coins/markets?vs_currency=usd&order=market_cap_desc"
           "&per_page=150&page=1&price_change_percentage=30d")
    f = "price_change_percentage_30d_in_currency"
    btc = next(x[f] for x in m if x["id"] == "bitcoin")
    alts = []
    for x in m:
        c, p = x.get(f), x.get("current_price")
        if x["id"] == "bitcoin" or c is None or not p or NOT_ALT.search(x["id"] + " " + x["name"]):
            continue
        if abs(c) < 1 and 0.9 < p < 1.3 or re.search(r"usd|eur", x["symbol"], re.I):  # 스테이블코인류
            continue
        alts.append(c)
    if len(alts) < 50:
        raise RuntimeError(f"알트 {len(alts)}개뿐")
    alts = alts[:50]
    return {"v": round(sum(c > max(btc, 0) for c in alts) / 50 * 100), "beat": sum(c > btc for c in alts)}


# ---------- 거시 환경 (점수에 넣지 않음) ----------
# 이름: (비교 일수, 며칠까지 늦어도 되는지, % 변화인지, 순풍 기준, 역풍 기준)
MACRO = {"ff": (90, 7, False, -0.01, 0.01), "t10": (30, 7, False, -0.2, 0.2),
         "usd": (30, 7, True, -1.5, 1.5), "oil": (30, 16, True, -5, 8)}


def src_ff():
    """뉴욕 연은: 연방기금 목표 금리 상단."""
    d = js("https://markets.newyorkfed.org/api/rates/unsecured/effr/last/110.json")["refRates"]
    return {x["effectiveDate"]: float(x["targetRateTo"]) for x in d if x.get("targetRateTo") is not None}


def src_t10():
    """미국 재무부: 10년물 국채 금리."""
    out, y, err = {}, datetime.now(UTC).year, None
    for yr in (y - 1, y):
        try:  # 새해 첫 며칠은 그해 파일이 비어 있거나 없을 수 있다
            t = raw("https://home.treasury.gov/resource-center/data-chart-center/interest-rates/daily-treasury-rates.csv/"
                    f"{yr}/all?type=daily_treasury_yield_curve&field_tdr_date_value={yr}&page&_format=csv", 2).decode()
            for r in csv.DictReader(io.StringIO(t)):
                if r.get("10 Yr"):
                    out[day(datetime.strptime(r["Date"], "%m/%d/%Y"))] = float(r["10 Yr"])
        except Exception as e:
            err = e
    if not out:
        raise err or RuntimeError("자료 없음")
    return out


def src_usd():
    """유럽중앙은행 고시 환율로 달러지수(DXY) 산식을 계산."""
    t = raw("https://www.ecb.europa.eu/stats/eurofxref/eurofxref-hist-90d.xml", 2).decode()
    out = {}
    for d, body in re.findall(r"<Cube time=[\"'](\d{4}-\d\d-\d\d)[\"']>(.*?)</Cube>", t, re.S):
        e = {c: float(v) for c, v in re.findall(r"currency=[\"'](\w+)[\"'] rate=[\"']([\d.]+)[\"']", body)}
        u = e["USD"]
        out[d] = (50.14348112 * u ** -0.576 * (e["JPY"] / u) ** 0.136 * (u / e["GBP"]) ** -0.119
                  * (e["CAD"] / u) ** 0.091 * (e["SEK"] / u) ** 0.042 * (e["CHF"] / u) ** 0.036)
    return out


def src_oil():
    """WTI 원유. OKX 원유 선물의 지금 시세를 쓰고, 안 되면 며칠 늦은 EIA 현물 가격을 쓴다."""
    try:
        k = js("https://www.okx.com/api/v5/market/candles?instId=CL-USDT-SWAP&bar=1Dutc&limit=60")["data"]
        ser = {day(datetime.fromtimestamp(int(x[0]) / 1000, UTC)): float(x[4]) for x in k}
        if len(ser) >= 40:
            return ser
    except Exception:
        pass
    t = raw("https://raw.githubusercontent.com/datasets/oil-prices/main/data/wti-daily.csv", 2).decode()
    return {r["Date"]: float(r["Price"]) for r in list(csv.DictReader(io.StringIO(t)))[-150:] if r["Price"]}


def war_index():
    """지정학 위험 지수(GPR, Caldara & Iacoviello). 신문 기사로 잰 전쟁·테러 위험, 1985~2019년 평균이 100."""
    import xlrd  # 깃허브에서만 쓴다
    sh = xlrd.open_workbook(file_contents=raw("https://www.matteoiacoviello.com/gpr_files/data_gpr_daily_recent.xls", 2)).sheet_by_index(0)
    h = sh.row_values(0)
    rows = [(str(x[h.index("DAY")]).split(".")[0], x[h.index("GPRD")]) for x in (sh.row_values(i) for i in range(sh.nrows - 40, sh.nrows))]
    rows = [(d, float(v)) for d, v in rows if re.fullmatch(r"\d{8}", d) and v not in ("", None)]
    d = f"{rows[-1][0][:4]}-{rows[-1][0][4:6]}-{rows[-1][0][6:]}"
    if (datetime.now(UTC).date() - datetime.strptime(d, "%Y-%m-%d").date()).days > 16:
        raise RuntimeError("지수가 오래됨 " + d)
    v = statistics.mean(x[1] for x in rows[-7:])
    m = statistics.mean(x[1] for x in rows[-37:-7])
    return {"v": round(v), "c": round((v / m - 1) * 100), "d": d, "w": "head" if v >= 130 else "tail" if v < 90 else "flat"}


def macro():
    now, out = datetime.now(UTC), {}

    def one(k):
        back, slack, pct, lo, hi = MACRO[k]
        ser = {"ff": src_ff, "t10": src_t10, "usd": src_usd, "oil": src_oil}[k]()
        v, d = last_on(ser, day(now), slack)
        if v is None:
            raise RuntimeError("최근 값 없음, 마지막 " + max(ser, default="-"))
        b, _ = last_on(ser, day(datetime.strptime(d, "%Y-%m-%d") - timedelta(days=back)), 10)
        if b is None:
            raise RuntimeError("비교할 값 없음")
        c = round((v / b - 1) * 100, 1) if pct else round(v - b, 2)
        w = "tail" if c <= lo else "head" if c >= hi else "flat"
        if k == "oil" and c <= -20:
            w = "crash"  # 폭락은 침체 신호일 수 있어 순풍으로 치지 않는다
        return {"v": round(v, 2), "c": c, "d": d, "w": w}
    for k in MACRO:
        out[k] = safe("macro_" + k, lambda: one(k)) or {"v": None}
    out["war"] = safe("war_index", war_index) or {"v": None}
    return out


# ---------- 물가와 고용 (점수에 넣지 않음) ----------
# 미국 노동통계국(BLS) 계열 번호. 물가는 계절조정 전 지수로 전년 대비를 계산한다.
BLS = {"cpi": "CUUR0000SA0", "ccpi": "CUUR0000SA0L1E", "ppi": "WPUFD4", "cppi": "WPUFD49104",
       "ur": "LNS14000000", "nfp": "CES0000000001"}


def econ():
    y = datetime.now(UTC).year
    body = json.dumps({"seriesid": list(BLS.values()), "startyear": str(y - 2), "endyear": str(y)}).encode()
    q = urllib.request.Request("https://api.bls.gov/publicAPI/v1/timeseries/data/", data=body,
                               headers={"Content-Type": "application/json", "User-Agent": "coin-risk (github.com/ggoman77/coin-risk)"})
    d = json.loads(urllib.request.urlopen(q, timeout=40).read())
    if d.get("status") != "REQUEST_SUCCEEDED":
        raise RuntimeError(str(d.get("message"))[:120])
    raw_ = {}
    for x in d["Results"]["series"]:
        t = {}
        for p in x["data"]:
            try:
                t[f"{p['year']}-{int(p['period'][1:]):02d}"] = float(p["value"])
            except ValueError:  # 발표되지 않은 달은 '-'
                pass
        raw_[x["seriesID"]] = t
    ago = lambda m, n: (lambda k: f"{k // 12}-{k % 12 + 1:02d}")(int(m[:4]) * 12 + int(m[5:]) - 1 - n)
    out = {}
    for k, sid in BLS.items():
        t = raw_[sid]
        if k in ("cpi", "ccpi", "ppi", "cppi"):
            t = {m: round((v / t[ago(m, 12)] - 1) * 100, 1) for m, v in t.items() if ago(m, 12) in t}
        elif k == "nfp":
            t = {m: round(v - t[ago(m, 1)]) for m, v in t.items() if ago(m, 1) in t}  # 천 명
        ms = sorted(t)
        if len(ms) < 2:
            raise RuntimeError(k + " 자료 부족")
        a = ms[-1]
        out[k] = {"m": a, "v": t[a], "pm": ms[-2], "p": t[ms[-2]]}
        if k in ("cpi", "ppi"):
            out[k]["h"] = [[q, t.get(q)] for q in (ago(a, i) for i in range(12, -1, -1))]
    return out


# ---------- 연준 점도표 (점수에 넣지 않음) ----------
SEP = ["2026-12-09", "2027-03-17", "2027-06-09", "2027-09-15", "2027-11-17"]  # 점도표가 나오는 회의


def dots_parse(page, d):
    """연준 원문(접근성 버전)의 점 개수 표. 앞뒤가 안 맞으면 오류를 내고 쓰지 않는다."""
    for tb in re.findall(r"<table.*?</table>", page, re.S | re.I):
        rows, years = [], None
        for tr in re.findall(r"<tr.*?</tr>", tb, re.S | re.I):
            c = [re.sub(r"\s+", " ", re.sub(r"<[^>]+>|&nbsp;|&#160;", " ", x)).strip()
                 for x in re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", tr, re.S | re.I)]
            if any(re.match(r"longer run", x, re.I) for x in c) and not rows:
                years = [x[:4] if re.match(r"20\d\d", x) else "long" for x in c if re.match(r"20\d\d|longer run", x, re.I)]
            elif years and c and re.fullmatch(r"\d\.\d{3}", c[0]) and len(c) == len(years) + 1:
                rows.append({"l": float(c[0]), "n": [int(x) if x.isdigit() else 0 for x in c[1:]]})
        if len(rows) < 8:
            continue
        rows = [x for x in rows if any(x["n"])]
        tot = [sum(x["n"][i] for x in rows) for i in range(len(years))]
        if years[0] != d[:4] or years[-1] != "long" or not all(10 <= t <= 19 for t in tot):
            raise RuntimeError(f"점도표 형식이 다름 {years} {tot}")
        med = []
        for i, t in enumerate(tot):
            v = sorted(x["l"] for x in rows for _ in range(x["n"][i]))
            med.append(round((v[(t - 1) // 2] + v[t // 2]) / 2, 4))
        return {"d": d, "y": years, "r": rows, "med": med}
    raise RuntimeError("점도표 표를 찾지 못함")


def dots(old):
    due = max(x for x in SEP if x <= day(datetime.now(UTC)))
    if old and old["d"] >= due:
        return old
    new = dots_parse(raw(f"https://www.federalreserve.gov/monetarypolicy/fomcprojtabl{due.replace('-', '')}.htm", 2)
                     .decode("utf-8", "replace"), due)
    if old:
        new["prev"] = {"d": old["d"], "y": old["y"], "med": old["med"]}
    return new


# ---------- 다음 금리 결정 확률 (점수에 넣지 않음) ----------
def odds(old):
    """예측시장 칼시의 공개 시세로 가까운 두 회의의 인상·유지·인하 확률(%)을 구한다."""
    d = js("https://api.elections.kalshi.com/trade-api/v2/events?series_ticker=KXFEDDECISION&status=open"
           "&with_nested_markets=true&limit=20")
    now, out = time.time(), []
    for e in d["events"]:
        t = datetime.fromisoformat(e["strike_date"].replace("Z", "+00:00")).timestamp()
        p, vol = {}, 0
        for m in e["markets"]:
            b, a, last = (float(m.get(k) or 0) for k in ("yes_bid_dollars", "yes_ask_dollars", "last_price_dollars"))
            p[m["ticker"].rsplit("-", 1)[1]] = (a + b) / 2 if 0 < a - b <= 0.06 else last
            vol += float(m.get("volume_fp") or 0)
        if t < now or set(p) != {"C26", "C25", "H0", "H25", "H26"} or vol < 50000 or not 0.85 < sum(p.values()) < 1.2:
            continue
        w = 100 / sum(p.values())
        out.append({"t": int(t), "up": round((p["H25"] + p["H26"]) * w), "big": round(p["H26"] * w),
                    "down": round((p["C25"] + p["C26"]) * w)})
    out = sorted(out, key=lambda x: x["t"])[:2]
    if not out:
        raise RuntimeError("쓸 수 있는 회의 없음")
    for x in out:
        x["hold"] = 100 - x["up"] - x["down"]
    h = [x for x in (old or {}).get("h", []) if x["m"] == out[0]["t"] and x["t"] > now - 9 * 86400]
    return {"t": int(now), "m": out, "h": h + [{"t": int(now), "m": out[0]["t"], "up": out[0]["up"]}]}


def macro_shared():
    """예약 작업용: 깃허브가 모아 둔 거시·물가 값을 그대로 쓴다."""
    x = js("https://raw.githubusercontent.com/ggoman77/coin-risk/main/data.json")["latest"]
    if time.time() - x["t"] > 3 * 86400 or not x.get("macro"):
        raise RuntimeError("깃허브 거시 값이 오래됨")
    return x["macro"], x.get("econ"), x.get("dots"), x.get("odds")


def key4(m, o):
    """핵심 4가지(전쟁, 금리, 유가, 달러)의 순풍·역풍. 금리는 다음 회의 확률이 60%를 넘으면 그쪽을 따른다."""
    g = lambda k: (m.get(k) or {}).get("w") if (m.get(k) or {}).get("v") is not None else None
    rate, nx = g("ff"), (o or {}).get("m")
    if nx:
        rate = "head" if nx[0]["up"] >= 60 else "tail" if nx[0]["down"] >= 60 else rate
    return {"war": g("war"), "rate": rate, "oil": g("oil"), "usd": g("usd")}


def wind(k4):
    w = [x for x in k4.values() if x]
    if len(w) < 3:
        return None
    n = w.count("tail") - w.count("head")
    return "tail" if n >= 2 else "head" if n <= -2 else "mixed"


def fng():
    d = js("https://api.alternative.me/fng/?limit=0")["data"]
    return {day(datetime.fromtimestamp(int(x["timestamp"]), UTC)): int(x["value"]) for x in d}


def funding():
    """OKX BTC 무기한 선물의 확정 펀딩비(8시간). 하루 평균, 단위 %."""
    d = js("https://www.okx.com/api/v5/public/funding-rate-history?instId=BTC-USDT-SWAP&limit=100")["data"]
    return sorted((int(x["fundingTime"]) / 1000, float(x["realizedRate"]) * 100) for x in d)


def futures(days):
    """바이낸스 공개 파일: 하루 늦게 올라온다."""
    def one(d):
        try:
            z = zipfile.ZipFile(io.BytesIO(raw(
                f"https://data.binance.vision/data/futures/um/daily/metrics/BTCUSDT/BTCUSDT-metrics-{d}.zip")))
            r = max(csv.DictReader(io.TextIOWrapper(z.open(z.namelist()[0]))), key=lambda x: x["create_time"])
            return d, {"oi": float(r["sum_open_interest"]), "usd": float(r["sum_open_interest_value"]),
                       "ls": float(r["count_long_short_ratio"])}
        except Exception:
            return d, None
    with ThreadPoolExecutor(6) as ex:
        got = {d: v for d, v in ex.map(one, days) if v}
    if not got:
        raise RuntimeError("no files")
    return got


def stable():
    d = js("https://stablecoins.llama.fi/stablecoincharts/all")
    return {day(datetime.fromtimestamp(int(x["date"]), UTC)): sum(x["totalCirculatingUSD"].values()) for x in d[-120:]}


def dominance():
    d = js("https://api.coingecko.com/api/v3/global")["data"]
    return d["market_cap_percentage"]["btc"]


def fx_now():
    t = js("https://api.coingecko.com/api/v3/simple/price?ids=tether&vs_currencies=usd,krw")["tether"]
    return t["krw"] / t["usd"]


def upbit_days():
    d = js("https://api.upbit.com/v1/candles/days?market=KRW-BTC&count=60")
    return {x["candle_date_time_utc"][:10]: x["trade_price"] for x in d}


def krw_volume():
    up = sum(x["acc_trade_price_24h"] for x in js("https://api.upbit.com/v1/ticker/all?quote_currencies=KRW"))
    bt = js("https://api.bithumb.com/public/ticker/ALL_KRW")["data"]
    bt = sum(float(v["acc_trade_value_24H"]) for k, v in bt.items() if k != "date")
    if not up or not bt:
        raise RuntimeError("empty")
    return (up + bt) / 1e12


# ---------- 특정 날짜 기준 값 ----------
def last_on(series, d, slack):
    """d 이전(당일 포함) 가장 가까운 값. slack 일보다 오래됐으면 없음."""
    if not series:
        return None, None
    base = datetime.strptime(d, "%Y-%m-%d")
    for i in range(slack + 1):
        k = day(base - timedelta(days=i))
        if series.get(k) is not None:
            return series[k], k
    return None, None


def etf_sum(rows, d):
    """최근 5거래일 합계. 마지막 날이 6일보다 오래됐거나 5일이 안 되면 없음."""
    r = sorted((x for x in rows if x["d"] <= d), key=lambda x: x["d"])[-5:]
    if len(r) < 5:
        return None, None, None
    gap = (datetime.strptime(d, "%Y-%m-%d") - datetime.strptime(r[-1]["d"], "%Y-%m-%d")).days
    return (None, None, None) if gap > 6 else (round(sum(x["v"] for x in r), 1), r[-1]["d"], r[-1]["v"])


def snapshot(S, d, etf, live):
    """d(UTC 날짜) 기준 지표. live=True 이면 실시간 전용 값도 넣는다."""
    I = {k: {"v": None} for k in WEIGHT}
    px = (S["px"] or {}).get(d)
    oc, od = last_on(S["oc"], d, 3)
    if oc and oc["z"] is not None:
        I["z"] = {"v": round(oc["z"], 2), "d": od}
        if px:
            I["rp"] = {"v": round(px / oc["real"], 2), "d": od, "x": [round(px), round(oc["real"])]}
    if px:
        ds = sorted(k for k in S["px"] if k <= d)[-120:]
        if len(ds) == 120:
            m = sum(S["px"][k] for k in ds) / 120
            I["ma"] = {"v": round((px / m - 1) * 100, 1), "d": d, "x": [round(px), round(m)]}
    if live and S["wk"] and len(S["wk"]) == 200:
        m = sum(S["wk"]) / 200
        I["w200"] = {"v": round(S["wk"][-1] / m, 2), "d": d, "x": [round(m)]}
    v, k = last_on(S["fng"], d, 1)
    if v is not None:
        I["fng"] = {"v": v, "d": k}
    if S["fund"]:
        end = (datetime.strptime(d, "%Y-%m-%d").replace(tzinfo=UTC) + timedelta(days=1)).timestamp()
        r = [x for x in S["fund"] if x[0] <= end][-3:]
        if len(r) == 3 and end - r[-1][0] < 129600:
            I["fund"] = {"v": round(sum(x[1] for x in r) / 3, 4), "d": day(datetime.fromtimestamp(r[-1][0], UTC))}
    f, k = last_on(S["fut"], d if not live else day(datetime.strptime(d, "%Y-%m-%d") - timedelta(days=1)), 2)
    if f:
        base = datetime.strptime(k, "%Y-%m-%d")
        w = [S["fut"][q]["oi"] for q in (day(base - timedelta(days=i)) for i in range(30)) if q in S["fut"]]
        if len(w) >= 25:
            I["oi"] = {"v": round((f["oi"] / statistics.mean(w) - 1) * 100, 1), "d": k, "x": [round(f["usd"] / 1e8, 1)]}
        I["ls"] = {"v": round(f["ls"], 2), "d": k}
    v, k, last = etf_sum(etf, d)
    if v is not None:
        I["etf"] = {"v": v, "d": k, "x": [last]}
    a, k = last_on(S["stb"], d, 2)
    if a:
        b, _ = last_on(S["stb"], day(datetime.strptime(k, "%Y-%m-%d") - timedelta(days=30)), 2)
        if b:
            I["stb"] = {"v": round((a / b - 1) * 100, 2), "d": k, "x": [round(a / 1e8)]}
    up, fx = (S["up"] or {}).get(d), (S["fx"] or {}).get(d) if not live else S["fxnow"]
    if up and px and fx:
        I["kimp"] = {"v": round((up / (px * fx) - 1) * 100, 2), "d": d}
    if live:
        if S["dom"]:
            I["dom"] = {"v": round(S["dom"], 1), "d": d}
        if S["alt"]:
            I["alt"] = {"v": S["alt"]["v"], "d": d, "x": [S["alt"]["beat"]]}
        if S["kvol"]:
            I["kvol"] = {"v": round(S["kvol"], 2), "d": d}
    for k in I:
        s = risk(k, I[k]["v"])
        if s is not None:
            I[k]["s"] = s
    return I


def compare(hist, now, s, hours, tol):
    """그때 저장한 지표별 점수에 지금의 비중을 적용해 비교한다(비중을 바꿔도 비교가 맞도록)."""
    t0 = now - hours * 3600
    c = [h for h in hist if abs(h["t"] - t0) <= tol * 3600 and total(h["s"])[0] is not None]
    if not c:
        return None
    h = min(c, key=lambda x: abs(x["t"] - t0))
    keys = [k for k in h["s"] if h["s"][k] is not None and s.get(k) is not None]
    a, n = total(s, keys)
    b, _ = total(h["s"], keys)
    old, m = total(h["s"])
    return {"score": old, "n": m, "t": h["t"], "delta": None if a is None or b is None else a - b, "same": n}


def alerts(prev, score):
    """기준선을 넘는 순간 한 번만 알림. 3점 이상 되돌아가면 다시 켜진다."""
    arm = dict(prev.get("arm") or {})
    old, fired = prev.get("score"), []
    old = "확인 안 됨" if old is None else old
    if score is None:
        return arm, fired
    for lv in (60, 80):
        k = f"up{lv}"
        if k not in arm:
            arm[k] = score < lv
        elif arm[k] and score >= lv:
            arm[k] = False
            fired.append(f"시장 위험 점수가 {lv}을 넘었어요 ({old} → {score})")
        elif score <= lv - 3:
            arm[k] = True
    if "dn30" not in arm:
        arm["dn30"] = score >= 30
    elif arm["dn30"] and score < 30:
        arm["dn30"] = False
        fired.append(f"시장 위험 점수가 30 아래로 내려갔어요 ({old} → {score})")
    elif score >= 33:
        arm["dn30"] = True
    return arm, fired


def etf_file(path, today):
    """etf.json: 집계가 끝난 날의 비트코인 현물 ETF 순유입(백만 달러). 확인된 값만 직접 추가한다."""
    out = {}
    for x in json.load(open(path, encoding="utf-8")):
        d, v = x["d"], float(x["v"])
        datetime.strptime(d, "%Y-%m-%d")
        if d <= today and abs(v) < 5000:
            out[d] = v
    return out


def save(path, obj):
    with open(path + ".tmp", "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(path + ".tmp", path)


def main():
    p = argparse.ArgumentParser()
    for a in ("prev", "hist", "etf", "pmi", "war", "out"):
        p.add_argument("--" + a)
    a = p.parse_args()
    here = os.path.dirname(os.path.abspath(__file__))
    load = lambda f, dflt: json.load(open(f, encoding="utf-8")) if f else dflt
    task = bool(a.out)  # 예약 작업 방식
    if task:
        prev, hist, etf_path = load(a.prev, {}), load(a.hist, []), a.etf
    else:
        data = load(os.path.join(here, "data.json"), {})
        prev, hist, etf_path = data.get("latest") or {}, data.get("history") or [], os.path.join(here, "etf.json")
    now = datetime.now(UTC)
    d, t = day(now), int(now.timestamp())
    rows = {x["d"]: x["v"] for x in prev.get("etf") or []}
    if etf_path:
        rows.update(safe("etf", lambda: etf_file(etf_path, d)) or {})
    etf = [{"d": k, "v": rows[k]} for k in sorted(rows)][-30:]
    S = {"oc": safe("onchain", onchain), "px": safe("price", closes), "wk": safe("weekly", weekly),
         "fng": safe("fng", fng), "fund": safe("funding", funding),
         "fut": safe("futures", lambda: futures([day(now - timedelta(days=i)) for i in range(1, 34)])),
         "stb": safe("stable", stable), "dom": safe("dominance", dominance), "fxnow": safe("fx", fx_now),
         "alt": safe("altseason", altseason), "up": safe("upbit", upbit_days),
         "kvol": safe("krw_volume", krw_volume), "fx": None}
    I = snapshot(S, d, etf, True)
    s = {k: x.get("s") for k, x in I.items()}
    score, n = total(s)
    if task:
        mac, eco, dot, odd = safe("macro", macro_shared) or (None,) * 4
    else:
        mac, eco, dot = macro(), safe("econ", econ), safe("dots", lambda: dots(prev.get("dots")))
        odd = safe("odds", lambda: odds(prev.get("odds")))
    mac = mac or {k: {"v": None} for k in MACRO}
    eco = eco or prev.get("econ")  # 한 달에 한 번 나오는 자료라 직전 값을 달 이름과 함께 유지
    latest = {"t": t, "score": score, "n": n, "ind": I, "etf": etf, "macro": mac, "key": key4(mac, odd), "wind": wind(key4(mac, odd)),
              "econ": eco, "odds": odd, "dots": dot or prev.get("dots"), "ethbtc": safe("ethbtc", ethbtc),
              "day": compare(hist, t, s, 24, 14), "week": compare(hist, t, s, 168, 26)}
    entry = {"t": t, "score": score, "n": n, "s": s}
    print("점수", score, "| 확인된 지표", n, "/", len(WEIGHT), "| 거시", latest["wind"])
    for k, x in {**I, **mac, **(eco or {}), "ethbtc": latest["ethbtc"]}.items():
        print(f"  {k:6} {x}")
    for k, e in ERR.items():
        print(f"::warning title=가져오지 못함::{k}: {e}")
    if n == 0:
        raise SystemExit("모든 지표를 가져오지 못해 저장하지 않음")
    if task:
        pmi, news = load(a.pmi, None) or prev.get("pmi"), load(a.war, None) or prev.get("war")
    else:  # 깃허브: 직접 확인해 저장소에 넣어 둔 값
        own = lambda f: safe(f, lambda: load(os.path.join(here, f), None))
        pmi, news = own("pmi.json"), own("war.json")
        fed = own("fed.json") if os.path.exists(os.path.join(here, "fed.json")) else None
        if fed and t - fed["t"] < 10 * 86400:  # 연준 의사록 요약은 열흘만 보여준다
            latest["fed"] = fed
    if pmi and isinstance(pmi.get("v"), (int, float)):
        latest["pmi"] = pmi
    if news and t - news["t"] < 3 * 86400:  # 사흘 지난 소식은 뺀다
        latest["war"] = news
    if task:
        latest["arm"], fired = alerts(prev, score)
        save(a.out, {"latest": latest, "entry": entry, "alerts": fired, "errors": ERR})
        print("알림", fired or "없음")
    else:
        save(os.path.join(here, "data.json"), {"latest": latest, "history": (hist + [entry])[-400:]})


if __name__ == "__main__":
    main()
