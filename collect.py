#!/usr/bin/env python3
"""코인 시장 위험도 수집기. 표준 라이브러리만 사용, API 키 없음, 매매 기능 없음.
실행: python collect.py   -> data.json 을 읽고 새 값을 더해 다시 저장한다.
값을 못 가져오면 v 를 null 로 둔다. 추측하지 않는다.
"""
import csv, html, io, json, os, re, statistics, time, urllib.request, zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

UTC = timezone.utc
# 지표별 (값 -> 위험 점수 0~100) 기준점. 사이는 직선으로 잇는다.
CURVE = {
    "z":     [(-0.5, 0), (0, 10), (1, 40), (2, 70), (2.5, 85), (3.5, 100)],
    "rp":    [(0.8, 0), (1, 10), (1.5, 40), (2, 70), (2.4, 85), (3, 100)],
    "ma":    [(-30, 0), (0, 30), (20, 60), (40, 85), (60, 100)],
    "fng":   [(0, 0), (100, 100)],
    "fund":  [(-0.01, 0), (0, 15), (0.01, 40), (0.03, 70), (0.05, 85), (0.1, 100)],
    "oi":    [(-20, 0), (0, 35), (10, 60), (20, 80), (35, 100)],
    "ls":    [(0.7, 0), (1, 15), (1.5, 35), (2, 60), (2.5, 80), (3.5, 100)],
    "etf":   [(-3000, 0), (-1000, 15), (0, 40), (1000, 60), (2500, 85), (4000, 100)],
    "stb":   [(-5, 0), (0, 35), (2, 50), (5, 80), (8, 100)],
    "dom":   [(35, 100), (40, 92), (45, 80), (50, 65), (55, 45), (60, 20), (65, 0)],
    "kimp":  [(-2, 0), (0, 15), (2, 35), (5, 65), (8, 85), (12, 100)],
    "kvol":  [(1, 5), (2, 25), (4, 60), (10, 85), (20, 100)],
}
WEIGHT = {"z": 12, "rp": 8, "ma": 10, "fng": 15, "fund": 8, "oi": 6, "ls": 6,
          "etf": 9, "stb": 6, "dom": 10, "kimp": 5, "kvol": 5}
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
        if S["kvol"]:
            I["kvol"] = {"v": round(S["kvol"], 2), "d": d}
    for k in I:
        s = risk(k, I[k]["v"])
        if s is not None:
            I[k]["s"] = s
    return I


def compare(hist, now, s, hours, tol):
    t0 = now - hours * 3600
    c = [h for h in hist if h.get("score") is not None and abs(h["t"] - t0) <= tol * 3600]
    if not c:
        return None
    h = min(c, key=lambda x: abs(x["t"] - t0))
    keys = [k for k in h["s"] if h["s"][k] is not None and s.get(k) is not None]
    a, n = total(s, keys)
    b, _ = total(h["s"], keys)
    return {"score": h["score"], "n": h["n"], "t": h["t"],
            "delta": None if a is None or b is None else a - b, "same": n}


def etf_table():
    """Farside 표에서 IBIT 와 FBTC 가 모두 채워진(집계가 끝난) 날의 합계만 읽는다."""
    page = raw("https://farside.co.uk/btc/", 2).decode("utf-8", "replace")
    out, col = [], None
    for tr in re.findall(r"<tr.*?</tr>", page, re.S | re.I):
        c = [html.unescape(re.sub(r"<[^>]+>", "", x)).strip() for x in re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", tr, re.S | re.I)]
        if "IBIT" in c and "FBTC" in c:
            col = (c.index("IBIT"), c.index("FBTC"))
        if not c or not col or not re.fullmatch(r"\d{1,2} [A-Z][a-z]{2} \d{4}", c[0]) or len(c) <= max(col):
            continue

        def num(x):
            x = x.replace(",", "")
            m = re.fullmatch(r"\((\d+\.?\d*)\)|(-?\d+\.?\d*)", x)
            return None if not m else -float(m[1]) if m[1] else float(m[2])
        v = [num(c[col[0]]), num(c[col[1]]), num(c[-1])]
        if None not in v:
            out.append({"d": day(datetime.strptime(c[0], "%d %b %Y")), "v": v[2]})
    if not out:
        raise RuntimeError("표를 읽지 못함")
    return out[-15:]


def main():
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data.json")
    data = json.load(open(path, encoding="utf-8"))
    prev, hist = data.get("latest") or {}, data.get("history") or []
    now = datetime.now(UTC)
    d, t = day(now), int(now.timestamp())
    rows = {x["d"]: x["v"] for x in prev.get("etf") or []}
    for x in safe("etf", etf_table) or []:
        if x["d"] <= d and abs(x["v"]) < 5000:
            rows[x["d"]] = x["v"]
    etf = [{"d": k, "v": rows[k]} for k in sorted(rows)][-30:]
    S = {"oc": safe("onchain", onchain), "px": safe("price", closes), "fng": safe("fng", fng),
         "fund": safe("funding", funding),
         "fut": safe("futures", lambda: futures([day(now - timedelta(days=i)) for i in range(1, 34)])),
         "stb": safe("stable", stable), "dom": safe("dominance", dominance), "fxnow": safe("fx", fx_now),
         "up": safe("upbit", upbit_days), "kvol": safe("krw_volume", krw_volume), "fx": None}
    I = snapshot(S, d, etf, True)
    s = {k: x.get("s") for k, x in I.items()}
    score, n = total(s)
    print("점수", score, "| 확인된 지표", n, "/ 12")
    for k, x in I.items():
        print(f"  {k:5} {x}")
    for k, e in ERR.items():
        print(f"::warning title=가져오지 못함::{k}: {e}")
    if n == 0:
        raise SystemExit("모든 지표를 가져오지 못해 저장하지 않음")
    data = {"latest": {"t": t, "score": score, "n": n, "ind": I, "etf": etf,
                       "day": compare(hist, t, s, 24, 14), "week": compare(hist, t, s, 168, 26)},
            "history": (hist + [{"t": t, "score": score, "n": n, "s": s}])[-400:]}
    with open(path + ".tmp", "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(path + ".tmp", path)


if __name__ == "__main__":
    main()
