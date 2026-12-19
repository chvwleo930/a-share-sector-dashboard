#!/usr/bin/env python3
"""风险标记：给一组 A 股代码查 限售解禁 / 业绩预告 / 股东减持 / 股权质押 / 异动监管 / 龙虎榜。
只读公开数据（东方财富数据中心 + 同花顺 Financial-API），只做提示，不构成买卖建议。
用法：python3 risk_flags.py 600519,000001 [--date 2026-11-27]；或 --csv screen_YYYYMMDD.csv（取 code 列）。"""
import os, sys, json, time, argparse, datetime as dt
import requests

CST = dt.timezone(dt.timedelta(hours=8))
EM = requests.Session(); EM.headers["User-Agent"] = "Mozilla/5.0"
URL = "https://datacenter-web.eastmoney.com/api/data/v1/get"
NEG = {"预减", "首亏", "续亏", "略减", "增亏"}
TH = dict(unlock_days=30, unlock_ratio=1.0, unlock_cap_yi=5.0, forecast_days=100, reduce_days=60, reduce_ratio=0.5, pledge_ratio=20.0)

def em(report, flt, sort="", st="-1", size=500, pages=6):
    out = []
    for pn in range(1, pages + 1):
        p = dict(reportName=report, columns="ALL", pageSize=size, pageNumber=pn, source="WEB", client="WEB", filter=flt)
        if sort: p.update(sortColumns=sort, sortTypes=st)
        for k in range(3):
            try:
                j = EM.get(URL, params=p, timeout=15).json(); break
            except Exception:
                if k == 2: raise
                time.sleep(1 + k)
        r = j.get("result") or {}; rows = r.get("data") or []; out += rows
        if not rows or pn >= (r.get("pages") or 1): break
    return out

def chunks(xs, n=50):
    for i in range(0, len(xs), n): yield xs[i:i + n]

def inlist(codes): return "(SECURITY_CODE in (" + ",".join('"%s"' % c for c in codes) + "))"
def f(x):
    try: return float(x)
    except Exception: return None
def d10(s): return (s or "")[:10]

def unlock(codes, today):
    end = today + dt.timedelta(days=TH["unlock_days"]); out = {}
    for ch in chunks(codes):
        for r in em("RPT_LIFT_STAGE", inlist(ch) + f"(FREE_DATE>='{today}')(FREE_DATE<='{end}')", "FREE_DATE", "1"):
            ratio = (f(r.get("FREE_RATIO")) or 0) * 100; cap = (f(r.get("LIFT_MARKET_CAP")) or 0) / 1e4
            if ratio >= TH["unlock_ratio"] or cap >= TH["unlock_cap_yi"]:
                out.setdefault(r["SECURITY_CODE"], []).append(dict(date=d10(r.get("FREE_DATE")), cap_yi=round(cap, 1), ratio_pct=round(ratio, 2), kind=r.get("FREE_SHARES_TYPE")))
    return out

def forecast(codes, today):
    since = today - dt.timedelta(days=TH["forecast_days"]); best = {}
    for ch in chunks(codes):
        for r in em("RPT_PUBLIC_OP_NEWPREDICT", inlist(ch) + f"(NOTICE_DATE>='{since}')", "NOTICE_DATE", "-1"):
            item = r.get("PREDICT_FINANCE") or ""
            if "净利润" not in item: continue
            rank = (d10(r.get("REPORT_DATE")), d10(r.get("NOTICE_DATE")), 1 if item.startswith("归属") else 0)
            if r["SECURITY_CODE"] not in best or rank > best[r["SECURITY_CODE"]][0]:
                best[r["SECURITY_CODE"]] = (rank, dict(type=r.get("PREDICT_TYPE"), item=item, period=d10(r.get("REPORT_DATE")), notice=d10(r.get("NOTICE_DATE")),
                                                       lo=f(r.get("ADD_AMP_LOWER")), hi=f(r.get("ADD_AMP_UPPER")), negative=(r.get("PREDICT_TYPE") in NEG)))
    return {c: v[1] for c, v in best.items()}

def reduce_(codes, today):
    since = today - dt.timedelta(days=TH["reduce_days"]); agg = {}
    for ch in chunks(codes):
        for r in em("RPT_SHARE_HOLDER_INCREASE", inlist(ch) + f"(NOTICE_DATE>='{since}')(DIRECTION=\"减持\")", "NOTICE_DATE", "-1"):
            a = agg.setdefault(r["SECURITY_CODE"], dict(ratio_pct=0.0, n=0, last=d10(r.get("NOTICE_DATE")), holders=[]))
            a["ratio_pct"] += abs(f(r.get("CHANGE_FREE_RATIO")) or 0); a["n"] += 1
            h = (r.get("HOLDER_NAME") or "")[:14]
            if h and h not in a["holders"] and len(a["holders"]) < 2: a["holders"].append(h)
    return {c: dict(a, ratio_pct=round(a["ratio_pct"], 2)) for c, a in agg.items() if a["ratio_pct"] >= TH["reduce_ratio"]}

def pledge(codes):
    last = em("RPT_CSDC_LIST", "", "TRADE_DATE", "-1", size=1, pages=1)
    if not last: return {}, None
    day = d10(last[0]["TRADE_DATE"]); out = {}
    for ch in chunks(codes):
        for r in em("RPT_CSDC_LIST", inlist(ch) + f"(TRADE_DATE='{day}')"):
            p = f(r.get("PLEDGE_RATIO")) or 0
            if p >= TH["pledge_ratio"]: out[r["SECURITY_CODE"]] = dict(ratio_pct=round(p, 1))
    return out, day

def ths(path, **p):
    key = os.environ.get("HITHINK_FINANCE_API_KEY")
    if not key: raise RuntimeError("no HITHINK_FINANCE_API_KEY")
    for k in range(3):
        try:
            j = requests.get("https://fuyao.aicubes.cn/api" + path, params=p, headers={"X-api-key": key}, timeout=30).json()
            if j.get("code") != 0: raise RuntimeError(f"{path} code={j.get('code')} {j.get('message')}")
            return j["data"]
        except Exception:
            if k == 2: raise
            time.sleep(1.5 * (k + 1))

def monitor(codes):
    out = {}; page = 1; cs = set(codes)
    while page <= 10:
        d = ths("/a-share/special-data/abnormal-monitor-list", state="current", page=page, size=30)
        for x in d.get("item") or []:
            c = (x.get("thscode") or "")[:6]
            if c in cs: out[c] = dict(label=x.get("monitor_label"), start=dt.datetime.fromtimestamp(x["start_date_ms"] / 1000, CST).strftime("%m-%d") if x.get("start_date_ms") else None)
        if not (d.get("pagination") or {}).get("has_next"): break
        page += 1; time.sleep(0.3)
    return out

def dragon(codes, day):
    d = ths("/a-share/special-data/dragon-tiger-list", board_type="all", date=day); cs = set(codes); out = {}
    for x in d.get("stock_items") or []:
        c = (x.get("ticker") or x.get("thscode") or "")[:6]
        if c in cs: out[c] = dict(net_yi=round((f(x.get("net_value")) or 0) / 1e8, 2), org_net_yi=round((f(x.get("org_net_value")) or 0) / 1e8, 2))
    return out, d.get("trade_date")

def text(code, name, fl):
    t = []
    for u in fl.get("unlock", []): t.append(f"{u['date'][5:]} 解禁 {u['cap_yi']} 亿（占流通 {u['ratio_pct']}%）")
    fc = fl.get("forecast")
    if fc and fc["negative"]:
        rng = "" if fc["lo"] is None else f" {fc['lo']:+.0f}%~{fc['hi']:+.0f}%" if fc["hi"] is not None else f" {fc['lo']:+.0f}%"
        t.append(f"业绩{fc['type']}{rng}（{fc['period'][:7]} 期，{fc['notice'][5:]} 公告）")
    rd = fl.get("reduce")
    if rd: t.append(f"近 {TH['reduce_days']} 天股东减持合计占流通 {rd['ratio_pct']}%（{rd['n']} 笔）")
    pl = fl.get("pledge")
    if pl: t.append(f"质押比例 {pl['ratio_pct']}%")
    mo = fl.get("monitor")
    if mo: t.append(f"交易所{mo['label'] or '异动监控'}中")
    dg = fl.get("dragon")
    if dg: t.append(f"龙虎榜净买 {dg['net_yi']:+.2f} 亿（机构 {dg['org_net_yi']:+.2f} 亿）")
    return f"{name or code}：" + "；".join(t) if t else None

def run(codes, names=None, day=None):
    today = dt.date.fromisoformat(day) if day else dt.datetime.now(CST).date()
    codes = sorted({c.strip()[:6] for c in codes if c and c.strip()[:6].isdigit()}); names = names or {}
    res = dict(asof=str(today), n_codes=len(codes), thresholds=TH, errors={}, flags={}, lines=[])
    parts = {}
    for key, fn in (("unlock", lambda: unlock(codes, today)), ("forecast", lambda: forecast(codes, today)), ("reduce", lambda: reduce_(codes, today)),
                    ("pledge", lambda: pledge(codes)), ("monitor", lambda: monitor(codes)), ("dragon", lambda: dragon(codes, str(today)))):
        try:
            v = fn()
            if key == "pledge": v, res["pledge_date"] = v
            if key == "dragon": v, res["dragon_date"] = v
            parts[key] = v
        except Exception as e:
            res["errors"][key] = repr(e)[:160]; parts[key] = {}
    for c in codes:
        fl = {k: parts[k][c] for k in parts if c in parts[k]}
        if fl:
            res["flags"][c] = fl; line = text(c, names.get(c), fl)
            if line: res["lines"].append(line)
    res["counts"] = {k: len(v) for k, v in parts.items()}
    return res

if __name__ == "__main__":
    ap = argparse.ArgumentParser(); ap.add_argument("codes", nargs="?", default=""); ap.add_argument("--csv"); ap.add_argument("--date")
    a = ap.parse_args(); codes = [c for c in a.codes.split(",") if c]; names = {}
    if a.csv:
        import csv
        for row in csv.DictReader(open(a.csv, encoding="utf-8-sig")):
            c = str(row.get("code", "")).zfill(6); codes.append(c); names[c] = row.get("name")
    print(json.dumps(run(codes, names, a.date), ensure_ascii=False, default=str))
