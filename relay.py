#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""资金进攻图 · 本机中转程序
数据源顺序：同花顺（板块分类、成分股、板块与指数涨跌幅）→ 万得（个股主力净流入、成交额、市值）。
按同花顺成分股把万得的个股主力净流入加总成板块资金流，并以东方财富接口的格式提供给看板页面（只监听 127.0.0.1）。
只读行情；不交易、不登录任何账户。Python 3 标准库即可运行：python3 relay.py
"""
import json, os, re, ssl, sys, time, threading, traceback, urllib.request, urllib.error
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__)); DATA = os.path.join(HERE, 'relay_data'); os.makedirs(DATA, exist_ok=True)
PORT = int(os.environ.get('RELAY_PORT', '8765'))
THS_API = 'https://fuyao.aicubes.cn/api'; WIND_STOCK = 'https://mcp.wind.com.cn/vserver_stock_data/mcp/'
FAST = '涨跌幅,成交额,当日主力净流入额,交易时间'; SLOW = '近5日主力净流入额,近10日主力净流入额,近20日主力净流入额,总市值2,流通市值'
IDX = ['000001.SH', '399001.SZ', '399106.SZ', '399006.SZ', '000300.SH', '000905.SH', '000688.SH']
IDX_NAME = {'000001.SH': '上证指数', '399001.SZ': '深证成指', '399106.SZ': '深证综指', '399006.SZ': '创业板指', '000300.SH': '沪深300', '000905.SH': '中证500', '000688.SH': '科创50'}
FS_KIND = {'m:90+s:4': 'i2', 'm:90+s:2': 'i3', 'm:90+t:3+f:!50': 'c'}
SKIP_RE = re.compile(r'股通$|^融资融券$|证金持股|^举牌$|^ST板块$|次新股|^摘帽$|^参股|^中字头|^同花顺|高股息精选|报预[增减]|^股权转让')   # 不代表题材方向的概念板块，不进列表

def _ssl_ctx():
    # 有的 Python 安装没有自带根证书（python.org 版未运行 Install Certificates 时）：退回系统自带的证书文件，仍然做校验
    c = ssl.create_default_context()
    try:
        if not c.get_ca_certs() and not (os.environ.get('SSL_CERT_FILE') or os.environ.get('SSL_CERT_DIR')):
            for f in ('/etc/ssl/cert.pem', '/private/etc/ssl/cert.pem'):
                if os.path.exists(f): c.load_verify_locations(f); break
    except Exception: pass
    return c
CTX = _ssl_ctx()
def log(*a): print(time.strftime('%H:%M:%S', time.gmtime(time.time() + 8 * 3600)), *a, flush=True)
def read_keys():
    ths = os.environ.get('HITHINK_FINANCE_API_KEY', ''); wind = os.environ.get('WIND_API_KEY', '')
    try:
        m = re.search(r'THS_KEY\s*=\s*"([^"]+)"', open(os.path.join(HERE, 'key.js'), encoding='utf-8').read()); ths = m.group(1) if m else ths
    except Exception: pass
    try:
        t = open(os.path.join(HERE, 'wind_key.txt'), encoding='utf-8').read().strip(); wind = t or wind
    except Exception: pass
    return ths, wind
THS_KEY, WIND_KEY = read_keys()
def num(x):
    try:
        v = float(x); return v if v == v and abs(v) != float('inf') else None
    except Exception: return None
def bj_struct(t=None): return time.gmtime((t or time.time()) + 8 * 3600)
def today(): return time.strftime('%Y-%m-%d', bj_struct())
def minute_idx(t=None):
    s = bj_struct(t); m = s.tm_hour * 60 + s.tm_min
    if m <= 570: return 0
    if m <= 690: return m - 570
    if m < 780: return 120
    if m <= 900: return 120 + m - 780
    return 240
def idx_label(i): m = 570 + i if i <= 120 else 780 + (i - 120); return '%02d:%02d' % (m // 60, m % 60)
def session(t=None):
    s = bj_struct(t); m = s.tm_hour * 60 + s.tm_min
    if s.tm_wday >= 5 or m < 555 or m >= 905: return 'closed'
    if 695 <= m < 775: return 'noon'
    return 'open'

def wind_call(codes, fields, timeout=45):
    body = json.dumps({'jsonrpc': '2.0', 'id': int(time.time() * 1000), 'method': 'tools/call', 'params': {'name': 'get_stock_price_indicators', 'arguments': {'windcode': ','.join(codes), 'indexes': fields}}}).encode()
    req = urllib.request.Request(WIND_STOCK, data=body, method='POST', headers={'Authorization': 'Bearer ' + WIND_KEY, 'Content-Type': 'application/json', 'Accept': 'application/json, text/event-stream', 'User-Agent': 'zijin-relay/1'})
    tx = urllib.request.urlopen(req, timeout=timeout, context=CTX).read().decode(); payload = None
    for line in tx.splitlines():
        if line.startswith('data:'):
            try: payload = json.loads(line[5:].strip())
            except Exception: pass
    if payload is None: payload = json.loads(tx)
    if payload.get('error'): raise RuntimeError('wind: ' + str(payload['error'])[:200])
    d = json.loads(((payload.get('result') or {}).get('content') or [{}])[0].get('text') or '{}').get('data') or {}
    cols = [c['name'] for c in d.get('columns', [])]; return [dict(zip(cols, r)) for r in d.get('rows', [])]
def ths_get(path, timeout=20):
    j = json.loads(urllib.request.urlopen(urllib.request.Request(THS_API + path, headers={'X-api-key': THS_KEY, 'User-Agent': 'zijin-relay/1'}), timeout=timeout, context=CTX).read().decode())
    if j.get('code') != 0: raise RuntimeError('ths %s %s' % (j.get('code'), j.get('message')))
    return j.get('data') or {}

class State:
    def __init__(self):
        B = json.load(open(os.path.join(HERE, 'boards.json'), encoding='utf-8'))
        self.lock = threading.RLock(); self.boards = {b['code']: b for b in B['boards']}; self.names = B['stocks']; self.asof = B.get('asof')
        self.caps = {k: v * 1e8 for k, v in (B.get('caps') or {}).items()}; self.final = False; self.slow_q = []; self.t_max = 0
        self.universe = sorted(self.names); self.stk = {}; self.agg = {}; self.idx = {}; self.bidx = {}; self.mkt = {}
        self.date = today(); self.series = {}; self.mkt_series = [None] * 241; self.t_data = 0; self.cycles = 0; self.calls = 0; self.empty = 0; self.errors = 0; self.workers = 4
        self.last_cycle = 0; self.cycle_sec = 0; self.fresh = 0; self.full_done = False; self.slow_done = 0; self.daily = {}; self.started = time.time(); self.status = '启动中'
        try: self.daily = json.load(open(os.path.join(DATA, 'daily.json'), encoding='utf-8'))
        except Exception: self.daily = {}
        try:                                                     # 上次运行留下的个股快照：同一个交易日的话直接接着用，重启不用再等几分钟
            k = json.load(open(os.path.join(DATA, 'stocks.json'), encoding='utf-8')); self.stk = k.get('stk', {}); self.t_max = k.get('t_max', 0); self.date = k.get('date', self.date)
            for s in self.stk.values(): s['t'] = 0
            self.full_done = bool(self.stk) and (time.time() - k.get('saved', 0) < 20 * 3600)
        except Exception: pass
        self.load_minutes()
    def load_minutes(self):
        try:
            m = json.load(open(os.path.join(DATA, 'min_%s.json' % self.date), encoding='utf-8')); self.series = m.get('boards', {}); self.mkt_series = m.get('mkt', [None] * 241); self.final = bool(m.get('final'))
        except Exception: self.series = {}; self.mkt_series = [None] * 241; self.final = False
    def see_time(self, iso):                                     # 万得返回的"交易时间"：用最新的一条当作数据时间；日期变了就开新的一天
        try: t = time.mktime(time.strptime(iso[:19], '%Y-%m-%dT%H:%M:%S')) - time.timezone - 8 * 3600
        except Exception: return
        if t > self.t_max:
            self.t_max = t; d = time.strftime('%Y-%m-%d', bj_struct(t))
            if d != self.date: self.date = d; self.load_minutes(); self.slow_done = 0; log('数据日期切到', d)
S = State()

def fetch_batch(codes, fields):
    for attempt in range(3):
        try:
            S.calls += 1; rows = wind_call(codes, fields)
            if rows: return rows
            S.empty += 1; time.sleep(0.6 * (attempt + 1))        # 并发稍高时万得会静默返回空表：退一步再取
        except Exception as e:
            S.errors += 1; time.sleep(1.0 * (attempt + 1))
    return []
def apply_fast(rows, now):
    with S.lock:
        for r in rows:
            c = r.get('Wind代码');
            if not c: continue
            s = S.stk.setdefault(c, {}); s['chg'] = num(r.get('涨跌幅')); s['amt'] = num(r.get('成交额')); s['net'] = num(r.get('当日主力净流入额')); s['t'] = now
            if r.get('交易时间'): S.see_time(r['交易时间'])
def apply_slow(rows, now):
    with S.lock:
        for r in rows:
            c = r.get('Wind代码');
            if not c: continue
            s = S.stk.setdefault(c, {}); net = s.get('net') or 0.0
            for k, f in (('x5', '近5日主力净流入额'), ('x10', '近10日主力净流入额'), ('x20', '近20日主力净流入额')):
                v = num(r.get(f)); s[k] = None if v is None else v - net          # 存"不含今日"的部分，今日再实时加回去
            s['cap'] = num(r.get('总市值2')); s['fcap'] = num(r.get('流通市值'))
def run_batches(code_list, fields, apply):
    chunks = [code_list[i:i + 50] for i in range(0, len(code_list), 50)]; e0 = S.empty
    with ThreadPoolExecutor(max(1, S.workers)) as ex:
        for rows in ex.map(lambda ch: fetch_batch(ch, fields), chunks): apply(rows, time.time())
    if chunks and (S.empty - e0) > max(1, len(chunks) * 0.15) and S.workers > 2: S.workers -= 1; log('万得空返回偏多，并发降到', S.workers)
    return len(chunks)
def fetch_index():
    codes = IDX + [b['ths'] for b in S.boards.values()]; out = {}
    for i in range(0, len(codes), 100):
        try:
            for x in ths_get('/a-share-index/prices/snapshot?thscodes=' + ','.join(codes[i:i + 100])).get('item', []): out[x['thscode']] = x
        except Exception as e: log('同花顺指数快照失败', repr(e)[:100])
    if out:
        with S.lock: S.idx = {k: v for k, v in out.items() if k in IDX_NAME}; S.bidx = {k[:6]: v for k, v in out.items() if k not in IDX_NAME}
def aggregate():
    with S.lock:
        stk = S.stk; agg = {}
        for code, b in S.boards.items():
            net = amt = 0.0; up = dn = have = 0; w = {'x5': 0.0, 'x10': 0.0, 'x20': 0.0}; wn = {'x5': 0, 'x10': 0, 'x20': 0}; lead = top = None; fs = fw = 0.0
            for m in b['m']:
                s = stk.get(m)
                if not s or s.get('net') is None: continue
                have += 1; net += s['net']; amt += s.get('amt') or 0.0; c = s.get('chg')
                if c is not None:
                    up += c > 0; dn += c < 0
                    if s.get('fcap'): fs += s['fcap'] * c; fw += s['fcap']
                    if top is None or c > top[0]: top = (c, m)
                if lead is None or s['net'] > lead[0]: lead = (s['net'], m)
                for k in w:
                    if s.get(k) is not None: w[k] += s[k] + s['net']; wn[k] += 1
            ix = S.bidx.get(code) or {}
            agg[code] = {'today': net if have else None, 'amt': amt, 'pct': (net / amt * 100) if amt > 0 else None, 'chg': num(ix.get('price_change_ratio_pct')) if ix else ((fs / fw) if fw else None), 'up': up, 'dn': dn, 'have': have,
                         'w5': w['x5'] if wn['x5'] >= have * 0.8 and have else None, 'w10': w['x10'] if wn['x10'] >= have * 0.8 and have else None, 'w20': w['x20'] if wn['x20'] >= have * 0.8 and have else None,
                         'lead': S.names.get(lead[1]) if lead else '', 'top': S.names.get(top[1]) if top else '', 'topChg': top[0] if top else None}
        mk = {'SH': [0.0, 0.0, 0, 0], 'SZ': [0.0, 0.0, 0, 0]}
        for c, s in stk.items():
            if s.get('net') is None: continue
            k = mk['SH' if c.endswith('.SH') else 'SZ']; k[0] += s['net']; k[1] += s.get('amt') or 0.0; ch = s.get('chg')
            if ch is not None: k[2] += ch > 0; k[3] += ch < 0
        S.agg = agg; S.mkt = mk; now = time.time(); S.t_data = int(S.t_max or now); S.fresh = sum(1 for s in stk.values() if now - s.get('t', 0) < 90)
        i = minute_idx(S.t_data)
        if 0 < i <= 240 and not S.final and S.full_done:
            for code, a in agg.items():
                if a['today'] is not None: S.series.setdefault(code, [None] * 241)[i] = round(a['today'])
            S.mkt_series[i] = round(mk['SH'][0] + mk['SZ'][0])
def past_w3(code, today_net):
    ds = sorted(d for d in S.daily if d < S.date)[-2:]
    if len(ds) < 2 or today_net is None: return None
    v = [S.daily[d].get(code) for d in ds]
    return None if any(x is None for x in v) else today_net + sum(x[0] for x in v)
def save_minutes():
    with S.lock: snap = {'date': S.date, 'final': S.final, 'boards': S.series, 'mkt': S.mkt_series}; stk = {'date': S.date, 't_max': S.t_max, 'saved': time.time(), 'stk': S.stk}
    tmp = os.path.join(DATA, 'stocks.json.tmp'); json.dump(stk, open(tmp, 'w', encoding='utf-8'), separators=(',', ':')); os.replace(tmp, os.path.join(DATA, 'stocks.json'))
    tmp = os.path.join(DATA, 'min_%s.json.tmp' % S.date); json.dump(snap, open(tmp, 'w', encoding='utf-8'), separators=(',', ':')); os.replace(tmp, os.path.join(DATA, 'min_%s.json' % S.date))
def save_daily():
    with S.lock:
        S.daily[S.date] = {c: [round(a['today']), round(a['pct'], 3) if a['pct'] is not None else None, round(a['chg'], 3) if a['chg'] is not None else None] for c, a in S.agg.items() if a['today'] is not None}
        for d in sorted(S.daily)[:-70]: S.daily.pop(d, None)
        snap = dict(S.daily)
    tmp = os.path.join(DATA, 'daily.json.tmp'); json.dump(snap, open(tmp, 'w', encoding='utf-8'), separators=(',', ':')); os.replace(tmp, os.path.join(DATA, 'daily.json'))

def sweeper():
    rot_b = rot_c = 0; last_save = 0; last_idx = 0; last_closed = 0
    if S.full_done:                                           # 接着上次的快照：先把板块汇总出来，页面马上可用
        try:
            fetch_index(); last_idx = time.time(); aggregate()
            if session() == 'closed' and bj_struct(S.t_max).tm_hour >= 15 and time.time() - S.t_max < 20 * 3600:
                for x in S.stk.values(): x['t'] = time.time()          # 已经是收盘后的定稿数据，不用重读
            log('沿用上次的个股快照（数据时间 %s），%d 只' % (time.strftime('%m-%d %H:%M', bj_struct(S.t_max)), len(S.stk)))
        except Exception as e: log('读取快照后汇总失败', repr(e)[:120])
    while True:
        try:
            sess = session(); now = time.time()
            if now - last_idx > (15 if sess == 'open' else 120): fetch_index(); last_idx = now
            if not S.full_done:                                   # 第一次运行：完整扫一遍，边扫边汇总
                S.status = '首次全市场读取中'; t0 = time.time(); n = 0
                for k in range(0, len(S.universe), 500): n += run_batches(S.universe[k:k + 500], FAST, apply_fast); aggregate()
                S.full_done = True; S.cycles += 1; aggregate(); S.slow_q = list(S.universe)
                log('首次全市场 %d 只, %d 次调用, %.0f 秒, 有数据 %d 只' % (len(S.universe), n, time.time() - t0, sum(1 for x in S.stk.values() if x.get('net') is not None)))
            elif sess == 'open':
                S.status = '盘中轮询'; t0 = time.time()
                order = sorted(S.universe, key=lambda c: -((S.stk.get(c) or {}).get('amt') or 0)); A = order[:1000]; B = order[1000:2000]; C = order[2000:]
                pick = list(A) + [B[(rot_b + k) % len(B)] for k in range(min(500, len(B)))] + [C[(rot_c + k) % len(C)] for k in range(min(250, len(C)))]
                rot_b = (rot_b + 500) % max(1, len(B)); rot_c = (rot_c + 250) % max(1, len(C))
                run_batches(pick, FAST, apply_fast)
                if S.slow_q: q, S.slow_q = S.slow_q[:250], S.slow_q[250:]; run_batches(q, SLOW, apply_slow)
                aggregate(); S.cycles += 1; S.cycle_sec = time.time() - t0; S.last_cycle = time.time(); S.final = False
            else:
                S.status = '午间休市' if sess == 'noon' else '休市'; st = bj_struct(); m = st.tm_hour * 60 + st.tm_min
                stale = sum(1 for x in S.stk.values() if x.get('t', 0) == 0)
                if (stale > len(S.universe) * 0.5 or (st.tm_wday < 5 and 905 <= m < 990 and not S.final)) and now - last_closed > 600:   # 重启后或收盘后：补一遍定稿数据
                    last_closed = now; run_batches(S.universe, FAST, apply_fast); aggregate(); S.cycles += 1
                    if sess == 'closed' and (m >= 908 or st.tm_wday >= 5 or m < 555): S.final = True; aggregate(); save_daily(); save_minutes(); log('已记入', S.date, '的日线')
                elif S.slow_q: q, S.slow_q = S.slow_q[:1000], S.slow_q[1000:]; run_batches(q, SLOW, apply_slow); aggregate(); (not S.slow_q) and log('多日资金与市值已更新')
                else: time.sleep(5)
            if now - S.slow_done > 6 * 3600 and not S.slow_q and S.full_done: S.slow_done = now; S.slow_q = list(S.universe)
            if S.full_done and S.date not in S.daily and sess == 'closed' and bj_struct().tm_hour >= 15 and bj_struct(S.t_data).tm_hour >= 15: save_daily(); log('已记入', S.date, '的日线')
            if time.time() - last_save > 120 and S.full_done: save_minutes(); last_save = time.time()
        except Exception as e:
            log('轮询出错', repr(e)[:200]); traceback.print_exc(); time.sleep(5)

def board_row(code):
    b = S.boards[code]; a = S.agg.get(code) or {}
    return {'f12': code, 'f13': 90, 'f14': b['name'], 'f2': num((S.bidx.get(code) or {}).get('last_price')), 'f3': a.get('chg'), 'f6': a.get('amt') or None, 'f62': a.get('today'), 'f184': a.get('pct'), 'f66': None, 'f72': None,
            'f104': a.get('up'), 'f105': a.get('dn'), 'f124': S.t_data or None, 'f204': a.get('lead') or '-', 'f128': a.get('top') or '-', 'f136': a.get('topChg'), 'f267': past_w3(code, a.get('today')), 'f268': None, 'f127': None,
            'f164': a.get('w5'), 'f165': None, 'f109': None, 'f174': a.get('w10'), 'f175': None, 'f160': None, 'fw20': a.get('w20'), 'fhave': a.get('have'), 'fn': len(b['m'])}
def index_row(mk, code):
    th = code + ('.SH' if mk == '1' else '.SZ'); x = S.idx.get(th) or {}; m = S.mkt or {}
    row = {'f12': code, 'f13': int(mk), 'f14': IDX_NAME.get(th, code), 'f2': num(x.get('last_price')), 'f3': num(x.get('price_change_ratio_pct')), 'f6': num(x.get('turnover')), 'f62': None, 'f104': None, 'f105': None, 'f124': S.t_data or None}
    if th == '000001.SH' and m: row.update(f62=m['SH'][0], f104=m['SH'][2], f105=m['SH'][3])
    if th == '399001.SZ' and m: row.update(f62=m['SZ'][0])
    if th == '399106.SZ' and m: row.update(f104=m['SZ'][2], f105=m['SZ'][3])
    return row
def stock_row(mk, code):
    th = code + ('.SH' if mk == '1' else ('.BJ' if re.match(r'^(4|8|92)', code) else '.SZ')); s = S.stk.get(th) or {}
    cap = s.get('cap'); cap = cap if cap is not None else S.caps.get(th, 5e9)
    return {'f12': code, 'f13': int(mk), 'f14': S.names.get(th, ''), 'f3': s.get('chg'), 'f6': s.get('amt'), 'f62': s.get('net'), 'f20': cap}
def klines(series):
    if not series: return []
    ks = [k for k in range(1, min(241, len(series))) if series[k] is not None]
    if not ks: return []
    out = []; last = None
    for i in range(ks[0], ks[-1] + 1):
        if series[i] is not None: last = series[i]
        out.append('%s %s,%s' % (S.date, idx_label(i), last))
    return out
class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_OPTIONS(self):
        self.send_response(204); self.send_header('Access-Control-Allow-Origin', '*'); self.send_header('Access-Control-Allow-Headers', '*'); self.send_header('Access-Control-Allow-Private-Network', 'true'); self.end_headers()
    def do_GET(self):
        u = urlparse(self.path); raw = u.query; q = {k: v[0] for k, v in parse_qs(raw, keep_blank_values=True).items()}; p = u.path
        try:
            with S.lock: body = self.route(p, q, raw)
        except Exception as e:
            body = {'rc': 1, 'err': repr(e)[:200], 'data': None}
        tx = json.dumps(body, ensure_ascii=False, separators=(',', ':'))
        if 'cb' in q: tx = '%s(%s);' % (q['cb'], tx)
        b = tx.encode(); self.send_response(200); self.send_header('Content-Type', 'application/json; charset=utf-8'); self.send_header('Access-Control-Allow-Origin', '*'); self.send_header('Access-Control-Allow-Private-Network', 'true'); self.send_header('Cache-Control', 'no-store'); self.send_header('Content-Length', str(len(b))); self.end_headers(); self.wfile.write(b)
    def route(self, p, q, raw):
        if p == '/health':
            return {'ok': True, 'src': 'wind+ths', 'date': S.date, 'status': S.status, 'ready': bool(S.full_done and S.agg and any(v.get('today') is not None for v in list(S.agg.values())[:50])), 'stocks': len(S.stk), 'fresh90s': S.fresh, 'cycles': S.cycles, 'cycle_sec': round(S.cycle_sec, 1), 'calls': S.calls, 'empty': S.empty, 'errors': S.errors, 'workers': S.workers,
                    't_data': S.t_data, 'final': S.final, 'slow_left': len(S.slow_q), 'boards': len(S.boards), 'asof': S.asof, 'days': sorted(S.daily)[-12:], 'keys': {'ths': bool(THS_KEY), 'wind': bool(WIND_KEY)}}
        if p.endswith('/clist/get'):
            fs = re.search(r'fs=([^&]+)', raw).group(1).replace('%2B', '+').replace('%3A', ':').replace('%21', '!'); pn = int(q.get('pn', '1')); pz = int(q.get('pz', '20')); fid = q.get('fid', 'f62')
            if fs.startswith('b:'):
                b = S.boards.get(fs[2:]); rows = []
                for th in (b['m'] if b else []):
                    mk = '1' if th.endswith('.SH') else '0'; r = stock_row(mk, th[:6]); rows.append(r)
            else:
                kind = FS_KIND.get(fs); rows = [board_row(c) for c, b in S.boards.items() if b['kind'] == kind and not (kind == 'c' and SKIP_RE.search(b['name']))]
            rows.sort(key=lambda r: -(r.get(fid) if isinstance(r.get(fid), (int, float)) else -1e30)); page = rows[(pn - 1) * pz: pn * pz]
            return {'rc': 0, 'data': {'total': len(rows), 'diff': page} if page else None}
        if p.endswith('/ulist.np/get'):
            diff = []
            for sid in q.get('secids', '').split(','):
                mk, _, code = sid.partition('.')
                if mk == '90':
                    if code in S.boards: diff.append(board_row(code))
                elif (code + ('.SH' if mk == '1' else '.SZ')) in IDX_NAME: diff.append(index_row(mk, code))
                elif re.match(r'^[0-9]{6}$', code): diff.append(stock_row(mk, code))
            return {'rc': 0, 'data': {'total': len(diff), 'diff': diff} if diff else None}
        if p.endswith('/fflow/kline/get'):
            sid = q.get('secid', ''); ser = S.mkt_series if not sid.startswith('90.') else S.series.get(sid[3:])
            return {'rc': 0, 'data': {'code': sid, 'klines': klines(ser) if ser else []}}
        if p.endswith('/fflow/daykline/get'):
            code = q.get('secid', '')[3:]; lmt = int(q.get('lmt', '0') or 0) or 120; out = []
            for d in sorted(S.daily):
                v = S.daily[d].get(code)
                if v: out.append('%s,%s,%s,0,%s' % (d, v[0], v[1] if v[1] is not None else 0, v[2] if v[2] is not None else 0))
            return {'rc': 0, 'data': {'code': code, 'klines': out[-lmt:]}}
        return {'rc': 0, 'data': None}

def main():
    if not WIND_KEY: log('没有找到万得 key（wind_key.txt）'); sys.exit(1)
    if not THS_KEY: log('没有找到同花顺 key（key.js），板块涨跌幅将用成分股加权估算')
    log('中转程序启动：板块 %d 个，股票 %d 只，成分名单截至 %s，监听 http://127.0.0.1:%d' % (len(S.boards), len(S.universe), S.asof, PORT))
    try: srv = ThreadingHTTPServer(('127.0.0.1', PORT), H)
    except OSError: log('端口 %d 已被占用：中转程序应该已经在运行了，这个窗口可以关掉。' % PORT); sys.exit(0)
    threading.Thread(target=sweeper, daemon=True).start()
    try: srv.serve_forever()
    except KeyboardInterrupt: log('已停止')
if __name__ == '__main__': main()
