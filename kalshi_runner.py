import os, sys, json, time, math, re, traceback, requests
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from datetime import datetime, timezone
from client import KalshiClient

BASE = Path(__file__).resolve().parent
CFG_PATH, LOG_PATH = BASE / "config.json", BASE / "trades.jsonl"
COINS = ("BTC", "ETH", "SOL", "XRP", "DOGE")
SERIES = tuple(f"KX{c}{t}" for c in COINS for t in ("15M","D","1H"))

def fee(px, q=1):
    return math.ceil(0.07 * q * (px / 100.0) * (1.0 - px / 100.0) * 100.0)

def rem(m):
    exp = m.get("close_time") or m.get("expiration_time")
    if not exp: return 999.0
    return max(0.0, (datetime.fromisoformat(exp.replace("Z", "+00:00")) - datetime.now(timezone.utc)).total_seconds())

def qts(ob):
    b = ob.get("orderbook_fp") or ob.get("orderbook") or ob
    y = sorted([(int(round(float(p) * 100)), int(float(q))) for p, q in b.get("yes_dollars", []) if float(q) > 0])
    n = sorted([(int(round(float(p) * 100)), int(float(q))) for p, q in b.get("no_dollars", []) if float(q) > 0])
    yb, nb = (y[-1][0] if y else 0), (n[-1][0] if n else 0)
    ya, na = ((100 - nb) if nb else 100), ((100 - yb) if yb else 100)
    yv, nv = sum(q for _, q in y[-3:]), sum(q for _, q in n[-3:])
    obi = (yv - nv) / (yv + nv) if (yv + nv) >= 6 else 0.0
    return yb, ya, nb, na, obi

def ema(data, period):
    if not data: return 0.0
    alpha = 2 / (period + 1)
    res = data[0]
    for x in data[1:]: res = alpha * x + (1 - alpha) * res
    return res

def rsi(data, period=14):
    if len(data) < period + 1: return 50.0
    deltas = [data[i+1] - data[i] for i in range(len(data)-1)]
    gains = [d if d > 0 else 0 for d in deltas]; losses = [-d if d < 0 else 0 for d in deltas]
    ag, al = sum(gains[:period])/period, sum(losses[:period])/period
    for i in range(period, len(deltas)):
        ag = (ag * (period - 1) + gains[i]) / period
        al = (al * (period - 1) + losses[i]) / period
    return 100.0 - (100.0 / (1 + ag/al)) if al > 0 else 100.0

def get_market_data(coins, last_data, pool):
    res = {}
    k_map = {"BTC": "XXBTZUSD", "ETH": "XETHZUSD", "SOL": "SOLUSD", "XRP": "XXRPZUSD", "DOGE": "XDGUSD"}
    k_url = "https://api.kraken.com/0/public/Ticker?pair=" + ",".join(k_map.values())
    try:
        kr = requests.get(k_url, timeout=1.2).json().get("result", {})
    except Exception: kr = {}
    
    def fetch_coin(c):
        pr = {"BTC": "BTC-USD", "ETH": "ETH-USD", "SOL": "SOL-USD", "XRP": "XRP-USD", "DOGE": "DOGE-USD"}.get(c)
        cb_sp, cb_v, candles = 0.0, 0.0, []
        try:
            u = f"https://api.exchange.coinbase.com/products/{pr}/ticker"
            r = requests.get(u, timeout=1.2).json()
            cb_sp = float(r.get("price", 0))
        except Exception: pass
        try:
            u2 = f"https://api.exchange.coinbase.com/products/{pr}/candles?granularity=60"
            candles = requests.get(u2, timeout=1.2).json()[:30]
            if candles and isinstance(candles[0], list):
                candles = sorted(candles, key=lambda x: x[0])
                closes = [float(x[4]) for x in candles]
                vols = [float(x[5]) for x in candles]
                e9, e21 = ema(closes, 9), ema(closes, 21)
                r14 = rsi(closes, 14)
                v_spike = vols[-1] > (sum(vols[-6:-1])/5 * 1.5) if len(vols) >= 6 else False
                return c, cb_sp, e9, e21, r14, v_spike
        except Exception: pass
        return c, cb_sp, 0.0, 0.0, 50.0, False

    results = list(pool.map(fetch_coin, coins))
    for c, cb_sp, e9, e21, r14, v_spike in results:
        k_key = k_map.get(c)
        kr_sp = float(kr.get(k_key, {}).get("c", [0])[0]) if k_key in kr else 0.0
        prices = [p for p in (cb_sp, kr_sp) if p > 0]
        sp = sum(prices)/len(prices) if prices else 0.0
        agree = True
        if c in last_data and cb_sp > 0 and kr_sp > 0:
            lcb, lkr = last_data[c].get("cb", 0), last_data[c].get("kr", 0)
            if lcb > 0 and lkr > 0: agree = (cb_sp - lcb) * (kr_sp - lkr) >= 0
        def_prev = last_data.get(c, {}).get("sp", sp)
        res[c] = {"sp": sp, "prev_sp": def_prev, "cb": cb_sp, "kr": kr_sp, "e9": e9, "e21": e21, "rsi": r14, "v_spike": v_spike, "agree": agree, "_c_ts": time.time()}
    return res

def load_perf():
    weights = {c: 1.0 for c in COINS}
    if not LOG_PATH.exists(): return weights
    try:
        exits = []
        for ln in LOG_PATH.open("r", errors="ignore"):
            d = json.loads(ln)
            if d.get("event") == "EXIT" and float(d.get("ts", 0)) >= float(cfg.get("wl_reset_ts", 0)): exits.append(d)
        for c in COINS:
            c_exits = [e for e in exits if c in e["ticker"].upper()][-10:]
            if len(c_exits) >= 6:
                wins = sum(1 for e in c_exits if float(e.get("pnl", 0)) > 0)
                pnl = sum(float(e.get("pnl", 0)) for e in c_exits)
                wr = wins / len(c_exits)
                if wr >= 0.65 and pnl > 0: weights[c] = 1.25
                elif wr < 0.45: weights[c] = 0.5
    except Exception: pass
    return weights

def load_state():
    cd, fills = {}, []
    if LOG_PATH.exists():
        for ln in LOG_PATH.open("r", errors="ignore"):
            try:
                d = json.loads(ln)
                if d.get("event") == "EXIT":
                    if float(d.get("pnl", 0)) < 0 or d.get("reason") in ("STRIKE_LOSS", "HARD_FLOOR", "TIME_OUT"):
                        cd[d["ticker"]] = float(d.get("ts", 0)) + 900
                elif d.get("event") == "FILL":
                    fills.append((d["ticker"], d.get("side"), int(d.get("entry", 0))))
            except Exception: pass
    return cd, fills

def build_tape_summary(log_path, coin, side, ask):
    if not log_path.exists(): return "No history"
    exits = []
    for ln in log_path.open("r", errors="ignore"):
        try:
            d = json.loads(ln)
            if d.get("event") == "EXIT": exits.append(d)
        except Exception: pass
    if not exits: return "No exits"
    def st_str(arr):
        if not arr: return "0W-0L(0c)"
        w = sum(1 for x in arr if float(x.get("pnl", 0)) > 0)
        return f"{w}W-{len(arr)-w}L({sum(float(x.get('pnl',0)) for x in arr):+.0f}c)"
    c_ex = [e for e in exits if coin in e.get("ticker", "").upper()]
    s_ex = [e for e in exits if e.get("side") == side]
    t_ex = [e for e in exits if (int(e.get("entry", 0)) // 10) == (ask // 10)]
    return f"All:{st_str(exits)} | {coin}:{st_str(c_ex)} | {(side or "").upper()}:{st_str(s_ex)} | {ask//10*10}s:{st_str(t_ex)}"

def ai_gatekeeper(ticker, coin, side, ask, fv, rem_s, md, btc, obi, log_path):
    key = os.environ.get("GEMINI_API_KEY", "").strip()
    if not key:
        return True, "NO_KEY", {"stop": 6, "ratchet": 3, "target": 95}
    recent = []
    try:
        if os.path.exists(log_path):
            for ln in open(log_path, errors="ignore").readlines()[-25:]:
                d = json.loads(ln)
                if d.get("event") == "EXIT":
                    recent.append(f"{d.get('ticker')} ({d.get('reason')}) {d.get('pnl',0):+.0f}c")
    except Exception:
        pass
    tape_all = build_tape_summary(log_path, coin, side, ask)
    strat = md.get("strat", "RUNNER")
    prompt = (
        "Kalshi 15m crypto binary trader. Decide custom entry AND custom per-trade exit parameters using live tick data + historical tape stats.\n"
        "Reply ONLY valid JSON: {\"ok\": true/false, \"stop\": int(4..8), \"ratchet\": int(2..5), \"target\": int(88..97), \"reason\": \"short note\"}\n"
        "Rules: Set tighter stop (4-5c) & faster ratchet (2-3c) in CHOPPY/low-rem_s (<240s) or weak stats; wider stop (6-8c), ratchet (4-5c) & target (94-97c) in TRENDING/strong OBI (>0.25) & strong stats.\n"
        f"Ticker: {ticker} | Coin: {coin} | Side: {side.upper()} @ {ask}c (FV: {fv:.1f}c) | Time Left: {int(rem_s)}s\n"
        f"Spot: {md.get('sp',0)} | EMA9/21: {md.get('e9',0)}/{md.get('e21',0)} | Vol: {md.get('vol',0)}% | RSI: {md.get('rsi',50):.1f} | OBI: {obi:.2f}\n"
        f"BTC: {btc.get('sp',0)} (EMA9/21: {btc.get('e9',0)}/{btc.get('e21',0)}) | Regime: {md.get('regime','CHOPPY')}\n"
        f"Strategy Mode: {strat} | Tape Stats: {tape_all}\n"
        f"Recent Exits: {'; '.join(recent[-5:]) if recent else 'None'}"
    )
    url = "https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash-lite:generateContent"
    body = {"contents": [{"parts": [{"text": prompt}]}], "generationConfig": {"temperature": 0.1, "maxOutputTokens": 90}}
    try:
        resp = requests.post(url, headers={"x-goog-api-key": key}, json=body, timeout=3.0).json()
        raw = resp["candidates"][0]["content"]["parts"][0]["text"].strip()
        m_j = re.search(r"\{.*\}", raw, re.DOTALL)
        if m_j:
            d_ai = json.loads(m_j.group(0))
            ok = bool(d_ai.get("ok", False))
            cfg = {
                "stop": max(4, min(8, int(d_ai.get("stop", 6)))),
                "ratchet": max(2, min(5, int(d_ai.get("ratchet", 3)))),
                "target": max(88, min(97, int(d_ai.get("target", 95))))
            }
            rsn = f"{str(d_ai.get('reason',''))[:55]} [S:{cfg['stop']}c R:+{cfg['ratchet']}c T:{cfg['target']}c]"
            return ok, rsn, cfg
        return raw.upper().startswith("APPROVE"), raw[:90], {"stop": 6, "ratchet": 3, "target": 95}
    except Exception as e:
        return True, f"AI_FALLBACK({type(e).__name__})", {"stop": 6, "ratchet": 3, "target": 95}

def auto_hint(err, tb=""):
    m = re.search(r'kalshi_runner\.py", line (\d+)', tb or "")
    ln = int(m.group(1)) if m else 0
    if "429" in str(err):
        return "FIX: Rate limit hit; auto-pausing 2s."
    key = os.environ.get("GEMINI_API_KEY", "").strip()
    if not key or ln <= 0:
        return f"FIX: {type(err).__name__} -> Line {ln}"
    try:
        code_lines = Path(__file__).read_text().splitlines()
        snippet = "\n".join(f"{i+1}: {code_lines[i]}" for i in range(max(0, ln-3), min(len(code_lines), ln+2)))
        q = f"Python bot error {type(err).__name__}: {err} at line {ln}.\n{snippet}\nReply in 1 short line with the exact code fix."
        ep = "https://googleapis.com"
        r = requests.post(ep, headers={"x-goog-api-key": key}, json={"contents": [{"parts": [{"text": q}]}], "generationConfig": {"temperature": 0.1, "maxOutputTokens": 80}}, timeout=3.0).json()
        fix_txt = r["candidates"][0]["content"]["parts"][0]["text"].strip().replace("\n", " ")
        (BASE / "ai_crash_fix.txt").write_text(f"Line {ln} ({type(err).__name__}: {err})\n{fix_txt}\n")
        return f"[AI SELF-FIX] Line {ln}: {fix_txt[:140]}"
    except Exception:
        return f"FIX: {type(err).__name__} -> Line {ln}"

def main():
    cfg = json.loads(CFG_PATH.read_text()) if CFG_PATH.exists() else {}
    api = KalshiClient(cfg["api_key_id"], cfg["private_key_path"])
    pool = ThreadPoolExecutor(max_workers=6)
    state, pend, mkts, mkt_map = {}, None, [], {}
    sp_hist = {c: deque(maxlen=36) for c in COINS}
    cd, fills = load_state()
    wl = [0, 0, 0.0]
    if LOG_PATH.exists():
        for ln in LOG_PATH.open("r", errors="ignore"):
            try:
                d = json.loads(ln)
                if d.get("event") == "EXIT" and float(d.get("ts", 0)) >= float(cfg.get("wl_reset_ts", 0)):
                    v = float(d.get("pnl", 0))
                    wl[0] += 1 if v > 0 else 0
                    wl[1] += 1 if v <= 0 else 0
                    wl[2] += v
            except Exception: pass
    perf_weights = load_perf()
    last_mkt_data = {}
    ls = lba = lbal = lp = 0.0
    bal = api.get_balance_cents()
    mt = os.path.getmtime(__file__)
    print(f"[RUNNER CLEAR] Ready | Dual-Exch + Indicators + Perf-Weighting | All-5", flush=True)

    with ThreadPoolExecutor(max_workers=10) as pool:
        while True:
            try:
                if os.path.getmtime(__file__) != mt: os.execv(sys.executable, [sys.executable] + sys.argv)
                now = time.time()
                if now - lbal >= 2.5: bal, lbal = api.get_balance_cents(), now
                if now - lp >= 600: perf_weights, lp = load_perf(), now
                
                mkt_data = get_market_data(COINS, last_mkt_data, pool)
                last_mkt_data = mkt_data
                
                pos = [p for p in api.get_positions() if abs(float(p.get("position_fp") or p.get("position") or 0)) >= 1.0]
                if pend:
                    if any(p.get("ticker") == pend["t"] for p in pos):
                        t, sd, px, pq = pend["t"], pend["sd"], pend["px"], pend["q"]
                        st = {"c": pend["c"], "sd": sd, "sk": pend.get("sk", 0), "mode": pend.get("mode", "ACTIVE"), "et": px, "q": pq, "pk": px, "fl": px - 6, "gt": None}
                        fills.append((t, sd, px))
                        with open(LOG_PATH, "a") as f:
                            f.write(json.dumps({"ts": now, "event": "FILL", "ticker": t, "side": sd, "qty": pq, "entry": px, "mode": st["mode"]}) + "\n")
                        print(f"[FILL][{st['mode']}] {t} ({(sd or "").upper()}) {pq}x @{px}c", flush=True)
                        pend, lbal = None, 0.0
                    elif now - pend["ts"] > 4:
                        try: api.cancel_order(pend["id"])
                        except Exception: pass
                        pend, lbal = None, 0.0

                act = {p["ticker"] for p in pos}
                for k in list(state):
                    if k not in act: state.pop(k, None)

                if now - ls >= 25.0 or not mkts:
                    raw = [m for s in (cfg.get("series_tickers") or SERIES) for m in api.get_open_markets(s) if any(c in m["ticker"].upper() for c in COINS)]
                    mkts = sorted([m for m in raw if 45 <= rem(m) <= 3600], key=rem)
                    mkt_map = {m.get("ticker"): m for m in raw}
                    ls = now

                cand_mkts = mkts[:8] if len(pos) == 0 else [{"ticker": x["ticker"]} for x in pos if isinstance(x, dict) and x.get("ticker")]
                obs = dict(zip([m["ticker"] for m in cand_mkts], pool.map(lambda m: (api.get_orderbook(m["ticker"], 5) if m.get("ticker") else {}), cand_mkts))) if cand_mkts else {}

                for p in pos:
                    t = p["ticker"]
                    raw_q = float(p.get("position_fp") or p.get("position") or 0); q = int(round(abs(raw_q)))
                    sd = ("yes" if raw_q > 0 else "no"); rem_s = rem(mkt_map.get(t, {})); st = state.get(t)
                    yb, ya, nb, na, _ = qts(obs.get(t, {})); bid = yb if sd == "yes" else nb
                    if bid <= 0: continue
                    coin_a = next((x for x in COINS if x in t.upper()), t.split("-")[0])
                    if not state.get(t): _ac = (pend or {}).get("ai_cfg") or {}; state[t] = {"c": coin_a, "sd": sd, "sk": float(mkt_map.get(t, {}).get("floor_strike") or 0), "mode": (pend or {}).get("mode", "RUNNER"), "et": bid, "q": q, "pk": bid, "fl": bid - _ac.get("stop", 6), "rt": _ac.get("ratchet", 3), "tp": _ac.get("target", 95), "gt": None}

                    state[t]["pk"] = max(state[t]["pk"], bid); gn = state[t]["pk"] - state[t]["et"]
                    need_c = fee(state[t]["et"], 1) + fee(bid, 1) + state[t].get("rt", 3)
                    state[t]["gt"] = state[t].get("gt") or (now if gn >= need_c + 3 else None)
                    if state[t]["gt"]: state[t]["fl"] = max(state[t]["fl"], state[t]["et"] + need_c + 1, state[t]["pk"] - 2)
                    sp_now = (mkt_data.get(state[t]["c"]) or {}).get("sp", 0)
                    safe_win = rem_s <= 75 and bid >= 88 and sp_now > 0 and state[t]["sk"] > 0 and ((sd == "yes" and sp_now >= state[t]["sk"] * 1.0015) or (sd == "no" and sp_now <= state[t]["sk"] * 0.9985))
                    
                    m_mode = (state.get(t) or {}).get("mode", "RUNNER"); rsn = ("SCALP_WIN" if (m_mode == "MICRO_SCALP" and bid >= state[t]["et"] + 4) else "SCALP_STOP" if (m_mode == "MICRO_SCALP" and bid <= state[t]["et"] - 3) else "TARGET_97C" if bid >= state[t].get("tp", 95) else "RATCHET_WIN" if state[t]["gt"] and bid <= state[t]["fl"] else "STRIKE_LOSS" if (sp_now > 0 and state[t]["sk"] > 0 and ((sd == "yes" and sp_now < state[t]["sk"]) or (sd == "no" and sp_now > state[t]["sk"])) and bid <= state[t]["et"] - 5) else "HARD_FLOOR" if bid <= state[t]["et"] - 6 else "TIME_OUT" if (rem_s <= 45 and not safe_win) else None)
                    _on_win_side = (sd == "yes" and sp_now > state[t]["sk"]) or (sd == "no" and sp_now < state[t]["sk"])
                    if rsn == "HARD_FLOOR" and state[t]["et"] >= 74 and _on_win_side: rsn = None
                    _on_win_side = (sd == "yes" and sp_now > state[t]["sk"]) or (sd == "no" and sp_now < state[t]["sk"])
                    if rsn == "HARD_FLOOR" and state[t]["et"] >= 74 and _on_win_side: rsn = None
                    if rsn:
                        pnl = (bid - state[t]["et"]) * q - (fee(state[t]["et"], q) + fee(bid, q))
                        sell_px = bid if rsn in ("TARGET_97C", "RATCHET_WIN") else max(1, bid - 1)
                        api.place_order(t, sd, "sell", q, sell_px)
                        with open(LOG_PATH, "a") as f:
                            f.write(json.dumps({"ts": now, "event": "EXIT", "reason": rsn, "ticker": t, "side": sd, "qty": q, "entry": state[t]["et"], "exit": bid, "pnl": pnl, "net_pnl": pnl, "mode": st.get("mode", "ACTIVE")}) + "\n")
                        print(f"[EXIT][{st.get('mode','ACTIVE')}] {rsn} {t} @{bid}c ({pnl:+.1f}c)", flush=True)
                        wl[0] += 1 if pnl > 0 else 0; wl[1] += 1 if pnl <= 0 else 0; wl[2] += pnl
                        cd[t] = now + 900
                        if rsn not in ("STRIKE_LOSS", "CAT_STOP"): cd[t] = now + 15
                        state.pop(t, None); lbal = 0.0

                _best_cand = None
                for m in mkts:
                    ask = 0; z = 0.0; fv = 0.0
                    if pend: break
                    t = m["ticker"]; c = next((x for x in COINS if x in t.upper()), "BTC"); md = mkt_data.get(c, {})
                    yb, ya, nb, na, obi = qts(obs.get(t, {})); rem_s = rem(m); sp, sk = md.get("sp", 0), float(m.get("floor_strike") or 0)
                    if yb <= 0 and nb <= 0 or t in state or (t in cd and now < cd[t]) or sp <= 0 or sk <= 0: continue
                    
                    _sk_tmp = float(m.get("floor_strike") or 0)
                    _sp_tmp = float((mkt_data.get(c) or {}).get("sp", 0))
                    _fv_y = 50.0 if _sk_tmp <= 0 or _sp_tmp <= 0 else 100.0 * 0.5 * (1 + math.erf(((_sp_tmp - _sk_tmp) / (_sp_tmp * 0.001 + 1e-6)) / math.sqrt(2 * (rem_s / 900.0 + 0.01))))
                    _ed_y = _fv_y - ya if ya > 0 else -99; _ed_n = (100.0 - _fv_y) - na if na > 0 else -99
                    sd = "yes" if (_ed_y >= _ed_n and _ed_y > -5) else ("no" if _ed_n > -5 else None)
                    if not sd: continue
                    bid, ask = (yb, ya) if sd == "yes" else (nb, na)
                    btc = mkt_data.get("BTC", {})
                    _sp = json.loads(open("strategy_params.json").read()) if os.path.exists("strategy_params.json") else {}
                    _sm = (_sp.get("strat_mode") or "AUTO").upper()
                    _bvel = float((btc or {}).get("vel", 0))
                    _sk_dist = abs(sp - sk) / sp * 100.0 if sp > 0 and sk > 0 else 9.9
                    _ok_r = (46 <= ask <= 74 and ((sd == "yes" and 52 <= md["rsi"] <= 84) or (sd == "no" and 16 <= md["rsi"] <= 48)))
                    _ok_m = (36 <= ask <= 58 and ((sd == "yes" and md["rsi"] <= 46) or (sd == "no" and md["rsi"] >= 54)))
                    _ok_l = (rem_s <= 240 and 74 <= ask <= 90 and ((sd == "yes" and sp > sk) or (sd == "no" and sp < sk)))
                    _ok_g = (c != "BTC" and 44 <= ask <= 74 and ((sd == "yes" and _bvel >= 0.015) or (sd == "no" and _bvel <= -0.015)))
                    _ok_s = (44 <= ask <= 62 and _sk_dist <= 0.12 and ((sd == "yes" and obi >= 0.10) or (sd == "no" and obi <= -0.10)))
                    _strat_hit = _ok_r if _sm=="RUNNER" else (_ok_m if _sm=="MICRO_SCALP" else (_ok_l if _sm=="LATE_LOCK" else (_ok_g if _sm=="LEADER_LAG" else (_ok_s if _sm=="STRIKE_SNIPE" else (_ok_r or _ok_m or _ok_l or _ok_g or _ok_s)))))
                    _ok_val = (40 <= ask <= 88 and (fv - ask) >= 4.0)
                    if not (_strat_hit or _ok_val): continue
                    if _sp.get("strat_mode", "AUTO") != "AUTO":
                        md["strat"] = _sp["strat_mode"]
                    else:
                        md["strat"] = "LATE_LOCK" if (rem_s <= 120 and 82 <= ask <= 91) else ("MICRO_SCALP" if (120 < rem_s <= 360 and 35 <= ask <= 65) else ("RUNNER" if (rem_s > 360 and 30 <= ask <= 62) else ""));
                    if (ask - bid) > (1 if ask < 65 else 2) or not md["strat"]: continue
                if ask < 65:
                    _tr_ok = (sd == "yes" and md.get("e9", 0) > md.get("e21", 0) and md.get("rsi", 50) >= 52) or (sd == "no" and md.get("e9", 0) < md.get("e21", 0) and md.get("rsi", 50) <= 48)
                    if not _tr_ok or (fv - ask) < 3.0: continue

                    # Filters: Trend + BTC Lead-Lag + Agree
                    

                    # Fair Value Mispricing
                    vol_pct = max(0.12, (max(sp_hist[c]) - min(sp_hist[c])) / sp * 100.0 if len(sp_hist[c]) >= 4 else 0.15)
                    sp_hist[c].append(sp)
                    z = (sp - sk) / (sp * vol_pct / 100.0 + 1e-6) * (1 if sd == "yes" else -1)
                    fv = 100.0 * 0.5 * (1 + math.erf(z / math.sqrt(2 * (rem_s / 900.0 + 0.01))))
                    _ed = fv - ask
                    if ask > 0 and (_best_cand is None or _ed > _best_cand[0]): _best_cand = (_ed, t, sd, ask, fv, rem_s)
                    _sp = json.loads(open("strategy_params.json").read()) if os.path.exists("strategy_params.json") else {}

                    # R/R Gate
                    rt_fee = fee(ask, 1) + fee(max(1, ask-10), 1)
                    _sp_rr = json.loads(open("strategy_params.json").read()) if os.path.exists("strategy_params.json") else {}
                    if (97 - ask - rt_fee) / (10 + rt_fee) < _sp_rr.get("rr_min", 0.45): continue

                    # Dynamic Sizing
                    p_base = 0.15 + 0.20 * (min(1.0, abs(obi) + abs(z)/3.0))
                    max_q = max(1, int((bal - 5) // (ask + 6)))
                    alloc = bal * p_base * perf_weights.get(c, 1.0); cost = ask + 6; q_sz = max(1, min(max_q, int(alloc // cost)))
                    if bal < (ask + 3) * q_sz + 2 or len(pos) >= 3: continue
             
                    hl=list(sp_hist[c])[-8:]; md["vel"]=((hl[-1]-hl[0])/hl[0]*100.0) if len(hl)>=2 and hl[0]>0 else 0.0
                    md["chart"]="->".join(str(round(x,4)) for x in list(sp_hist[c])[-8:])
                    md["sk_pct"]=((sp-sk)/sk*100.0) if sk>0 else 0.0
                    ema_gap = abs(md.get("e9", 0) - md.get("e21", 0)) / md.get("e21", 1) * 100.0 if md.get("e21", 0) > 0 else 0.0
                    md["regime"] = "QUIET" if vol_pct < 0.08 else ("TRENDING" if ema_gap >= 0.12 else "CHOPPY")
                    _sp = json.loads(open("strategy_params.json").read()) if os.path.exists("strategy_params.json") else {}
                    if c not in _sp.get("active_coins", COINS): continue
                    _mx = 91 if (rem_s <= 240 and fv - ask >= 2.0) else _sp.get("max_ask", 86)
                    # if ask < _sp.get("min_ask", 38) or ask > _mx: continue  # Unblocked all strategy ranges
                    if fv - ask < (_sp.get("btc_edge", 2.0) if c == "BTC" else _sp.get("alt_edge", 0.8)): continue
                    if sd not in ("yes", "no"): continue
                    ok_ai, rsn_ai, ai_cfg = ai_gatekeeper(t, c, sd, ask, fv, rem_s, md, btc, obi, LOG_PATH)
                    if not ok_ai:
                        print(f"[AI VETO] {t} ({(sd or "").upper()}) @{ask}c | {rsn_ai}", flush=True)
                        cd[t] = now + 15
                        continue
                    print(f"[AI APPROVE] {t} | {rsn_ai}", flush=True)
                    r = api.place_order(t, sd, "buy", q_sz, ask)
                    oid = r.get("order", {}).get("order_id") or r.get("order_id") or r.get("id")
                    if oid:
                        pend = {"id": oid, "t": t, "c": c, "sd": sd, "sk": sk, "mode": md.get("strat", "RUNNER"), "px": ask, "q": q_sz, "ts": now, "ai_cfg": ai_cfg}
                        globals()["_ltrade_ts"] = now
                        print(f"[BUY] {t} ({(sd or "").upper()}) {q_sz}x @{ask}c | FV:{fv:.1f} | RSI:{md['rsi']:.1f}", flush=True)
                        lbal = 0.0; break

                        q_str = " ".join(f"{k}:{int(mkt_data.get(k,{}).get('sp',0))}" for k in COINS if mkt_data.get(k,{}).get('sp',0)>0)
                    if now - globals().get("_lscan", 0) >= 15.0:
                        globals()["_lscan"] = now
                        _sp_s = json.loads(open("strategy_params.json").read()) if os.path.exists("strategy_params.json") else {}
                        _pxs = " ".join(f"{k}:{int(mkt_data.get(k,{}).get('sp',0))}" for k in COINS if mkt_data.get(k,{}).get('sp',0)>0)
                        print(f"[SCAN] Bal:${bal/100:.2f} | Pos:{len(pos)} | Ask>={_sp_s.get('min_ask',38)}c Edge:{_sp_s.get('btc_edge',2.0)}/{_sp_s.get('alt_edge',0.8)} | {_pxs}", flush=True)
                if now - globals().get("_ladapt", 0) >= 2.0 and os.path.exists("strategy_params.json"):
                    globals()["_ladapt"] = now
                    try:
                        _cp = json.loads(open("strategy_params.json").read())
                        _v = float((mkt_data.get("BTC") or {}).get("vol", 0.08))
                        # In quiet markets (_v < 0.10%), demand high-prob 68c-86c setups; in active moves, allow 52c-84c
                        _cp["min_ask"] = 68 if _v < 0.10 else 52
                        _cp["max_ask"] = 86
                        _cp["btc_edge"] = 1.5 if _v < 0.10 else 2.2
                        _cp["alt_edge"] = 0.6 if _v < 0.10 else 1.0
                        _cp["rr_min"] = 0.12
                        _cp["ratchet_add"] = 4
                        _cp["trail_cents"] = 2
                        _cp["stop_cents"] = 6
                        open("strategy_params.json", "w").write(json.dumps(_cp, indent=2) + "\n")
                    except Exception: pass
                if _best_cand and now - globals().get("_ltop", 0) >= 10.0:
                    globals()["_ltop"] = now
                    _be, _bt, _bsd, _ba, _bfv, _brem = _best_cand
                    print(f"[TOP] {_bt} ({(_bsd or '').upper()}) Ask:{_ba}c FV:{_bfv:.1f}c Edge:{_be:+.1f}c | Rem:{int(_brem)}s", flush=True)
                if now - lba >= 0.5:
                    q_str = " ".join(f"{k}:{int(mkt_data.get(k,{}).get('sp',0))}" for k in COINS if mkt_data.get(k,{}).get('sp',0)>0)
                    mv = " ".join(f"{c}:{mkt_data[c]['sp']:.4f}" if c in ("XRP", "DOGE") else f"{c}:{int(round(mkt_data[c]['sp']))}" for c in COINS)
                    print(f"[TIME] Cash:${bal/100:.2f} | W:{wl[0]}/L:{wl[1]} ({wl[2]:+.0f}c) | {mv} | Pos:{len(pos)}", flush=True)
                    lba = now
                time.sleep(0.25)
            except KeyboardInterrupt: break
            except Exception as e:
                print(f"[ERR] {type(e).__name__}: {e}\n{auto_hint(e, traceback.format_exc())}", flush=True)
                time.sleep(1.5)

if __name__ == "__main__": main()
