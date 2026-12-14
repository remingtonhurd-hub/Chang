from strategy_ai import ask_gemini
import os, sys, json, time, math, re, traceback, requests
from concurrent.futures import ThreadPoolExecutor
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from client import KalshiClient

BASE = Path(__file__).resolve().parent
CFG_PATH, LOG_PATH = BASE / "config.json", BASE / "trades.jsonl"
STRAT_CFG = {
    "STRIKE_DEFEND_LATE":    {"min_ask": 60, "max_ask": 84, "min_edge": 2.2, "min_obi": 0.05, "stop": 4, "cushion": 3, "target": 94},
    "THETA_HARVEST":         {"min_ask": 62, "max_ask": 78, "min_edge": 2.5, "min_obi": 0.04, "stop": 4, "cushion": 3, "target": 90},
    "ACCEL_IMPULSE":         {"min_ask": 25, "max_ask": 78, "min_edge": 2.5, "min_obi": 0.25, "stop": 4, "cushion": 4, "target": 94},
    "CROSS_TF_ARB":          {"min_ask": 30, "max_ask": 76, "min_edge": 4.2, "min_obi": 0.08, "stop": 3, "cushion": 3, "target": 88},
    "MEAN_REVERSION":        {"min_ask": 25, "max_ask": 72, "min_edge": 2.5, "min_obi": 0.10, "stop": 3, "cushion": 3, "target": 86},
    "MAKER_SPREAD_CAPTURE":  {"min_ask": 22, "max_ask": 78, "min_edge": 2.5, "min_obi": 0.05, "stop": 3, "cushion": 3, "target": 86},
    "BTC_LEADER_SYMPATHY":   {"min_ask": 28, "max_ask": 78, "min_edge": 2.8, "min_obi": 0.06, "stop": 4, "cushion": 4, "target": 92},
    "OBI_WALL_IMBALANCE":    {"min_ask": 25, "max_ask": 78, "min_edge": 2.0, "min_obi": 0.35, "stop": 3, "cushion": 3, "target": 88},
    "DISCOUNT_VALUE_BOUNCE": {"min_ask": 20, "max_ask": 42, "min_edge": 5.0, "min_obi": 0.06, "stop": 4, "cushion": 4, "target": 85},
    "EMA_CROSS_IGNITION":    {"min_ask": 30, "max_ask": 78, "min_edge": 2.2, "min_obi": 0.08, "stop": 5, "cushion": 4, "target": 93},
    "VOLATILITY_SURGE":      {"min_ask": 25, "max_ask": 78, "min_edge": 3.5, "min_obi": 0.10, "stop": 5, "cushion": 5, "target": 95},
    "1H_TREND_RIDER":        {"min_ask": 25, "max_ask": 82, "min_edge": 2.2, "min_obi": 0.06, "stop": 6, "cushion": 5, "target": 96},
    "MOMENTUM_BREAKOUT":     {"min_ask": 30, "max_ask": 80, "min_edge": 2.5, "min_obi": 0.08, "stop": 5, "cushion": 4, "target": 94},
    "MID_LATE_VALUE":         {"min_ask": 30, "max_ask": 59, "min_edge": 10.0, "min_obi": 0.0,  "stop": 6, "cushion": 3, "target": 90},
    "RUNNER":                {"min_ask": 30, "max_ask": 82, "min_edge": 2.5, "min_obi": 0.08, "stop": 5, "cushion": 4, "target": 95},
}
COINS = ["BTC", "ETH", "SOL", "XRP"]
DOT = chr(46)
GEMINI_URL = f"https://generativelanguage{DOT}googleapis{DOT}com/v1beta/models/gemini-3.1-flash-lite:generateContent"
KRAKEN_BASE = f"https://api{DOT}kraken{DOT}com/0/public/Ticker?pair="
CB_BASE = f"https://api{DOT}exchange{DOT}coinbase{DOT}com/products/"

def fee(px, q=1):
    return math.ceil(0.07 * q * (px / 100.0) * (1.0 - px / 100.0) * 100.0)

def rem_sec(m):
    exp = m.get("close_time") or m.get("expiration_time")
    return 999 if not exp else max(0.0, (datetime.fromisoformat(exp.replace("Z", "+00:00")) - datetime.now(timezone.utc)).total_seconds())

def cta(ob):
    b = ob.get("orderbook_fp") or ob.get("orderbook") or ob
    y = sorted([(int(round(float(p)*100)), int(float(q))) for p, q in b.get("yes_dollars", []) if float(q) > 0])
    n = sorted([(int(round(float(p)*100)), int(float(q))) for p, q in b.get("no_dollars", []) if float(q) > 0])
    yb, nb = (y[-1][0] if y else 0), (n[-1][0] if n else 0)
    ya, na = ((100 - nb) if nb else (100 - yb if yb else 100)), ((100 - yb) if yb else (100 - nb if nb else 100))
    yv, nv = sum(q for _, q in y[-3:]), sum(q for _, q in n[-3:])
    return yb, ya, nb, na, ((yv - nv) / (yv + nv) if (yv + nv) > 0 else 0.0)

def ema(d, p):
    if not d: return 0.0
    a, r = 2.0 / (p + 1), d[0]
    for x in d[1:]: r = a * x + (1 - a) * r
    return r

def rsi(d, p=14):
    if len(d) < p + 1: return 50.0
    dl = [d[i] - d[i-1] for i in range(1, len(d))]
    g, l = [x if x > 0 else 0 for x in dl], [-x if x < 0 else 0 for x in dl]
    ag, al = sum(g[:p]) / p, sum(l[:p]) / p
    for i in range(p, len(dl)):
        ag, al = (ag * (p - 1) + g[i]) / p, (al * (p - 1) + l[i]) / p
    return 100.0 if al == 0 else 100.0 - (100.0 / (1.0 + ag / al))

def get_market_data(coins, last_data, pool):
    res = {}
    km = {"BTC": "XXBTZUSD", "ETH": "XETHZUSD", "SOL": "SOLUSD", "XRP": "XXRPZUSD", "DOGE": "XDGUSD"}
    try: kr = requests.get(KRAKEN_BASE + ",".join(km.values()), timeout=2.0).json().get("result", {})
    except Exception: kr = {}
    def fc(c):
        pr = f"{c}-USD"
        cb = 0.0
        try: cb = float(requests.get(f"{CB_BASE}{pr}/ticker", timeout=1.5).json().get("price", 0))
        except Exception: pass
        try:
            c2 = sorted(requests.get(f"{CB_BASE}{pr}/candles?granularity=60", timeout=1.5).json(), key=lambda x: x[0])[-30:]
            cl = [float(x[4]) for x in c2]
            return c, cb, ema(cl[-15:], 9), ema(cl, 21), rsi(cl, 14)
        except Exception: return c, cb, 0.0, 0.0, 50.0
    for c, cb, e9, e21, r14 in pool.map(fc, coins):
        ks = float(kr[km[c]]["c"][0]) if km.get(c) in kr else 0.0
        px = [p for p in (cb, ks) if p > 0]
        sp = sum(px) / len(px) if px else 0.0
        ag = True
        if c in last_data and cb > 0 and ks > 0:
            lc, lk = last_data[c].get("cb", 0), last_data[c].get("kr", 0)
            if lc > 0 and lk > 0: ag = ((cb - lc) * (ks - lk)) >= 0
        res[c] = {"sp": sp, "cb": cb, "kr": ks, "e9": e9, "e21": e21, "rsi": r14, "agree": ag}
    return res

def load_state():
    cd, fills = {}, {}
    if not LOG_PATH.exists(): return cd, fills
    for ln in open(LOG_PATH, errors="ignore"):
        try:
            d = json.loads(ln)
            if d.get("event") == "EXIT" and (float(d.get("pnl", 0)) < 0 or d.get("reason") in ("STRIKE_LOSS", "HARD_FLOOR")):
                cd[d.get("ticker")] = float(d.get("ts", 0)) + 15
            elif d.get("event") == "FILL":
                fills[d.get("ticker")] = int(d.get("entry", 0))
        except Exception: pass
    return cd, fills

def ai_gatekeeper(ticker, coin, side, ask, fv, rem_s, md, btc, obi):
    key = os.environ.get("GEMINI_API_KEY", "").strip()
    if not key: return False, "NO_KEY", {"stop": 5, "ratchet": 3, "target": 94}
    ex = [json.loads(ln) for ln in open(LOG_PATH, errors="ignore") if '"EXIT"' in ln] if LOG_PATH.exists() else []
    rec = [f"{d.get('ticker')}({d.get('reason')}){d.get('pnl',0):+.0f}c" for d in ex[-5:]]
    c_ex = [e for e in ex if e.get("ticker", "").startswith(f"KX{coin}")]
    tape = f"All:{sum(1 for e in ex if e.get('pnl',0)>0)}W-{sum(1 for e in ex if e.get('pnl',0)<=0)}L | {coin}:{sum(1 for e in c_ex if e.get('pnl',0)>0)}W-{sum(1 for e in c_ex if e.get('pnl',0)<=0)}L"
    prompt = chr(10).join([
        'Kalshi 15m binary trader. Reply ONLY JSON: {"ok": bool, "stop": int(4..7), "ratchet": int(2..5), "target": int(88..97), "reason": "short"}',
        "VETO if momentum/OBI opposes side or recent losses repeat. Tighter stop(4-5)/ratchet(2-3) in CHOPPY; wider(6-7/4/95) in TRENDING.",
        f"{ticker} {side.upper()} @{ask}c FV:{fv:.1f}c Rem:{int(rem_s)}s | Spot:{md.get('sp',0)} EMA:{md.get('e9',0):.2f}/{md.get('e21',0):.2f} RSI:{md.get('rsi',50):.1f} OBI:{obi:.2f} | Regime:{md.get('regime')} | {tape} | Last:{rec}"
    ])
    try:
        r = requests.post(GEMINI_URL, headers={"x-goog-api-key": key}, json={"contents": [{"parts": [{"text": prompt}]}], "generationConfig": {"temperature": 0.1, "maxOutputTokens": 80}}, timeout=6.0)
        if r.status_code == 429:
                    recent_c = [e for e in ex[-35:] if e.get("coin") == coin]
                    c_wr = (sum(1 for e in recent_c if float(e.get("pnl", 0)) > 0) / len(recent_c)) if len(recent_c) >= 6 else 0.52
                    min_ed = 2.0 if c_wr >= 0.50 else 3.5
                    if edge >= min_ed:
                        return True, f"SELF_LEARN_OK(WR:{c_wr:.0%})", {"stop": 9, "ratchet": 6, "target": 92}
                    return False, "AI_429_SKIP", {"stop": 9, "ratchet": 6, "target": 92}
        raw = r.json()["candidates"][0]["content"]["parts"][0]["text"].strip()
        mj = re.search(r"\{.*\}", raw, re.DOTALL)
        if mj:
            da = json.loads(mj.group(0))
            cfg = {"stop": max(4, min(7, int(da.get("stop", 5)))), "ratchet": max(2, min(5, int(da.get("ratchet", 3)))), "target": max(88, min(97, int(da.get("target", 94))))}
            return bool(da.get("ok", False)), f"{str(da.get('reason',''))[:45]} [S:{cfg['stop']} R:+{cfg['ratchet']} T:{cfg['target']}]", cfg
        return False, "AI_PARSE_VETO", {"stop": 5, "ratchet": 3, "target": 94}
    except Exception as e:
        return False, f"AI_ERR({type(e).__name__})", {"stop": 5, "ratchet": 3, "target": 94}

def run():
    cfg = json.loads(CFG_PATH.read_text()) if CFG_PATH.exists() else {}
    cli = KalshiClient(cfg["api_key_id"], cfg["private_key_path"])
    cd, fills = load_state()
    state_file = Path("active_state.json")
    try:
        state = json.loads(state_file.read_text()) if state_file.exists() else {}
    except Exception:
        state = {}
    pend, mkt_map, last_data = None, {}, {}
    sp_hist = {c: deque(maxlen=30) for c in COINS}
    last_mkt_t = last_bal_t = 0
    bal = cli.get_balance_cents()
    print("[RUNNER CLEAR] Unified Clean Engine | High-Conviction + Per-Trade Gemini Exits", flush=True)
    with ThreadPoolExecutor(max_workers=10) as pool:
        while True:
            try:
                now = time.time()
                try:
                    state_file.write_text(json.dumps(state))
                except Exception:
                    pass
                if now - last_bal_t > 12.0:
                    try:
                        bal, last_bal_t = cli.get_balance_cents(), now
                    except Exception:
                        last_bal_t = now + 8.0
                if now - last_mkt_t > 8 or not mkt_map: mkt_map = {m["ticker"]: m for c in COINS for m in cli.get_open_markets(f"KX{c}15M")}; last_mkt_t = now
                pos = [p for p in cli.get_positions() if abs(float(p.get("position_fp") or p.get("position") or 0)) >= 1.0]
                act = set()
                for p in pos:
                    t = p.get("ticker")
                    if not t: continue
                    act.add(t)
                    rq = float(p.get("position_fp") or p.get("position") or 0)
                    q, sd = int(round(abs(rq))), ("yes" if rq > 0 else "no")
                    yb, ya, nb, na, _ = cta(cli.get_orderbook(t))
                    bid = yb if sd == "yes" else nb
                    if bid <= 0: continue
                    ca = next((c for c in COINS if t.upper().startswith(f"KX{c}")), t.split("-")[0])
                    if not state.get(t):
                        ac = (pend or {}).get("ai_cfg") or {}
                        ep = fills.get(t, 0) if fills.get(t, 0) > 0 else bid
                        state[t] = {"c": ca, "sd": sd, "sk": float(mkt_map.get(t, {}).get("floor_strike") or 0), "mode": (pend or {}).get("mode", "RUNNER"), "et": ep, "q": q, "pk": max(ep, bid), "fl": ep - max(ac.get("stop", 8), 8), "rt": max(ac.get("ratchet", 6), 6), "tp": max(ac.get("target", 94), 92), "gt": None}
                        if pend and pend.get("t") == t:
                            open(LOG_PATH, "a").write(json.dumps({"ts": now, "event": "FILL", "ticker": t, "side": sd, "qty": q, "entry": ep}) + "\n")
                            print(f"[FILL] {t} ({sd.upper()}) {q}x @{ep}c | S:{state[t]['fl']}c R:+{state[t]['rt']}c T:{state[t]['tp']}c", flush=True)
                            pend, last_bal_t = None, 0.0
                    state[t]["pk"] = max(state[t]["pk"], bid)
                    min_win_px = state[t]["et"] + fee(state[t]["et"], 1) + fee(bid, 1) + state[t].get("rt", 4)
                    if state[t]["pk"] >= min_win_px + 2:
                        state[t]["fl"] = max(state[t]["fl"], min_win_px, state[t]["pk"] - 6)
                        if not state[t]["gt"]: state[t]["gt"] = now
                    mom_up = (sd == "yes" and last_data.get(ca, {}).get("e9", 0) > last_data.get(ca, {}).get("e21", 0)) or (sd == "no" and last_data.get(ca, {}).get("e9", 0) < last_data.get(ca, {}).get("e21", 0))
                    if state[t].get("card") != "RUNNER" and state[t]["pk"] >= state[t]["et"] + 4 and mom_up:
                        if state[t].get("tp_oid"):
                            try: cli.cancel_order(state[t]["tp_oid"])
                            except Exception: pass
                        state[t].update({"card": "RUNNER", "tp": 95, "tp_oid": None})
                        print(f"[HANDOFF -> RUNNER] {t} ({sd.upper()}) | Floor:{state[t]['fl']}c -> Target:95c", flush=True)
                    spn = last_data.get(ca, {}).get("sp", 0)
                    wrong_side = spn > 0 and state[t]["sk"] > 0 and ((sd == "yes" and spn < state[t]["sk"]) or (sd == "no" and spn > state[t]["sk"]))
                    rsn = None
                    if ("15M" in t and rem_sec(mkt_map.get(t, {})) <= 75): rsn = "PRE_EXP_EXIT"
                    elif bid >= state[t]["tp"] and not mom_up: rsn = "TARGET_WIN"
                    elif state[t]["gt"] and bid <= state[t]["fl"]: rsn = "RATCHET_WIN"
                    elif (wrong_side and bid <= state[t]["fl"]) or bid <= state[t]["et"] - 9: rsn = "HARD_FLOOR" if not wrong_side else "STRIKE_BREAK"
                    if rsn:
                        pnl = (bid - state[t]["et"]) * q - fee(state[t]["et"], q) - fee(bid, q)
                        cli.place_order(t, sd, "sell", q, bid if rsn in ("TARGET_WIN", "RATCHET_WIN") else max(1, bid - 2))
                        open(LOG_PATH, "a").write(json.dumps({"ts": now, "event": "EXIT", "ticker": t, "reason": rsn, "card": state[t].get("card", "AUTO"), "side": sd, "qty": q, "entry": state[t]["et"], "exit": bid, "pnl": pnl}) + "\n")
                        print(f"[EXIT] {t} ({rsn}) | {state[t]['et']}c->{bid}c | PnL:{pnl:+.1f}c", flush=True)
                        if pnl < 0 or rsn in ("STRIKE_LOSS", "HARD_FLOOR"): cd[t] = now + 15
                        state.pop(t, None); last_bal_t = 0.0
                for k in list(state):
                    if k not in act: state.pop(k, None)
                if pend and now - pend["ts"] > 12.0:
                    try: cli.cancel_order(pend["id"])
                    except Exception: pass
                    pend = None
                last_data = get_market_data(COINS, last_data, pool)
                btc = last_data.get("BTC", {})
                ac_set = {"ETH", "SOL", "DOGE", "XRP"}
                best = None
                for c in COINS:
                    if c not in ac_set: continue
                    md = last_data.get(c, {}); sp = md.get("sp", 0)
                    if sp <= 0: continue
                    sp_hist[c].append(sp)
                    vp = max(0.12, (max(sp_hist[c]) - min(sp_hist[c])) / sp * 100.0 if len(sp_hist[c]) >= 4 else 0.15)
                    eg = abs(md.get("e9", 0) - md.get("e21", 0)) / md["e21"] * 100.0 if md.get("e21", 0) > 0 else 0.0
                    md["vol"], md["regime"] = round(vp, 3), ("QUIET" if vp < 0.08 else ("TRENDING" if eg >= 0.12 else "CHOPPY"))
                    mkts = sorted([m for m in mkt_map.values() if m.get("ticker", "").startswith(f"KX{c}") and 20 <= rem_sec(m) <= 900], key=rem_sec)
                    if not mkts: continue
                    m = mkts[0]; t, sk, rs = m.get("ticker"), float(m.get("floor_strike") or 0), rem_sec(m)
                    if sk <= 0 or t in state or cd.get(t, 0) > now: continue
                    yb, ya, nb, na, obi = cta(cli.get_orderbook(t))
                    for sd, bid, ask in (("yes", yb, ya), ("no", nb, na)):
                        if not md.get("agree") or bid <= 0 or (ask - bid) > 4: continue
                        if t in state and (state[t]["sd"] != sd or state[t]["et"] < 65 or bid < state[t]["et"] + 5): continue
                        entry_px = (bid + 1) if (ask - bid) >= 2 else ask
                        is_maker = entry_px < ask
                        z = ((sp - sk) / (sp * vp / 100.0 + 1e-6)) * (1 if sd == "yes" else -1)
                        fv = 100.0 * 0.5 * (1.0 + math.erf(z / math.sqrt(2.0 * (rs / (3600.0 if "1H" in t else 900.0) + 0.01))))
                        ed = fv - entry_px
                        rv, eu, ed_f = md.get("rsi", 50), md.get("e9", 0) > md.get("e21", 0), md.get("e9", 0) < md.get("e21", 0)
                        d1 = sp - md.get("psp", sp); d2 = md.get("psp", sp) - md.get("ppsp", sp)
                        vo = (sd == "yes" and d1 >= 0) or (sd == "no" and d1 <= 0)
                        acc = (sd == "yes" and d1 > 0 and d1 >= d2) or (sd == "no" and d1 < 0 and d1 <= d2)
                        dc = ((sp - sk) / sp) if sd == "yes" else ((sk - sp) / sp)
                        bu = btc.get("e9", 0) > btc.get("e21", 0) and btc.get("rsi", 50) >= 56
                        bd = btc.get("e9", 0) < btc.get("e21", 0) and btc.get("rsi", 50) <= 44
                        card = ""
                        if rs <= 180 and dc >= 0.0008: card = "STRIKE_DEFEND_LATE"
                        elif 180 < rs <= 420 and dc >= 0.0006 and md.get("regime") == "CHOPPY": card = "THETA_HARVEST"
                        elif acc: card = "ACCEL_IMPULSE"
                        elif "15M" in t and vo and ((sd == "yes" and eu) or (sd == "no" and ed_f)): card = "CROSS_TF_ARB"
                        elif md.get("regime") == "CHOPPY" and ((sd == "yes" and rv <= 30) or (sd == "no" and rv >= 70)): card = "MEAN_REVERSION"
                        elif is_maker and (ask - bid) >= 2: card = "MAKER_SPREAD_CAPTURE"
                        elif c != "BTC" and ((sd == "yes" and bu) or (sd == "no" and bd)): card = "BTC_LEADER_SYMPATHY"
                        elif vo and abs(obi) >= 0.35: card = "OBI_WALL_IMBALANCE"
                        elif 20 <= entry_px <= 42 and vo and ((sd == "yes" and eu) or (sd == "no" and ed_f)): card = "DISCOUNT_VALUE_BOUNCE"
                        elif vo and ((sd == "yes" and eu and 51 <= rv <= 62) or (sd == "no" and ed_f and 38 <= rv <= 49)): card = "EMA_CROSS_IGNITION"
                        elif vp >= 0.22 and vo and ((sd == "yes" and eu) or (sd == "no" and ed_f)): card = "VOLATILITY_SURGE"
                        elif "1H" in t and rs >= 600 and vo and ((sd == "yes" and eu and rv >= 52) or (sd == "no" and ed_f and rv <= 48)): card = "1H_TREND_RIDER"
                        elif vo and ((sd == "yes" and eu and rv >= 53) or (sd == "no" and ed_f and rv <= 47)) and dc >= 0.0004: card = "MOMENTUM_BREAKOUT"
                        elif 180 <= rs <= 360 and 30 <= entry_px <= 59 and ed >= 10.0: card = "MID_LATE_VALUE"
                        if not card: continue
                        sc = STRAT_CFG[card]
                        if not (sc["min_ask"] <= entry_px <= sc["max_ask"]): continue
                        if ed < sc["min_edge"]: continue
                        if not ((sd == "yes" and obi >= sc["min_obi"]) or (sd == "no" and obi <= -sc["min_obi"])): continue
                        c_hist = [json.loads(l) for l in open(LOG_PATH, errors="ignore") if f'"card": "{card}"' in l and '"EXIT"' in l] if LOG_PATH.exists() else []
                        c_bonus = 2.0 if (len(c_hist) >= 3 and sum(1 for x in c_hist if float(x.get("pnl", 0)) > 0) / len(c_hist) >= 0.65) else (-2.0 if (len(c_hist) >= 3 and sum(1 for x in c_hist if float(x.get("pnl", 0)) > 0) / len(c_hist) < 0.40) else 0.0)
                        mdc = dict(md); mdc["strat"] = card
                        s_hist = [json.loads(l) for l in open(LOG_PATH, errors="ignore") if f'"strat": "{card}"' in l and '"EXIT"' in l] if LOG_PATH.exists() else []
                        s_bonus = 2.5 if (len(s_hist) >= 3 and sum(1 for x in s_hist if float(x.get("pnl", 0)) > 0) / len(s_hist) >= 0.55) else (-2.5 if (len(s_hist) >= 3 and sum(1 for x in s_hist if float(x.get("pnl", 0)) > 0) / len(s_hist) < 0.40) else 0.0)
                        score = ed + (1.5 if is_maker else 0.0) + c_bonus + s_bonus
                        if best is None or score > best[0]: best = (score, ed, t, c, sd, sk, entry_px, fv, rs, obi, mdc, is_maker)
                if best and not pend and len(pos) < 3:
                    score, ed, t, c, sd, sk, ask, fv, rs, obi, md, is_maker = best; st = md.get("strat", "AUTO")
                    if ask > 61:
                        cd[t] = now + 10
                        continue
                    print(f"[TOP] {t} ({sd.upper()}) Ask:{ask}c FV:{fv:.1f}c Edge:{ed:+.1f}c | Rem:{int(rs)}s", flush=True)
                    if 55 <= ask <= 78 and rs >= 180 and bal >= ask + fee(ask, 1) + 2:
                        pass  # Global 55-78 override removed
                        ok_ai, rsn_ai, ai_cfg = ask_gemini(t, c, sd, ask, fv, rs, md, btc, obi, str(LOG_PATH))
                        if not ok_ai:
                            print(f"[AI VETO] {t} ({sd.upper()}) @{ask}c | {rsn_ai}", flush=True)
                            cd[t] = now + (45 if ("429" in str(rsn_ai) or "QUOTA" in str(rsn_ai)) else 15)
                        else:
                            print(f"[AI APPROVE] {t} | {rsn_ai}", flush=True)
                            ex_recent = [json.loads(l) for l in open(LOG_PATH, errors="ignore") if '"EXIT"' in l][-10:] if LOG_PATH.exists() else []
                            w_streak = 0
                            for x in reversed(ex_recent):
                                if float(x.get("pnl", 0)) > 0: w_streak += 1
                                else: break
                            max_sz = max(1, int((bal * 0.22) // max(ask, 1)))
                            base_sz = 3 if (w_streak >= 2 and ed >= 8.0 and bal >= 1000) else (2 if ((w_streak >= 1 or ask >= 58) and bal >= 1000) else 1)
                            sz = min(base_sz, max_sz); res = cli.place_order(t, sd, "buy", sz, ask)
                            oid = res.get("order", {}).get("order_id") or res.get("order_id")
                            if oid:
                                pend = {"id": oid, "t": t, "c": c, "sd": sd, "sk": sk, "mode": st, "px": ask, "q": sz, "ts": now, "card": md.get("strat", "AUTO"), "ai_cfg": ai_cfg}
                                print(f"[BUY] {t} ({sd.upper()}) {sz}x @{ask}c | Mode:{st} | RSI:{md.get('rsi',50):.1f}", flush=True)
                ex_all = [json.loads(ln) for ln in open(LOG_PATH, errors="ignore") if '"EXIT"' in ln] if LOG_PATH.exists() else []
                wc = sum(1 for e in ex_all if float(e.get("pnl", 0)) > 0)
                nc = sum(float(e.get("pnl", 0)) for e in ex_all)
                ps = " ".join(f"{c}:{last_data[c]['sp']:.4f}" if c == "DOGE" else f"{c}:{last_data[c]['sp']:.2f}" for c in COINS if last_data.get(c, {}).get("sp", 0) > 0)
                print(f"[TICK] Cash:${bal/100:.2f} | Pos:{len(pos)} | W/L:{wc}/{len(ex_all)-wc} ({nc:+.0f}c) | {ps}", flush=True)
                time.sleep(1.0)
            except KeyboardInterrupt: break
            except Exception as e:
                print(f"[ERR] {type(e).__name__}: {e}\n{traceback.format_exc()}", flush=True)
                time.sleep(2.0)

if __name__ == "__main__":
    run()
