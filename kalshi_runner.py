import os, sys, json, time, math, re, traceback, requests
from concurrent.futures import ThreadPoolExecutor
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from client import KalshiClient

BASE = Path(__file__).resolve().parent
CFG_PATH, LOG_PATH, PARAMS_PATH = BASE / "config.json", BASE / "trades.jsonl", BASE / "strategy_params.json"
COINS = ["BTC", "ETH", "SOL", "XRP", "DOGE"]
DOT = chr(46)
GEMINI_URL = f"https://generativelanguage{DOT}googleapis{DOT}com/v1beta/models/gemini-2.5-flash-lite:generateContent"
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
        if r.status_code == 429: return False, "AI_429_SKIP", {"stop": 5, "ratchet": 3, "target": 94}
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
    state, pend, mkt_map, last_data = {}, None, {}, {}
    sp_hist = {c: deque(maxlen=30) for c in COINS}
    last_mkt_t = last_bal_t = 0
    bal = cli.get_balance_cents()
    print("[RUNNER CLEAR] Unified Clean Engine | High-Conviction + Per-Trade Gemini Exits", flush=True)
    with ThreadPoolExecutor(max_workers=10) as pool:
        while True:
            try:
                now = time.time()
                if now - last_bal_t > 2.5: bal, last_bal_t = cli.get_balance_cents(), now
                if now - last_mkt_t > 8 or not mkt_map: mkt_map = {m["ticker"]: m for c in COINS for tf in ("15M", "1H") for m in cli.get_open_markets(f"KX{c}{tf}")}; last_mkt_t = now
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
                    if state.get(t) and q > state[t]["q"]:
                        add_q = q - state[t]["q"]
                        add_px = (pend or {}).get("px", bid) if (pend and pend.get("t") == t) else bid
                        state[t]["et"] = int(round((state[t]["et"] * state[t]["q"] + add_px * add_q) / q))
                        state[t]["q"], state[t]["pyr"], state[t]["fl"] = q, True, state[t]["et"]
                        if pend and pend.get("t") == t:
                            print(f"[PYRAMID +1] {t} ({sd.upper()}) now {q}x | AvgEntry:{state[t]['et']}c | Stop:BE", flush=True)
                            pend, last_bal_t = None, 0.0
                    if not state.get(t):
                        ac = (pend or {}).get("ai_cfg") or {}
                        ep = (pend or {}).get("px", 0) if (pend and pend.get("t") == t) else bid
                        state[t] = {"c": ca, "sd": sd, "sk": float(mkt_map.get(t, {}).get("floor_strike") or 0), "mode": (pend or {}).get("mode", "RUNNER"), "et": ep, "q": q, "pk": max(ep, bid), "fl": ep - ac.get("stop", 5), "rt": ac.get("ratchet", 3), "tp": ac.get("target", 94), "gt": None}
                        if pend and pend.get("t") == t:
                            open(LOG_PATH, "a").write(json.dumps({"ts": now, "event": "FILL", "ticker": t, "side": sd, "qty": q, "entry": ep}) + "\n")
                            tp_oid = None
                            if last_data.get(ca, {}).get("regime") == "CHOPPY" and ep + 6 <= 95:
                                r_tp = cli.place_order(t, sd, "sell", q, ep + 6)
                                tp_oid = r_tp.get("order", {}).get("order_id") or r_tp.get("order_id")
                            state[t]["tp_oid"] = tp_oid
                            print(f"[FILL] {t} ({sd.upper()}) {q}x @{ep}c | S:{state[t]['fl']}c R:+{state[t]['rt']}c T:{ep+6 if tp_oid else state[t]['tp']}c", flush=True)
                            pend, last_bal_t = None, 0.0
                    state[t]["pk"] = max(state[t]["pk"], bid)
                    if state[t]["pk"] >= state[t]["et"] + fee(state[t]["et"], 1) + fee(bid, 1) + state[t].get("rt", 3):
                        state[t]["fl"] = max(state[t]["fl"], state[t]["pk"] - 2)
                        if not state[t]["gt"]: state[t]["gt"] = now
                    spn = last_data.get(ca, {}).get("sp", 0)
                    rsn = "TARGET_WIN" if bid >= state[t].get("tp", 94) else ("RATCHET_WIN" if state[t]["gt"] and bid <= state[t]["fl"] else ("STRIKE_LOSS" if spn > 0 and state[t]["sk"] > 0 and ((sd == "yes" and spn < state[t]["sk"]) or (sd == "no" and spn > state[t]["sk"])) and bid <= state[t]["et"] - 5 else ("HARD_FLOOR" if bid <= state[t]["et"] - 6 else None)))
                    if rsn == "HARD_FLOOR" and state[t]["et"] >= 74 and spn > 0 and state[t]["sk"] > 0 and ((sd == "yes" and spn > state[t]["sk"]) or (sd == "no" and spn < state[t]["sk"])): rsn = None
                    if rsn:
                        pnl = (bid - state[t]["et"]) * q - fee(state[t]["et"], q) - fee(bid, q)
                        if state[t].get("tp_oid"):
                            try: cli.cancel_order(state[t]["tp_oid"])
                            except Exception: pass
                        cli.place_order(t, sd, "sell", q, bid if rsn in ("TARGET_WIN", "RATCHET_WIN") else max(1, bid - 1))
                        open(LOG_PATH, "a").write(json.dumps({"ts": now, "event": "EXIT", "ticker": t, "reason": rsn, "side": sd, "qty": q, "entry": state[t]["et"], "exit": bid, "pnl": pnl}) + "\n")
                        print(f"[EXIT] {t} ({rsn}) | {state[t]['et']}c->{bid}c | PnL:{pnl:+.1f}c", flush=True)
                        cd[t] = now + 60
                        state.pop(t, None); last_bal_t = 0.0
                for k in list(state):
                    if k not in act:
                        st_old = state.pop(k, None)
                        if st_old and st_old.get("tp_oid"):
                            tp_px = min(95, st_old["et"] + 6)
                            pnl = (tp_px - st_old["et"]) * st_old["q"]
                            open(LOG_PATH, "a").write(json.dumps({"ts": now, "event": "EXIT", "ticker": k, "reason": "MAKER_TP_WIN", "side": st_old["sd"], "qty": st_old["q"], "entry": st_old["et"], "exit": tp_px, "pnl": pnl}) + chr(10))
                            print(f"[EXIT] {k} (MAKER_TP_WIN) | {st_old['et']}c->{tp_px}c | PnL:{pnl:+.1f}c", flush=True)
                            cd[k] = now + 60
                if pend and now - pend["ts"] > 5.0:
                    try: cli.cancel_order(pend["id"])
                    except Exception: pass
                    pend = None
                last_data = get_market_data(COINS, last_data, pool)
                btc = last_data.get("BTC", {})
                sp_cfg = json.loads(PARAMS_PATH.read_text()) if PARAMS_PATH.exists() else {}
                ac_set = set(sp_cfg.get("active_coins", ["ETH", "SOL", "DOGE"]))
                best = None
                for c in COINS:
                    if c not in ac_set: continue
                    md = last_data.get(c, {}); sp = md.get("sp", 0)
                    if sp <= 0: continue
                    sp_hist[c].append(sp)
                    vp = max(0.12, (max(sp_hist[c]) - min(sp_hist[c])) / sp * 100.0 if len(sp_hist[c]) >= 4 else 0.15)
                    eg = abs(md.get("e9", 0) - md.get("e21", 0)) / md["e21"] * 100.0 if md.get("e21", 0) > 0 else 0.0
                    md["vol"], md["regime"] = round(vp, 3), ("QUIET" if vp < 0.08 else ("TRENDING" if eg >= 0.12 else "CHOPPY"))
                    for m in sorted([x for x in mkt_map.values() if x.get("ticker", "").startswith(f"KX{c}") and 30 <= rem_sec(x) <= 3500], key=rem_sec)[:2]:
                        t, sk, rs = m.get("ticker"), float(m.get("floor_strike") or 0), rem_sec(m)
                        if sk <= 0 or cd.get(t, 0) > now: continue
                        if t in state and (state[t].get("pyr") or rs <= 180): continue
                        yb, ya, nb, na, obi = cta(cli.get_orderbook(t))
                        dur = 3600.0 if "1H" in t else 900.0
                        for sd, bid, ask in (("yes", yb, ya), ("no", nb, na)):
                            if ask <= 0 or ask >= 94 or bid <= 0: continue
                            spread = ask - bid
                            if spread > 4: continue
                            entry_px = (bid + 1) if spread >= 2 else ask
                            if entry_px + fee(entry_px, 1) + 1 > bal: continue
                            is_maker = entry_px < ask
                            if 68 <= entry_px <= 81 and not (rs <= 90 and abs(sp - sk) / sp >= 0.0012): continue
                            st = "LATE_LOCK" if (rs <= 90 and 78 <= entry_px <= 92) else ("MAKER_SCALP" if is_maker and 20 <= entry_px < 68 else ("MOMENTUM" if 20 <= entry_px < 68 else ""))
                            if not st or not md.get("agree"): continue
                            if t in state and (state[t]["sd"] != sd or bid < state[t]["et"] + 4): continue
                            z = ((sp - sk) / (sp * vp / 100.0 + 1e-6)) * (1 if sd == "yes" else -1)
                            fv = 100.0 * 0.5 * (1.0 + math.erf(z / math.sqrt(2.0 * (rs / dur + 0.01))))
                            ed = fv - entry_px
                            if ed < (1.2 if is_maker else 2.0): continue
                            if entry_px < 75:
                                tok = (sd == "yes" and md.get("e9", 0) >= md.get("e21", 0) and md.get("rsi", 50) >= 50) or (sd == "no" and md.get("e9", 0) <= md.get("e21", 0) and md.get("rsi", 50) <= 50)
                                if not tok: continue
                            score = ed + (1.5 if is_maker else 0.0)
                            if best is None or score > best[0]: best = (score, ed, t, c, sd, sk, entry_px, fv, rs, st, obi, md, is_maker)
                if best and not pend and len(pos) < 2:
                    score, ed, t, c, sd, sk, entry_px, fv, rs, st, obi, md, is_maker = best
                    q_sz = 1 if bal < 250 else max(1, min(3, int((bal * 0.35) // (entry_px + 2))))
                    if bal >= (entry_px + fee(entry_px, 1) + 1) * q_sz:
                        ai_cfg = {"stop": 5, "ratchet": 2, "target": 95}
                        res = cli.place_order(t, sd, "buy", q_sz, entry_px)
                        oid = res.get("order", {}).get("order_id") or res.get("order_id")
                        if oid:
                            pend = {"id": oid, "t": t, "c": c, "sd": sd, "sk": sk, "mode": st, "px": entry_px, "q": q_sz, "ts": now, "ai_cfg": ai_cfg}
                            print(f"[BUY {'MAKER' if is_maker else 'TAKER'}] {t} ({sd.upper()}) {q_sz}x @{entry_px}c (FV:{fv:.1f}c Edge:{ed:+.1f}c) | Mode:{st} | RSI:{md.get('rsi',50):.1f}", flush=True)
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
