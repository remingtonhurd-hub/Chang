import os, json, time, math, traceback
from concurrent.futures import ThreadPoolExecutor
from collections import deque
from pathlib import Path
from client import KalshiClient
from strategy_ai import fee, rem_sec, parse_ob, fetch_spot, ask_gemini

BASE = Path(__file__).resolve().parent
CFG_PATH, LOG_PATH, PARAMS_PATH = BASE / "config.json", BASE / "trades.jsonl", BASE / "strategy_params.json"
COINS = ["BTC", "ETH", "SOL", "XRP", "DOGE"]

def run():
    cfg = json.loads(CFG_PATH.read_text()) if CFG_PATH.exists() else {}
    cli = KalshiClient(cfg["api_key_id"], cfg["private_key_path"])
    state, pend, mkt_map, last_md, cd = {}, None, {}, {}, {}
    sp_hist = {c: deque(maxlen=30) for c in COINS}
    last_mkt_t = last_bal_t = 0.0
    bal = cli.get_balance_cents()
    print("[RUNNER CLEAR] Brand-New Spot-Momentum + Maker Edge + Gemini Strategist", flush=True)

    with ThreadPoolExecutor(max_workers=10) as pool:
        while True:
            try:
                now = time.time()
                if now - last_bal_t > 2.5:
                    bal, last_bal_t = cli.get_balance_cents(), now
                if now - last_mkt_t > 8.0 or not mkt_map:
                    mkt_map = {m["ticker"]: m for c in COINS for tf in ("15M", "1H") for m in cli.get_open_markets(f"KX{c}{tf}")}
                    last_mkt_t = now

                pos = [p for p in cli.get_positions() if abs(float(p.get("position_fp") or p.get("position") or 0)) >= 1.0]
                act = set()
                for p in pos:
                    t = p.get("ticker")
                    if not t: continue
                    act.add(t)
                    rq = float(p.get("position_fp") or p.get("position") or 0)
                    q, sd = int(round(abs(rq))), ("yes" if rq > 0 else "no")
                    yb, ya, nb, na, _ = parse_ob(cli.get_orderbook(t))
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
                        ep = (pend or {}).get("px", 0) if (pend and pend.get("t") == t) else next((int(json.loads(l).get("entry", 0)) for l in reversed(open(LOG_PATH, errors="ignore").readlines()) if f'"{t}"' in l and '"FILL"' in l), bid)
                        tp_oid = None
                        if last_md.get(ca, {}).get("regime") == "CHOPPY" and ep + 6 <= 95:
                            r_tp = cli.place_order(t, sd, "sell", q, ep + 6)
                            tp_oid = r_tp.get("order", {}).get("order_id") or r_tp.get("order_id")
                        state[t] = {
                            "c": ca, "sd": sd, "sk": float(mkt_map.get(t, {}).get("floor_strike") or 0),
                            "et": ep, "q": q, "pk": max(ep, bid), "fl": ep - ac.get("stop", 5),
                            "rt": ac.get("ratchet", 2), "tp": ac.get("target", 95), "gt": None, "tp_oid": tp_oid
                        }
                        if pend and pend.get("t") == t:
                            open(LOG_PATH, "a").write(json.dumps({"ts": now, "event": "FILL", "ticker": t, "side": sd, "qty": q, "entry": ep}) + chr(10))
                            print(f"[FILL] {t} ({sd.upper()}) {q}x @{ep}c | S:{state[t]['fl']}c R:+{state[t]['rt']}c T:{ep+6 if tp_oid else state[t]['tp']}c", flush=True)
                            pend, last_bal_t = None, 0.0

                    state[t]["pk"] = max(state[t]["pk"], bid)
                    be_px = state[t]["et"] + fee(state[t]["et"], 1) + fee(bid, 1) + 2
                    if state[t]["pk"] >= be_px + 1:
                        state[t]["fl"] = max(state[t]["fl"], be_px)
                        if not state[t]["gt"]: state[t]["gt"] = now
                    if state[t]["pk"] >= state[t]["et"] + fee(state[t]["et"], 1) + fee(bid, 1) + state[t]["rt"]:
                        state[t]["fl"] = max(state[t]["fl"], state[t]["pk"] - 1)
                        if not state[t]["gt"]: state[t]["gt"] = now

                    spn = last_md.get(ca, {}).get("sp", 0)
                    rsn = None
                    if bid >= state[t]["tp"]: rsn = "TARGET_WIN"
                    elif state[t]["gt"] and bid <= state[t]["fl"]: rsn = "RATCHET_WIN"
                    elif spn > 0 and state[t]["sk"] > 0 and ((sd == "yes" and spn < state[t]["sk"]) or (sd == "no" and spn > state[t]["sk"])) and bid <= state[t]["et"] - 3: rsn = "STRIKE_LOSS"
                    elif bid <= state[t]["et"] - 4: rsn = "HARD_FLOOR"

                    if rsn:
                        if state[t].get("tp_oid"):
                            try: cli.cancel_order(state[t]["tp_oid"])
                            except Exception: pass
                        sell_px = max(1, bid - 1)
                        r_sell = cli.place_order(t, sd, "sell", q, sell_px)
                        if r_sell.get("order") or r_sell.get("order_id"):
                            pnl = (sell_px - state[t]["et"]) * q - fee(state[t]["et"], q) - fee(sell_px, q)
                            open(LOG_PATH, "a").write(json.dumps({"ts": now, "event": "EXIT", "ticker": t, "reason": rsn, "side": sd, "qty": q, "entry": state[t]["et"], "exit": sell_px, "pnl": pnl, "net_pnl": pnl, "pnl_cents": pnl}) + chr(10))
                            print(f"[EXIT] {t} ({rsn}) | {state[t]['et']}c->{sell_px}c | PnL:{pnl:+.1f}c", flush=True)
                            cd[t] = now + 60
                            state.pop(t, None)
                            last_bal_t = 0.0

                for k in list(state):
                    if k not in act:
                        st_old = state.pop(k, None)
                        if st_old and st_old.get("tp_oid"):
                            tp_px = min(95, st_old["et"] + 6)
                            pnl = (tp_px - st_old["et"]) * st_old["q"]
                            open(LOG_PATH, "a").write(json.dumps({"ts": now, "event": "EXIT", "ticker": k, "reason": "MAKER_TP_WIN", "side": st_old["sd"], "qty": st_old["q"], "entry": st_old["et"], "exit": tp_px, "pnl": pnl, "net_pnl": pnl, "pnl_cents": pnl}) + chr(10))
                            print(f"[EXIT] {k} (MAKER_TP_WIN) | {st_old['et']}c->{tp_px}c | PnL:{pnl:+.1f}c", flush=True)
                            cd[k] = now + 60

                if pend and now - pend["ts"] > 5.0:
                    try: cli.cancel_order(pend["id"])
                    except Exception: pass
                    pend = None

                last_md = fetch_spot(COINS, last_md, pool)
                btc = last_md.get("BTC", {})
                sp_cfg = json.loads(PARAMS_PATH.read_text()) if PARAMS_PATH.exists() else {}
                ac_set = set(sp_cfg.get("active_coins", ["ETH", "SOL", "DOGE", "XRP"]))

                best = None
                for c in COINS:
                    if c not in ac_set: continue
                    md = last_md.get(c, {}); sp = md.get("sp", 0)
                    if sp <= 0: continue
                    sp_hist[c].append(sp)
                    vp = max(0.12, (max(sp_hist[c]) - min(sp_hist[c])) / sp * 100.0 if len(sp_hist[c]) >= 4 else 0.15)
                    eg = abs(md.get("e9", 0) - md.get("e21", 0)) / md["e21"] * 100.0 if md.get("e21", 0) > 0 else 0.0
                    md["vol"], md["regime"] = round(vp, 3), ("QUIET" if vp < 0.08 else ("TRENDING" if eg >= 0.12 else "CHOPPY"))

                    for m in sorted([x for x in mkt_map.values() if x.get("ticker", "").startswith(f"KX{c}") and 30 <= rem_sec(x) <= 3500], key=rem_sec)[:2]:
                        t, sk, rs = m.get("ticker"), float(m.get("floor_strike") or 0), rem_sec(m)
                        if sk <= 0 or cd.get(t, 0) > now: continue
                        if t in state and (state[t].get("pyr") or rs <= 180): continue
                        yb, ya, nb, na, obi = parse_ob(cli.get_orderbook(t))
                        dur = 3600.0 if "1H" in t else 900.0

                        for sd, bid, ask in (("yes", yb, ya), ("no", nb, na)):
                            if ask < 18 or ask > 88 or bid < 15 or (ask - bid) > 4: continue
                            entry_px = (bid + 1) if (ask - bid) >= 2 else ask
                            is_maker = entry_px < ask
                            if 68 <= entry_px <= 81 and not (rs <= 90 and abs(sp - sk) / sp >= 0.0012): continue
                            if not md.get("agree"): continue
                            if t in state and (state[t]["sd"] != sd or bid < state[t]["et"] + 4): continue

                            z = ((sp - sk) / (sp * vp / 100.0 + 1e-6)) * (1 if sd == "yes" else -1)
                            fv = 100.0 * 0.5 * (1.0 + math.erf(z / math.sqrt(2.0 * (rs / dur + 0.01))))
                            ed = fv - entry_px
                            if ed < (1.6 if is_maker else 2.4): continue
                            vel_ok = (sd == "yes" and sp >= md.get("psp", sp)) or (sd == "no" and sp <= md.get("psp", sp))
                            obi_ok = (sd == "yes" and obi >= 0.08) or (sd == "no" and obi <= -0.08)
                            dist_ok = (sd == "yes" and (sp - sk) / sp >= 0.0004) or (sd == "no" and (sk - sp) / sp >= 0.0004)
                            mom_ok = (sd == "yes" and md.get("e9", 0) > md.get("e21", 0) and md.get("rsi", 50) >= 53) or (sd == "no" and md.get("e9", 0) < md.get("e21", 0) and md.get("rsi", 50) <= 47)
                            if not (vel_ok and obi_ok and mom_ok and (dist_ok or ed >= 3.5)): continue

                            score = ed + (1.5 if is_maker else 0.0)
                            if best is None or score > best[0]:
                                best = (score, ed, t, c, sd, sk, entry_px, fv, rs, obi, md, is_maker)

                if best and not pend:
                    score, ed, t, c, sd, sk, entry_px, fv, rs, obi, md, is_maker = best
                    tot_eq = bal + sum(v['et'] * v['q'] for v in state.values()); unit_c = entry_px + fee(entry_px, 1) + 1; q_sz = 1 if (entry_px < 60 and unit_c <= tot_eq * 0.35) else (max(1, min(4, int((tot_eq * 0.33) // unit_c))) if unit_c <= tot_eq * 0.35 else 0)
                    if q_sz >= 1 and bal >= unit_c * q_sz:
                        ok_ai, rsn_ai, ai_cfg = ask_gemini(t, c, sd, entry_px, fv, rs, md, btc, obi, str(LOG_PATH))
                        if not ok_ai:
                            print(f"[AI VETO] {t} ({sd.upper()}) @{entry_px}c | {rsn_ai}", flush=True)
                            cd[t] = now + 20
                        else:
                            print(f"[AI APPROVE] {t} | {rsn_ai}", flush=True)
                            res = cli.place_order(t, sd, "buy", q_sz, entry_px)
                            oid = res.get("order", {}).get("order_id") or res.get("order_id")
                            if oid:
                                pend = {"id": oid, "t": t, "c": c, "sd": sd, "sk": sk, "px": entry_px, "q": q_sz, "ts": now, "ai_cfg": ai_cfg}
                                print(f"[BUY {'MAKER' if is_maker else 'TAKER'}] {t} ({sd.upper()}) {q_sz}x @{entry_px}c (FV:{fv:.1f}c Edge:{ed:+.1f}c) | RSI:{md.get('rsi',50):.1f}", flush=True)

                ex_all = [json.loads(ln) for ln in open(LOG_PATH, errors="ignore") if '"EXIT"' in ln] if LOG_PATH.exists() else []
                wc = sum(1 for e in ex_all if float(e.get("pnl", 0)) > 0)
                nc = sum(float(e.get("pnl", 0)) for e in ex_all)
                ps = " ".join(f"{c}:{last_md[c]['sp']:.4f}" if c == "DOGE" else f"{c}:{last_md[c]['sp']:.2f}" for c in COINS if last_md.get(c, {}).get("sp", 0) > 0)
                print(f"[TICK] Cash:${bal/100:.2f} | Pos:{len(pos)} | W/L:{wc}/{len(ex_all)-wc} ({nc:+.0f}c) | {ps}", flush=True)
                time.sleep(1.0)
            except KeyboardInterrupt:
                break
            except Exception as e:
                print(f"[ERR] {type(e).__name__}: {e}\n{traceback.format_exc()}", flush=True)
                time.sleep(2.0)

if __name__ == "__main__":
    run()
