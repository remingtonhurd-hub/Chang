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
                        ep = (pend or {}).get("px", 0) if (pend and pend.get("t") == t) else bid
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
