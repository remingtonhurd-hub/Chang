import os, sys, json, time, math, re, traceback, requests
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from datetime import datetime, timezone
from client import KalshiClient

BASE = Path(__file__).resolve().parent
CFG_PATH, LOG_PATH = BASE / "config.json", BASE / "trades.jsonl"
COINS = ("BTC", "ETH", "SOL", "XRP", "DOGE")
SERIES = tuple(f"KX{c}15M" for c in COINS)

def fee(px, q=1):
    return math.ceil(0.07 * q * (px / 100.0) * (1.0 - px / 100.0) * 100.0)

def rem(m):
    exp = m.get("close_time") or m.get("expiration_time")
    if not exp:
        return 999.0
    return max(0.0, (datetime.fromisoformat(exp.replace("Z", "+00:00")) - datetime.now(timezone.utc)).total_seconds())

def qts(ob):
    b = ob.get("orderbook_fp") or ob.get("orderbook") or ob
    y = sorted([(int(round(float(p) * 100)), int(float(q))) for p, q in b.get("yes_dollars", []) if float(q) > 0])
    n = sorted([(int(round(float(p) * 100)), int(float(q))) for p, q in b.get("no_dollars", []) if float(q) > 0])
    yb, nb = (y[-1][0] if y else 0), (n[-1][0] if n else 0)
    ya, na = ((100 - nb) if nb else 100), ((100 - yb) if yb else 100)
    yv, nv = sum(q for _, q in y[-3:]), sum(q for _, q in n[-3:])
    obi = (yv - nv) / (yv + nv) if (yv + nv) >= 15 else 0.0
    return yb, ya, nb, na, obi

def get_sp(c):
    pr = {"BTC": "BTC-USD", "ETH": "ETH-USD", "SOL": "SOL-USD", "XRP": "XRP-USD", "DOGE": "DOGE-USD"}.get(c)
    if not pr:
        return 0.0
    try:
        u = "https://coinbase.com" + "/products/" + pr + "/ticker"
        return float(requests.get(u, timeout=1.5).json()["price"])
    except Exception:
        try:
            u2 = "https://coinbase.com" + "/v2/prices/" + pr + "/spot"
            return float(requests.get(u2, timeout=1.5).json()["data"]["amount"])
        except Exception:
            return 0.0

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
            except Exception:
                pass
    return cd, fills

def avg_entry(t, sd, q, fills):
    pxs = [e for tk, s, e in reversed(fills) if tk == t and s == sd and e > 0][:q]
    return int(round(sum(pxs) / len(pxs))) if pxs else 0

def auto_hint(err, tb=""):
    m = re.search(r'kalshi_runner\.py", line (\d+)', tb or "")
    ln = int(m.group(1)) if m else 0
    rng = f"{max(1, ln-5)},{ln+5}p" if ln else "1,45p"
    if "insufficient_balance" in str(err):
        return "FIX: Cash below order+fee. Run `diag` in Session 2."
    if isinstance(err, (SyntaxError, IndentationError)):
        return f"FIX: Line {ln} syntax -> cp ~/kalshi_fresh/kalshi_runner.py.bak_regime ~/kalshi_fresh/kalshi_runner.py"
    if "429" in str(err):
        return "FIX: Rate limit hit; auto-pausing 2s."
    return f"FIX: {type(err).__name__} -> sed -n '{rng}' ~/kalshi_fresh/kalshi_runner.py"

def main():
    cfg = json.loads(CFG_PATH.read_text()) if CFG_PATH.exists() else {}
    api = KalshiClient(cfg["api_key_id"], cfg["private_key_path"])
    pool = ThreadPoolExecutor(max_workers=6)
    state, pend, mkts, mkt_map = {}, None, [], {}
    sp_hist = {c: deque(maxlen=36) for c in COINS}
    cd, fills = load_state()
    ls = lba = lbal = 0.0
    bal = api.get_balance_cents()
    mt = os.path.getmtime(__file__)
    print(f"[RUNNER CLEAR] Ready | Dual-Mode (QUIET Decay + ACTIVE Trend) | All-5 ({len(COINS)})", flush=True)

    while True:
        try:
            if os.path.getmtime(__file__) != mt:
                os.execv(sys.executable, [sys.executable] + sys.argv)
            now = time.time()
            if now - lbal >= 2.5:
                bal, lbal = api.get_balance_cents(), now
            pos = [p for p in api.get_positions() if abs(float(p.get("position_fp") or p.get("position") or 0)) >= 1.0]

            if pend:
                if any(p.get("ticker") == pend["t"] for p in pos):
                    t, sd, px, pq = pend["t"], pend["sd"], pend["px"], pend["q"]
                    state[t] = {"c": pend["c"], "sd": sd, "sk": pend.get("sk", 0), "mode": pend.get("mode", "ACTIVE"), "et": px, "q": pq, "pk": px, "fl": px - 14, "gt": None}
                    fills.append((t, sd, px))
                    with open(LOG_PATH, "a") as f:
                        f.write(json.dumps({"ts": now, "event": "FILL", "ticker": t, "side": sd, "qty": pq, "entry": px, "mode": state[t]["mode"]}) + "\n")
                    print(f"[FILL][{state[t]['mode']}] {t} ({sd.upper()}) {pq}x @{px}c | Stop:{state[t]['fl']}c", flush=True)
                    pend, lbal = None, 0.0
                elif now - pend["ts"] > 4:
                    try:
                        api.cancel_order(pend["id"])
                    except Exception:
                        pass
                    print(f"[CANCEL] {pend['t']}", flush=True)
                    pend, lbal = None, 0.0

            act = {p["ticker"] for p in pos}
            for k in list(state):
                if k not in act:
                    state.pop(k, None)

            if now - ls >= 25.0 or not mkts:
                raw = [m for s in (cfg.get("series_tickers") or SERIES) for m in api.get_open_markets(s) if any(x in m["ticker"].upper() for x in ("15M", "15")) and any(c in m["ticker"].upper() for c in COINS)]
                mkts = sorted([m for m in raw if 120 <= rem(m) <= 850], key=rem)
                mkt_map = {m.get("ticker"): m for m in raw}
                ls = now

            obs = dict(zip([m["ticker"] for m in mkts[:12]], pool.map(lambda tk: api.get_orderbook(tk, 5), [m["ticker"] for m in mkts[:12]]))) if mkts else {}

            for p in pos:
                t = p["ticker"]
                raw_q = float(p.get("position_fp") or p.get("position") or 0)
                q, sd = int(round(abs(raw_q))), ("yes" if raw_q > 0 else "no")
                rem_s = rem(mkt_map.get(t, {}))
                yb, ya, nb, na, _ = qts(obs.get(t, {}))
                bid = yb if sd == "yes" else nb
                if bid <= 0:
                    continue
                st = state.get(t)
                if not st:
                    et = avg_entry(t, sd, q, fills) or bid
                    coin_a = next((x for x in COINS if x in t.upper()), t.split("-")[0])
                    sk_a = float(mkt_map.get(t, {}).get("floor_strike") or 0)
                    st = state[t] = {"c": coin_a, "sd": sd, "sk": sk_a, "mode": "ACTIVE", "et": et, "q": q, "pk": max(et, bid), "fl": et - 14, "gt": None}
                    print(f"[ADOPT] {t} ({sd.upper()}) {q}x @{et}c | Stop:{st['fl']}c", flush=True)

                st["pk"] = max(st["pk"], bid)
                gn = st["pk"] - st["et"]
                arm_delta = 2 if st.get("mode") == "QUIET" else 3
                st["gt"] = st.get("gt") or (now if bid >= st["et"] + arm_delta else None)
                if gn >= 6:
                    st["fl"] = max(st["fl"], st["pk"] - 3)
                elif st["gt"] and (now - st["gt"] >= 3):
                    st["fl"] = max(st["fl"], st["et"] + 1)

                sp_now = get_sp(st.get("c", ""))
                sk_now = float(st.get("sk", 0) or 0) or float(mkt_map.get(t, {}).get("floor_strike") or 0)
                lost_strike = sp_now > 0 and sk_now > 0 and ((sd == "yes" and sp_now < sk_now) or (sd == "no" and sp_now > sk_now))

                rsn = (
                    "TARGET_97C" if bid >= 97 else
                    "RATCHET_WIN" if st["gt"] and bid <= st["fl"] else
                    "STRIKE_LOSS" if (lost_strike and bid <= st["et"] - 10) else
                    "HARD_FLOOR" if bid <= st["et"] - 28 else
                    "TIME_OUT" if rem_s <= 60 else None
                )
                if rsn:
                    pnl = (bid - st["et"]) * q - (fee(st["et"], q) + fee(bid, q))
                    api.place_order(t, sd, "sell", q, max(1, bid - 1))
                    with open(LOG_PATH, "a") as f:
                        f.write(json.dumps({"ts": now, "event": "EXIT", "reason": rsn, "ticker": t, "side": sd, "qty": q, "entry": st["et"], "exit": bid, "pnl": pnl, "net_pnl": pnl, "mode": st.get("mode", "ACTIVE")}) + "\n")
                    print(f"[EXIT][{st.get('mode','ACTIVE')}] {rsn} {t} @{bid}c ({pnl:+.1f}c)", flush=True)
                    if rsn in ("STRIKE_LOSS", "HARD_FLOOR", "TIME_OUT") or pnl < 0:
                        cd[t] = now + 900
                    else:
                        cd[t] = now + 45
                    state.pop(t, None)
                    lbal = 0.0

            for m in mkts:
                if pend:
                    break
                t = m["ticker"]
                c = next((x for x in COINS if x in t.upper()), "BTC")
                yb, ya, nb, na, obi = qts(obs.get(t, {}))
                if yb <= 0 and nb <= 0:
                    continue
                rem_s = rem(m)
                if t in state or (t in cd and now < cd[t]):
                    continue
                sp, sk = get_sp(c), float(m.get("floor_strike") or 0)
                if sp <= 0 or sk <= 0:
                    continue
                hist = sp_hist[c]
                prev_sp = hist[-1] if hist else sp
                hist.append(sp)
                vol_pct = ((max(hist) - min(hist)) / sp * 100.0) if len(hist) >= 4 else 0.15
                mode = "QUIET" if vol_pct < 0.12 else "ACTIVE"

                sd = "yes" if obi >= 0.15 else ("no" if obi <= -0.15 else None)
                if not sd:
                    continue
                bid, ask = (yb, ya) if sd == "yes" else (nb, na)
                if (ask - bid) > 2:
                    continue

                cush = 0.00035 if c in ("BTC", "ETH") else 0.0006
                if mode == "QUIET":
                    if not (60 <= bid <= 70) or not (180 <= rem_s <= 720):
                        continue
                    if (sd == "yes" and sp < sk * (1.0 + cush)) or (sd == "no" and sp > sk * (1.0 - cush)):
                        continue
                else:
                    cush_act = 0.0005 if c in ("BTC", "ETH") else 0.0010
                    if not (64 <= bid <= 76) or not (210 <= rem_s <= 850):
                        continue
                    if (sd == "yes" and (sp <= sk * (1.0 + cush_act) or sp <= prev_sp)) or (sd == "no" and (sp >= sk * (1.0 - cush_act) or sp >= prev_sp)):
                        continue

                px = bid + 1 if (ask - bid) >= 2 else ask
                cash_now = api.get_balance_cents()
                q_sz = max(1, min(15, int((cash_now * 0.28) // (px + 6))))
                if cash_now < (px + 6) * q_sz + 15 or len(pos) >= 2:
                    continue
                r = api.place_order(t, sd, "buy", q_sz, px)
                oid = r.get("order", {}).get("order_id") or r.get("order_id") or r.get("id")
                if oid:
                    pend = {"id": oid, "t": t, "c": c, "sd": sd, "sk": sk, "mode": mode, "px": px, "q": q_sz, "ts": now}
                    print(f"[BUY][{mode}] {t} ({sd.upper()}) {q_sz}x @{px}c | Vol:{vol_pct:.2f}% | Strike:{sk}", flush=True)
                    lbal = 0.0
                    break

            if now - lba >= 8.0:
                mv = " ".join(f"{c}:{get_sp(c):.4f}" if c in ("XRP", "DOGE") else f"{c}:{int(round(get_sp(c)))}" for c in COINS)
                print(f"[TIME] Cash:${bal/100:.2f} | {mv} | Pos:{len(pos)}", flush=True)
                lba = now
            time.sleep(0.5)
        except KeyboardInterrupt:
            break
        except Exception as e:
            tb = traceback.format_exc()
            print(f"[ERR] {type(e).__name__}: {e}\n{auto_hint(e, tb)}", flush=True)
            time.sleep(8.0 if "insufficient_balance" in str(e) else 1.5)

if __name__ == "__main__":
    main()
