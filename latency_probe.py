"""
Order-speed probe - how long do real orders take on Kalshi and Polymarket US?

Each attempt places ONE contract as a POST-ONLY limit BUY at $0.01 on a 15-minute crypto market, then
cancels it straight away. A post-only order is never allowed to trade: if it would match, the exchange
rejects it instead. At $0.01 it sits far below the market, so it cannot fill. No fee is charged for an
order that is cancelled. The probe measures the round trip of the order and of the cancel.

    python latency_probe.py --platform kalshi                       # Kalshi DEMO (no real money)
    python latency_probe.py --platform kalshi --env prod --yes-real-orders
    python latency_probe.py --platform polymarket --yes-real-orders # Polymarket US has no demo
    python latency_probe.py --platform both --env prod --yes-real-orders

Credentials come from .env (never printed, never written anywhere):
    Kalshi demo:   KALSHI_DEMO_KEY_ID, KALSHI_DEMO_PRIVATE_KEY_PATH   (demo keys are separate from live ones)
    Kalshi live:   KALSHI_KEY_ID, KALSHI_PRIVATE_KEY_PATH
    Polymarket US: POLYMARKET_US_KEY_ID, POLYMARKET_US_SECRET_KEY     (base64 Ed25519 secret from polymarket.us/developer)

Safety rules built in: 1 contract, $0.01, post-only, cancel immediately; the run STOPS if any order ever
reports a fill; any order still resting when the script ends (or crashes) is cancelled; requests are spaced
out (default 1 second) so rate limits are never approached. Both platforms take real orders on live
accounts - read the docs and the platform rules for your account first.

What it shows: median / 90th percentile / worst round trip for placing and cancelling, compared with the
speeds the paper trader assumed (Kalshi 150 ms, Polymarket 200 ms). Round trips from your own laptop and
home internet; a cloud server near the exchanges would be faster.
"""

import argparse
import base64
import json
import os
import statistics
import sys
import time
import uuid
from datetime import datetime, timezone
from urllib.parse import urlparse

import requests
from dotenv import load_dotenv

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
load_dotenv(os.path.join(BASE_DIR, ".env"))

KALSHI_BASES = {"prod": "https://external-api.kalshi.com/trade-api/v2",
                "demo": "https://external-api.demo.kalshi.co/trade-api/v2"}
PM_API_BASE = os.getenv("PM_API_BASE", "https://api.polymarket.us")            # orders (authenticated)
PM_GATEWAY_BASE = os.getenv("PM_GATEWAY_BASE", "https://gateway.polymarket.us")  # public market data

PROBE_PRICE = "0.0100"
TIMEOUT_S = 10


class ProbeStop(Exception):
    """Raised to stop the whole run safely (e.g. an order unexpectedly filled)."""


def _clean(v):
    return (v or "").strip().strip('"').strip("'")


def _resolve(path):
    path = _clean(path)
    return path if (not path or os.path.isabs(path)) else os.path.join(BASE_DIR, path)


# ----------------------------------------------------------------------------- Kalshi
class KalshiClient:
    def __init__(self, env, key_id, key_path, session=None, base=None):
        from kalshi_auth import _sign_pss_text, load_private_key
        self._sign = _sign_pss_text
        self.env = env
        self.base = base or os.getenv("KALSHI_REST_BASE") or KALSHI_BASES[env]
        self.sign_prefix = urlparse(self.base).path             # e.g. /trade-api/v2
        self.key_id = key_id
        self.pk = load_private_key(key_path)
        self.s = session or requests.Session()

    def _headers(self, method, path):
        ts = str(int(time.time() * 1000))
        # Kalshi signs: timestamp + METHOD + full path from the API root, WITHOUT the query string.
        sig = self._sign(self.pk, ts + method + self.sign_prefix + path)
        return {"KALSHI-ACCESS-KEY": self.key_id, "KALSHI-ACCESS-SIGNATURE": sig,
                "KALSHI-ACCESS-TIMESTAMP": ts, "Content-Type": "application/json"}

    def call(self, method, path, params=None, body=None, auth=True):
        headers = self._headers(method, path) if auth else {}
        t0 = time.perf_counter()
        w0 = time.time()
        r = self.s.request(method, self.base + path, headers=headers, params=params,
                           data=json.dumps(body) if body is not None else None, timeout=TIMEOUT_S)
        return r, time.perf_counter() - t0, w0, time.time()

    def pick_market(self, ticker=None, min_s=480, exclude=()):
        """Returns (ticker, exchange_index). Skips combo markets (another shard) and markets about to close."""
        if ticker:
            idx = None
            try:
                r, *_ = self.call("GET", f"/markets/{ticker}", auth=False)
                if r.status_code == 200:
                    idx = (r.json().get("market") or {}).get("exchange_index")
            except requests.RequestException:
                pass
            return ticker, idx
        params = {"status": "open", "limit": 200}
        if self.env == "prod":
            params["series_ticker"] = "KXBTC15M"                  # a busy 15-minute market
        r, *_ = self.call("GET", "/markets", params=params, auth=False)
        r.raise_for_status()
        now = time.time()
        seen = {"total": 0, "combo": 0, "excluded": 0, "closing": 0, "shards": {}}
        default_shard, other_shard = [], []
        for m in r.json().get("markets") or []:
            seen["total"] += 1
            idx = m.get("exchange_index")
            seen["shards"][idx] = seen["shards"].get(idx, 0) + 1
            if str(m.get("ticker", "")) in exclude:
                seen["excluded"] += 1
                continue
            if str(m.get("ticker", "")).startswith("KXMVE") or m.get("mve_collection_ticker"):
                seen["combo"] += 1                                 # combo markets: separate shard and rules
                continue
            close = _iso(m.get("close_time") or m.get("expiration_time"))
            left = (close - now) if close else 10 ** 9              # unknown close time: assume plenty
            if left <= 20:
                seen["closing"] += 1
                continue
            (default_shard if idx in (None, 0) else other_shard).append((left, m))
        # prefer the default shard (where balances normally sit); otherwise use whichever shard the market lives on
        # (the balance check afterwards says plainly if the account has no money on that shard)
        cands = default_shard or other_shard
        if not cands:
            raise SystemExit("Kalshi: no usable open market found. What the exchange returned: "
                             f"{seen['total']} open markets, {seen['combo']} combo, {seen['closing']} closing within 20 s, "
                             f"{seen['excluded']} already tried; shards seen {seen['shards']}. Pass one with --ticker.")
        enough = sorted([c for c in cands if c[0] >= min_s], key=lambda c: c[0])   # soonest-closing one with enough time left
        chosen = enough[0][1] if enough else max(cands, key=lambda c: c[0])[1]
        return chosen["ticker"], chosen.get("exchange_index")

    def shard_has_funds(self, idx):
        """True / False if GET /portfolio/balance clearly says, None if the answer can't be read."""
        try:
            r, *_ = self.call("GET", "/portfolio/balance")
            if r.status_code != 200:
                return None
            return _funds_on_shard(r.json(), 0 if idx is None else idx)
        except requests.RequestException:
            return None

    def place(self, ticker, exchange_index=None):
        body = {"ticker": ticker, "client_order_id": str(uuid.uuid4()), "side": "bid", "count": "1",
                "price": PROBE_PRICE, "time_in_force": "good_till_canceled",
                "self_trade_prevention_type": "taker_at_cross", "post_only": True}
        if exchange_index is not None:
            body["exchange_index"] = exchange_index
        r, rtt, w0, w1 = self.call("POST", "/portfolio/events/orders", body=body)
        info = {"status": r.status_code, "rtt": rtt, "w0": w0, "w1": w1, "id": None, "filled": False, "engine_ms": None}
        if r.status_code == 201:
            d = r.json()
            info["id"] = d.get("order_id")
            info["filled"] = float(d.get("fill_count") or 0) > 0
            info["engine_ms"] = d.get("ts_ms")
        else:
            info["error"] = r.text[:300]
        return info

    def cancel(self, ticker, order_id, exchange_index=None):
        params = {"market_ticker": ticker}
        if exchange_index is not None:
            params["exchange_index"] = exchange_index
        r, rtt, w0, w1 = self.call("DELETE", f"/portfolio/events/orders/{order_id}", params=params)
        return {"status": r.status_code, "rtt": rtt, "ok": r.status_code == 200, "error": None if r.status_code == 200 else r.text[:200]}


def _funds_on_shard(data, idx):
    """Tolerant reader for the balance_breakdown in Kalshi's balance response."""
    found = []

    def walk(o):
        if isinstance(o, dict):
            if o.get("exchange_index") == idx:
                for k, v in o.items():
                    if "balance" in k.lower() and isinstance(v, (int, float, str)):
                        try:
                            found.append(float(v))
                        except ValueError:
                            pass
            for v in o.values():
                walk(v)
        elif isinstance(o, list):
            for v in o:
                walk(v)
    walk(data.get("balance_breakdown") if isinstance(data, dict) and "balance_breakdown" in data else data)
    if not found:
        return None
    return max(found) > 0


def explain(status, text):
    """A plain-English hint for the errors we expect to see."""
    t = (text or "").lower()
    if "insufficient_shard_balance" in t or "exchange user not found" in t:
        return ("The market sits on an exchange shard where your account has no balance (Kalshi splits markets across "
                "'shards', each with its own balance). Use a market on the default shard, or move funds to that shard.")
    if "market_closed" in t:
        return "The market closed during the run (15-minute markets expire). Run again; the probe picks one with more time left."
    if status == 401:
        return "Kalshi rejected the signature: check the key ID and that the private key file is the matching RSA key for this environment."
    if status == 403:
        return "Permission problem: the key may be read-only or restricted."
    if "insufficient" in t and "balance" in t:
        return "Not enough balance: add (demo) funds, or the order needs a cent more than the account holds."
    return None


class KalshiRunner:
    """Places and cancels on one market; if that market closes mid-run, moves to another one."""

    def __init__(self, client, ticker, idx, min_s=480):
        self.c, self.ticker, self.idx, self.min_s = client, ticker, idx, min_s
        self.where, self.repicks = {}, 0

    def place(self):
        info = self.c.place(self.ticker, self.idx)
        if info["status"] == 409 and "market_closed" in (info.get("error") or "") and self.repicks < 3:
            self.repicks += 1
            try:
                self.ticker, self.idx = self.c.pick_market(min_s=self.min_s, exclude={self.ticker})
            except SystemExit:
                return info
            print(f"  (market closed - switching to {self.ticker})")
            info = self.c.place(self.ticker, self.idx)
        if info.get("id"):
            self.where[info["id"]] = (self.ticker, self.idx)
        return info

    def cancel(self, oid):
        t, i = self.where.get(oid, (self.ticker, self.idx))
        return self.c.cancel(t, oid, i)


# ----------------------------------------------------------------------------- Polymarket US
class PolymarketUSClient:
    def __init__(self, key_id, secret_b64, session=None, api_base=None, gateway_base=None):
        from cryptography.hazmat.primitives.asymmetric import ed25519
        self.key_id = key_id
        self.sk = ed25519.Ed25519PrivateKey.from_private_bytes(base64.b64decode(secret_b64)[:32])
        self.s = session or requests.Session()
        self.api = api_base or PM_API_BASE
        self.gateway = gateway_base or PM_GATEWAY_BASE

    def _headers(self, method, path):
        ts = str(int(time.time() * 1000))
        sig = base64.b64encode(self.sk.sign(f"{ts}{method}{path}".encode())).decode()
        return {"X-PM-Access-Key": self.key_id, "X-PM-Timestamp": ts, "X-PM-Signature": sig,
                "Content-Type": "application/json"}

    def call(self, method, path, body=None, base=None, params=None, auth=True):
        headers = self._headers(method, path) if auth else {}
        t0 = time.perf_counter()
        w0 = time.time()
        r = self.s.request(method, (base or self.api) + path, headers=headers, params=params,
                           data=json.dumps(body) if body is not None else None, timeout=TIMEOUT_S)
        return r, time.perf_counter() - t0, w0, time.time()

    def pick_market(self, slug=None, windows_fn=None):
        """An open 15-minute BTC up/down window with at least 4 minutes left, plus its tick and minimum size.
        Uses the same paginated discovery as the recorder (the list is long, one page is not enough)."""
        best = None
        if slug:
            for base in (self.gateway, self.api):
                try:
                    r, *_ = self.call("GET", "/v1/markets", base=base, params={"slug": slug}, auth=False)
                    if r.status_code == 200 and (r.json().get("markets") or []):
                        best = r.json()["markets"][0]
                        break
                except requests.RequestException:
                    continue
            if best is None:
                raise SystemExit(f"Polymarket US: market {slug} not found")
        else:
            if windows_fn is None:
                import crypto_markets_us
                windows_fn = crypto_markets_us.fetch_us_windows
            now = time.time()
            wins = windows_fn(now, ("btc",), 3)
            cands = [(end, m) for (_a, end), m in wins.items() if end - now >= 240]
            if not cands:
                raise SystemExit(f"Polymarket US: found {len(wins)} open 15-minute BTC window(s) but none with 4+ minutes left. "
                                 "Run it again in a moment, or pass one with --slug")
            best = min(cands, key=lambda c: c[0])[1]
        tick = float(best.get("orderPriceMinTickSize") or 0.01)
        qty = max(1.0, float(best.get("minimumTradeQty") or 1))
        return best["slug"], tick, qty

    def place(self, slug, tick, qty):
        price = max(0.01, tick * round(0.01 / tick)) if tick else 0.01
        body = {"marketSlug": slug, "type": "ORDER_TYPE_LIMIT", "price": {"value": f"{price:.3f}", "currency": "USD"},
                "quantity": qty, "tif": "TIME_IN_FORCE_GOOD_TILL_CANCEL", "participateDontInitiate": True,
                "intent": "ORDER_INTENT_BUY_LONG", "manualOrderIndicator": "MANUAL_ORDER_INDICATOR_AUTOMATIC"}
        r, rtt, w0, w1 = self.call("POST", "/v1/orders", body=body)
        info = {"status": r.status_code, "rtt": rtt, "id": None, "filled": False}
        if r.status_code == 200:
            d = r.json()
            info["id"] = d.get("id")
            for ex in d.get("executions") or []:
                if ex.get("type") in ("EXECUTION_TYPE_FILL", "EXECUTION_TYPE_PARTIAL_FILL"):
                    info["filled"] = True
        else:
            info["error"] = r.text[:200]
        return info

    def cancel(self, slug, order_id):
        r, rtt, w0, w1 = self.call("POST", f"/v1/order/{order_id}/cancel", body={"marketSlug": slug})
        return {"status": r.status_code, "rtt": rtt, "ok": r.status_code == 200, "error": None if r.status_code == 200 else r.text[:200]}


def _iso(s):
    if not s:
        return None
    try:
        return datetime.fromisoformat(str(s).replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


# ----------------------------------------------------------------------------- the probe loop
def run_probe(name, place, cancel, n, gap_s, sleep=time.sleep):
    """place() -> dict(status, rtt, id, filled); cancel(order_id) -> dict(status, rtt, ok).
    Returns the lists of round trips and problems. Always cancels what it placed."""
    placed, cancelled = [], set()
    out = {"name": name, "create": [], "cancel": [], "rejected": 0, "errors": [], "attempts": n, "stopped": None}
    streak, last_sig = 0, None
    try:
        for i in range(n):
            info = place()
            if info["status"] not in (200, 201):                   # the same failure three times in a row: stop, don't spam
                sig = (info["status"], (info.get("error") or "")[:80])
                streak = streak + 1 if sig == last_sig else 1
                last_sig = sig
                if streak >= 3:
                    hint = explain(info["status"], info.get("error"))
                    out["errors"].append(f"order failed ({info['status']}): {info.get('error')}")
                    out["stopped"] = f"stopped after {i + 1} attempts: the same error repeated ({info['status']})." + (f" {hint}" if hint else "")
                    break
            else:
                streak, last_sig = 0, None
            if info["status"] in (200, 201) and info["id"]:
                placed.append(info["id"])
                out["create"].append(info["rtt"])
                if info["filled"]:
                    raise ProbeStop(f"{name}: an order reported a FILL - stopping. Check your positions.")
                c = cancel(info["id"])
                if c["ok"]:
                    cancelled.add(info["id"])
                    out["cancel"].append(c["rtt"])
                else:
                    out["errors"].append(f"cancel failed ({c['status']}): {c.get('error')}")
            elif info["status"] == 429:
                out["errors"].append("rate limited (429) - slowing down")
                sleep(max(gap_s, 2.0))
            elif info["status"] in (400, 409, 422):
                out["rejected"] += 1                               # e.g. post-only would have matched: safe
                out["errors"].append(f"order rejected ({info['status']}): {info.get('error')}")
            else:
                out["errors"].append(f"order failed ({info['status']}): {info.get('error')}")
            if i < n - 1:
                sleep(gap_s)
    finally:
        for oid in placed:                                          # never leave anything resting
            if oid not in cancelled:
                try:
                    if cancel(oid)["ok"]:
                        cancelled.add(oid)
                except Exception as e:  # noqa: BLE001
                    out["errors"].append(f"cleanup cancel failed for {oid}: {type(e).__name__}")
        out["left_resting"] = [o for o in placed if o not in cancelled]
    return out


def stats(xs):
    if not xs:
        return None
    s = sorted(xs)
    p90 = s[min(len(s) - 1, int(round(0.9 * (len(s) - 1))))]
    return {"n": len(s), "median": statistics.median(s) * 1000, "p90": p90 * 1000, "max": s[-1] * 1000, "min": s[0] * 1000}


def report(res, assumed_ms):
    lines = [f"\n{res['name']}: {len(res['create'])} orders placed and cancelled of {res['attempts']} attempts"]
    cr, ca = res["create"], res["cancel"]
    warm = cr[1:] if len(cr) > 3 else cr                              # the first call also pays for the TLS handshake
    for label, xs in (("place order", warm), ("cancel order", ca[1:] if len(ca) > 3 else ca)):
        s = stats(xs)
        if s:
            lines.append(f"  {label:<13} median {s['median']:6.0f} ms | 90th pct {s['p90']:6.0f} ms | worst {s['max']:6.0f} ms | best {s['min']:6.0f} ms  (n={s['n']})")
    if cr:
        lines.append(f"  first order (includes connection setup): {cr[0] * 1000:.0f} ms")
    s = stats(warm)
    if s:
        verdict = "faster than" if s["median"] <= assumed_ms else "SLOWER than"
        lines.append(f"  paper trading assumed {assumed_ms:.0f} ms per order -> your median is {verdict} that")
    if res.get("stopped"):
        lines.append(f"  STOPPED EARLY - {res['stopped']}")
    if res["rejected"]:
        lines.append(f"  {res['rejected']} orders were rejected (post-only protection or bad parameters)")
    for e in res["errors"][:5]:
        lines.append(f"  note: {e}")
    if res["left_resting"]:
        lines.append(f"  !!! {len(res['left_resting'])} order(s) may still be resting: {res['left_resting']} - cancel them in the app")
    return "\n".join(lines)


def _kalshi(args):
    if args.env == "demo":
        key_id, key_path = _clean(os.getenv("KALSHI_DEMO_KEY_ID")), _resolve(os.getenv("KALSHI_DEMO_PRIVATE_KEY_PATH"))
        hint = "KALSHI_DEMO_KEY_ID / KALSHI_DEMO_PRIVATE_KEY_PATH (create demo keys at demo.kalshi.co)"
    else:
        key_id, key_path = _clean(os.getenv("KALSHI_KEY_ID")), _resolve(os.getenv("KALSHI_PRIVATE_KEY_PATH"))
        hint = "KALSHI_KEY_ID / KALSHI_PRIVATE_KEY_PATH"
    if not key_id or not key_path:
        raise SystemExit(f"Missing Kalshi credentials in .env: {hint}")
    c = KalshiClient(args.env, key_id, key_path)
    ticker, idx = c.pick_market(args.ticker, min_s=int(args.min_minutes * 60))
    if not getattr(args, "quiet", False):
        print(f"Kalshi {args.env.upper()}: probing market {ticker} (shard {0 if idx is None else idx}; {args.n} orders, {args.gap}s apart)")
    funds = c.shard_has_funds(idx)
    if funds is False:
        raise SystemExit("Your Kalshi account shows no balance on this market's shard, so orders would be refused. "
                         "Add funds (on the demo site for demo) or move funds to this shard, then run again.")
    if funds is None:
        print("  (could not read the shard balance - continuing; the run stops by itself if orders are refused)")
    runner = KalshiRunner(c, ticker, idx, min_s=int(args.min_minutes * 60))
    return run_probe(f"Kalshi ({args.env})", runner.place, runner.cancel, args.n, args.gap)


def _polymarket(args):
    key_id, secret = _clean(os.getenv("POLYMARKET_US_KEY_ID")), _clean(os.getenv("POLYMARKET_US_SECRET_KEY"))
    if not key_id or not secret:
        raise SystemExit("Missing Polymarket US credentials in .env: POLYMARKET_US_KEY_ID / POLYMARKET_US_SECRET_KEY")
    c = PolymarketUSClient(key_id, secret)
    slug, tick, qty = c.pick_market(args.slug)
    if not getattr(args, "quiet", False):
        print(f"Polymarket US: probing market {slug} (tick {tick}, {qty:g} contract(s), {args.n} orders, {args.gap}s apart)")
    return run_probe("Polymarket US", lambda: c.place(slug, tick, qty), lambda oid: c.cancel(slug, oid), args.n, args.gap)


def overnight(a, steps, sleep=time.sleep, clock=time.time, log_path=None):
    """Run a small batch on each platform every --every-minutes for --hours, log every order's timing to a CSV,
    print one line per batch and a summary at the end (or when you press Ctrl+C). Orders are the same harmless
    post-only $0.01 buys that are cancelled at once; anything still resting is cancelled even on Ctrl+C."""
    import csv as _csv
    end = clock() + a.hours * 3600
    rows = {}                                                         # (platform, op) -> [(epoch, ms)]
    out = None
    if log_path:
        os.makedirs(os.path.dirname(log_path), exist_ok=True)
        out = open(log_path, "w", newline="")
        w = _csv.writer(out)
        w.writerow(["time_local", "platform", "operation", "ms"])
    fails, batch = 0, 0
    try:
        while True:
            batch += 1
            t0 = clock()
            bits = []
            ok_any = False
            for which, fn, _assumed in steps:
                try:
                    res = fn(a)
                except ProbeStop:
                    raise
                except (SystemExit, Exception) as e:  # noqa: BLE001 - a bad batch must not end an overnight run
                    bits.append(f"{which}: skipped ({str(e)[:70] or type(e).__name__})")
                    continue
                ok_any = True
                for op, xs in (("place", res["create"]), ("cancel", res["cancel"])):
                    for x in xs:
                        rows.setdefault((which, op), []).append((t0, x * 1000))
                        if out:
                            w.writerow([datetime.fromtimestamp(t0).strftime("%Y-%m-%d %H:%M:%S"), which, op, f"{x * 1000:.1f}"])
                if out:
                    out.flush()
                p, c = stats(res["create"][1:] if len(res["create"]) > 3 else res["create"]), stats(res["cancel"])
                bits.append(f"{which}: place {p['median']:.0f}/{p['p90']:.0f} ms, cancel {c['median']:.0f} ms" if p and c else f"{which}: no orders went through")
                if res.get("stopped"):
                    bits[-1] += f" (stopped early: {res['stopped'][:60]})"
            print(f"{datetime.fromtimestamp(t0).strftime('%H:%M')}  batch {batch}:  " + "  |  ".join(bits), flush=True)
            a.quiet = True
            fails = 0 if ok_any else fails + 1
            if fails >= 5:
                print("Five batches in a row got nothing through - stopping.")
                break
            nxt = t0 + a.every_minutes * 60
            if nxt >= end:
                break
            sleep(max(0.0, nxt - clock()))
    except KeyboardInterrupt:
        print("\nStopped by you - summarising what was collected.")
    finally:
        if out:
            out.close()
    return rows


def overnight_summary(rows):
    lines = ["\nOVERNIGHT SUMMARY (milliseconds)"]
    for (which, op), xs in sorted(rows.items()):
        v = sorted(x for _, x in xs)
        if not v:
            continue
        p90 = v[min(len(v) - 1, int(round(0.9 * (len(v) - 1))))]
        lines.append(f"  {which:<11} {op:<7} n={len(v):>4} | median {statistics.median(v):6.0f} | 90th {p90:6.0f} | 99th {v[min(len(v) - 1, int(round(0.99 * (len(v) - 1))))]:6.0f} | worst {v[-1]:6.0f}")
    hours = {}
    for (which, op), xs in rows.items():
        if op != "place":
            continue
        for t, x in xs:
            hours.setdefault((datetime.fromtimestamp(t).strftime("%H:00"), which), []).append(x)
    if hours:
        lines.append("  placing an order, median by hour of the night:")
        for h in sorted({k[0] for k in hours}):
            cells = [f"{w} {statistics.median(hours[(h, w)]):5.0f} ms (n={len(hours[(h, w)])})" for w in ("kalshi", "polymarket") if (h, w) in hours]
            lines.append(f"    {h}   " + "   ".join(cells))
    return "\n".join(lines)


def main():
    ap = argparse.ArgumentParser(description="Measure real order round-trip times (post-only $0.01 orders, cancelled at once)")
    ap.add_argument("--platform", choices=["kalshi", "polymarket", "both"], default="kalshi")
    ap.add_argument("--env", choices=["demo", "prod"], default="demo", help="Kalshi environment (default: demo)")
    ap.add_argument("--n", type=int, default=20, help="orders per platform (default 20)")
    ap.add_argument("--gap", type=float, default=1.0, help="seconds between orders (default 1.0)")
    ap.add_argument("--ticker", help="Kalshi market ticker (default: an open one)")
    ap.add_argument("--min-minutes", type=float, default=8.0, help="prefer a Kalshi market with at least this many minutes left (default 8)")
    ap.add_argument("--slug", help="Polymarket US market slug (default: an open 15-minute BTC window)")
    ap.add_argument("--hours", type=float, default=0.0, help="overnight mode: keep probing for this many hours (default 0 = one run)")
    ap.add_argument("--every-minutes", type=float, default=10.0, help="overnight mode: start a new batch this often (default 10)")
    ap.add_argument("--yes-real-orders", action="store_true", help="required for live accounts (Kalshi prod / Polymarket US)")
    a = ap.parse_args()
    a.n = max(3, min(a.n, 100))
    a.gap = max(0.5, a.gap)

    live = (a.platform in ("polymarket", "both")) or (a.platform in ("kalshi", "both") and a.env == "prod")
    if live and not a.yes_real_orders:
        raise SystemExit("This would place real orders on a LIVE account. They are post-only $0.01 buys of 1 contract that "
                         "cannot fill and are cancelled at once - add --yes-real-orders to confirm.")
    steps = []
    if a.platform in ("kalshi", "both"):
        steps.append(("kalshi", _kalshi, 150.0))
    if a.platform in ("polymarket", "both"):
        steps.append(("polymarket", _polymarket, 200.0))
    if a.hours > 0:
        a.every_minutes = max(1.0, a.every_minutes)
        if a.n > 30:
            a.n = 30                                              # keep each overnight batch short
        path = os.path.join(BASE_DIR, "data", "latency_" + datetime.now().strftime("%Y%m%d_%H%M%S") + ".csv")
        print(f"Overnight mode: a batch of {a.n} orders per platform every {a.every_minutes:g} minutes for {a.hours:g} hours. "
              f"Every timing is logged to {path}. Ctrl+C stops it and prints the summary.")
        try:
            rows = overnight(a, steps, log_path=path)
        except ProbeStop as e:
            print(f"\nSTOPPED: {e}")
            sys.exit(1)
        print(overnight_summary(rows))
        return
    failed = False
    for which, fn, assumed in steps:
        try:
            print(report(fn(a), assumed), flush=True)           # show this platform's results right away
        except ProbeStop as e:
            print(f"\nSTOPPED: {e}")
            sys.exit(1)
        except SystemExit as e:
            print(f"\n{which}: {e}" if str(e) else f"\n{which}: stopped")
            failed = True                                       # keep going: the other platform can still run
    print("\nTip: run it at a few different times of day, and again from a cloud server if you ever consider going live.")
    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
