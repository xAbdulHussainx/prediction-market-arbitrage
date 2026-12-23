"""
LIVE-TRADING DRY RUN - decides exactly like the paper trader, builds the REAL orders, sends NONE.

Every time the paper trader sees a tradable gap, this module builds the two orders a real trade would need:

    first leg   Polymarket US   (the leg that can disappear)        immediate-or-cancel limit order
    hedge leg   Kalshi          (sent once the first leg filled)    immediate-or-cancel limit order

...runs a long list of self-checks on them, writes them to data/dryrun_plans_*.csv and logs
"DRY-RUN WOULD SEND ...". For Polymarket US it also asks the exchange's own PREVIEW endpoint
(POST /v1/order/preview - validates an order without placing it) whether the order is well formed,
for the first plans and then every few. NOTHING in this file can place an order: the only network call is the
preview call, and a test checks that no order endpoint is ever touched.

THE TWO CONVENTIONS THAT WOULD COST REAL MONEY IF WRONG (both are checked here)
  Kalshi (V2 orders): everything is quoted on the YES side. side "bid" = BUY YES, side "ask" = SELL YES
    (selling YES is the same as buying NO at 1 - price). count is a string like "5.00", price like "0.5600".
  Polymarket US: to SELL Up you BUY the opposite (NO) side - intent ORDER_INTENT_BUY_SHORT. The docs say
    price.value is ALWAYS the long (YES) side's price, even for short intents; an unofficial client says the
    opposite. So at start-up we preview a BUY_LONG and a BUY_SHORT at the same price and compare the estimated
    cost the exchange returns: that tells us which convention is real. Until that check succeeds the plans are
    marked "UNVERIFIED" and live trading must not be enabled.

Risk limits built in (they will carry over to live mode): at most LIVE_MAX_CONTRACTS (default 5) per trade, one
trade in flight at a time, the hedge leg may never be priced worse than break-even, and a file named STOP next
to the program stops all planning at once.
"""

import base64
import csv
import json
import logging
import math
import os
import queue
import threading
import time
import uuid
from collections import Counter
from dataclasses import dataclass
from datetime import datetime

import requests

from fees import KALSHI_RATE, POLY_CRYPTO_RATE, per_contract, per_contract_crypto

log = logging.getLogger("live_trader")

PM_API_BASE = os.getenv("PM_API_BASE", "https://api.polymarket.us")
PREVIEW_PATH = "/v1/order/preview"
ORDER_PATHS = ("/v1/orders", "/portfolio/events/orders")          # a dry run must never touch these
KALSHI_TICK = 0.001                                              # order books show 3 decimals; limits are rounded to it
SHORT_SEMANTICS = ("long_side_price", "instrument_price")


@dataclass
class LiveConfig:
    max_contracts: int = int(os.getenv("LIVE_MAX_CONTRACTS", "5"))
    max_open_plans: int = 1                 # one trade in flight at a time (across all markets)
    plan_hold_s: float = 3.0                # how long a plan counts as "in flight" in the dry run
    min_net_edge: float = 0.01              # same threshold as the paper trader (per contract, after both fees)
    hedge_floor: float = 0.0                # worst acceptable net edge on the hedge leg (0 = break-even)
    stop_file: str = os.getenv("LIVE_STOP_FILE", "STOP")
    preview_first: int = 20                 # preview the Polymarket order of the first N plans...
    preview_every: int = 10                 # ...then of every Nth plan
    preview_gap_s: float = 1.0              # never preview faster than this


# ------------------------------------------------------------------ Kalshi's price grid
# Learned from a live run: Kalshi refused 10 orders as "invalid_price". Its 15-minute crypto markets use WHOLE-CENT prices
# between 10 and 90 cents and 0.1-cent prices outside that band (in 479,485 recorded bids between 10c and 90c, 0.0% were
# not whole cents; below 10c and above 90c about 90% were). An order must be on that grid or it is refused.
def kalshi_tick(price):
    return 0.001 if (price < 0.10 - 1e-9 or price > 0.90 + 1e-9) else 0.01


def valid_kalshi_price(price):
    t = kalshi_tick(price)
    return 0.001 - 1e-9 <= price <= 0.999 + 1e-9 and abs(price / t - round(price / t)) < 1e-6


def round_kalshi(price, direction):
    """Nearest VALID Kalshi price: 'down' for buy limits (never pay more), 'up' for sell limits (never accept less)."""
    p = min(max(price, 0.001), 0.999)
    for _ in range(3):                                  # rounding can move a price across the 10c / 90c boundary
        q = round_to_tick(p, kalshi_tick(p), direction)
        if abs(q - p) < 1e-12:
            break
        p = q
    return round(min(max(p, 0.001), 0.999), 4)


# ------------------------------------------------------------------ small helpers
def round_to_tick(price, tick, direction):
    """Round onto the exchange's price grid. 'down' for buy limits (never pay more), 'up' for sell limits."""
    steps = price / tick
    n = math.floor(steps + 1e-9) if direction == "down" else math.ceil(steps - 1e-9)
    return round(n * tick, 6)


def _qty_value(q):
    return int(q) if float(q).is_integer() else float(q)


# ------------------------------------------------------------------ order builders (NO network)
def kalshi_order(entry, action, price, qty):
    """action: 'buy_yes' (side bid) or 'sell_yes' (side ask). IOC so nothing can be left resting."""
    body = {"ticker": entry["kalshi_ticker"], "client_order_id": str(uuid.uuid4()),
            "side": "bid" if action == "buy_yes" else "ask",
            "count": f"{float(qty):.2f}", "price": f"{price:.4f}",
            "time_in_force": "immediate_or_cancel", "self_trade_prevention_type": "taker_at_cross",
            "cancel_order_on_pause": True}
    if entry.get("k_shard") is not None:
        body["exchange_index"] = entry["k_shard"]
    return {"exchange": "kalshi", "method": "POST", "path": "/portfolio/events/orders", "body": body}


def polymarket_order(entry, action, long_price, qty, semantics="long_side_price"):
    """action: 'buy_up' (BUY_LONG) or 'sell_up' (= BUY the opposite side, BUY_SHORT).
    long_price is the price of the UP (YES/long) contract either way."""
    tick = float(entry.get("p_tick") or 0.01)
    if action == "buy_up":
        intent, value = "ORDER_INTENT_BUY_LONG", round_to_tick(long_price, tick, "down")   # never pay more than planned
    else:
        limit_long = round_to_tick(long_price, tick, "up")                                  # never accept less than planned
        intent = "ORDER_INTENT_BUY_SHORT"
        value = limit_long if semantics == "long_side_price" else round(1.0 - limit_long, 6)
    body = {"marketSlug": entry["polymarket_slug"], "intent": intent, "type": "ORDER_TYPE_LIMIT",
            "price": {"value": f"{value:.3f}", "currency": "USD"}, "quantity": _qty_value(qty),
            "tif": "TIME_IN_FORCE_IMMEDIATE_OR_CANCEL",
            "manualOrderIndicator": "MANUAL_ORDER_INDICATOR_AUTOMATIC"}
    return {"exchange": "polymarket", "method": "POST", "path": "/v1/orders", "body": body}


def build_plan(entry, direction, qty, k_px, p_px, cfg, semantics="long_side_price", paper_tid=None, now=None):
    """The two orders for one trade, or (None, reason). direction K_BUY = buy Up on Kalshi / sell Up on Polymarket US;
    K_SELL = the reverse. k_px / p_px are the prices that were showing when the signal fired."""
    fk, fp = per_contract(k_px, KALSHI_RATE), per_contract_crypto(p_px, POLY_CRYPTO_RATE)
    gross = (p_px - k_px) if direction == "K_BUY" else (k_px - p_px)
    net = gross - fk - fp
    if net < cfg.min_net_edge:
        return None, f"net edge {net * 100:.2f}c is below the {cfg.min_net_edge * 100:.1f}c minimum"
    tick_p = float(entry.get("p_tick") or 0.01)
    if direction == "K_BUY":
        # first: sell Up on Polymarket at >= p_px (BUY_SHORT). hedge: buy Up on Kalshi at <= the break-even price.
        first = polymarket_order(entry, "sell_up", p_px, qty, semantics)
        p_long = round_to_tick(p_px, tick_p, "up")
        k_limit = round_kalshi(p_long - fk - fp - cfg.hedge_floor, "down")
        hedge = kalshi_order(entry, "buy_yes", k_limit, qty)
        cash_k, cash_p = qty * k_limit, qty * (1.0 - p_long)
        locked = (p_long - k_limit) - fk - fp
    else:
        first = polymarket_order(entry, "buy_up", p_px, qty, semantics)
        p_long = round_to_tick(p_px, tick_p, "down")
        k_limit = round_kalshi(p_long + fk + fp + cfg.hedge_floor, "up")
        hedge = kalshi_order(entry, "sell_yes", k_limit, qty)
        cash_k, cash_p = qty * (1.0 - k_limit), qty * p_long
        locked = (k_limit - p_long) - fk - fp
    plan = {"label": entry.get("label", ""), "direction": direction, "qty": qty, "paper_tid": paper_tid,
            "k_px": k_px, "p_px": p_px, "gross": gross, "fees": fk + fp, "net": net, "k_limit": k_limit,
            "p_long_limit": p_long, "worst_case_net": locked, "cash_kalshi": cash_k, "cash_polymarket": cash_p,
            "legs": [first, hedge], "semantics": semantics, "ts": now or time.time()}
    return plan, None


def verify_plan(plan, entry, cfg):
    """Independent re-check of a finished plan from the REQUEST BODIES alone (so a bug in a builder shows up).
    Returns a list of problems; empty means every check passed."""
    bad = []
    first, hedge = plan["legs"]
    pm, k = first["body"], hedge["body"]
    qty = plan["qty"]
    if not (1 <= qty <= cfg.max_contracts):
        bad.append(f"quantity {qty} outside 1..{cfg.max_contracts}")
    if pm["marketSlug"] != entry["polymarket_slug"] or k["ticker"] != entry["kalshi_ticker"]:
        bad.append("an order points at the wrong market")
    if float(k["count"]) != float(qty) or float(pm["quantity"]) != float(qty):
        bad.append("the two legs have different quantities")
    if k["time_in_force"] != "immediate_or_cancel" or pm["tif"] != "TIME_IN_FORCE_IMMEDIATE_OR_CANCEL":
        bad.append("an order could rest on the book (not immediate-or-cancel)")
    if entry.get("k_shard") is not None and k.get("exchange_index") != entry["k_shard"]:
        bad.append("Kalshi shard not set on the order")
    kp, pv = float(k["price"]), float(pm["price"]["value"])
    if not (0 < kp < 1) or not (0 < pv < 1):
        bad.append("a price is outside 0..1")
    elif not valid_kalshi_price(kp):
        bad.append(f"Kalshi price {kp} is not on Kalshi's price grid (whole cents between 10c and 90c) - it would be refused")
    # the two legs must cancel each other: one long Up, one short Up
    kalshi_long = k["side"] == "bid"
    pm_long = pm["intent"] == "ORDER_INTENT_BUY_LONG"
    if kalshi_long == pm_long:
        bad.append("BOTH legs are on the same side of Up - they would not hedge each other")
    if plan["direction"] == "K_BUY" and not (kalshi_long and pm["intent"] == "ORDER_INTENT_BUY_SHORT"):
        bad.append("K_BUY must be Kalshi bid + Polymarket BUY_SHORT")
    if plan["direction"] == "K_SELL" and not ((not kalshi_long) and pm_long):
        bad.append("K_SELL must be Kalshi ask + Polymarket BUY_LONG")
    # money check: what the pair costs vs the $1 it pays back
    p_long = pv if (pm_long or plan["semantics"] == "long_side_price") else 1.0 - pv
    cost = (kp + (1.0 - p_long)) if kalshi_long else ((1.0 - kp) + p_long)
    if cost > 1.0 - plan["fees"] + 1e-6:
        bad.append(f"the pair costs {cost:.3f} against a $1 payout - no profit left after fees")
    if plan["worst_case_net"] < cfg.hedge_floor - 1e-9:
        bad.append("worst-case hedge price loses money")
    if plan["net"] < cfg.min_net_edge - 1e-9:
        bad.append("planned edge below the minimum")
    return bad


# ------------------------------------------------------------------ Polymarket US preview (the ONLY call this file makes)
class PreviewClient:
    """Polymarket US order preview. The exchange answered the bare order body with 400 "Request is required", so the
    order is sent inside {"request": {...}}. If an answer says the ENVELOPE is wrong, the other shape is tried once,
    and whichever works is remembered. Only /v1/order/preview is ever called."""
    ENVELOPE_ERRORS = ("request is required", "unknown field", "cannot find field", "invalid json")

    def __init__(self, key_id, secret_b64, session=None, api_base=None):
        from cryptography.hazmat.primitives.asymmetric import ed25519
        self.key_id = key_id
        self.sk = ed25519.Ed25519PrivateKey.from_private_bytes(base64.b64decode(secret_b64)[:32])
        self.s = session or requests.Session()
        self.base = api_base or PM_API_BASE
        self.shape = None                                           # "wrapped" or "raw", once known

    def _post(self, payload):
        ts = str(int(time.time() * 1000))
        sig = base64.b64encode(self.sk.sign(f"{ts}POST{PREVIEW_PATH}".encode())).decode()
        headers = {"X-PM-Access-Key": self.key_id, "X-PM-Timestamp": ts, "X-PM-Signature": sig, "Content-Type": "application/json"}
        t0 = time.perf_counter()
        r = self.s.request("POST", self.base + PREVIEW_PATH, headers=headers, data=json.dumps(payload), timeout=10)
        ms = (time.perf_counter() - t0) * 1000
        try:
            data = r.json()
        except ValueError:
            data = {"raw": r.text[:400]}
        return {"status": r.status_code, "json": data, "ms": ms}

    def preview(self, body):
        shapes = [self.shape] if self.shape else ["wrapped", "raw"]
        last = None
        for sh in shapes:
            last = self._post({"request": body} if sh == "wrapped" else body)
            last["shape"] = sh
            if last["status"] == 200:
                self.shape = sh
                return last
            if not any(e in json.dumps(last["json"]).lower() for e in self.ENVELOPE_ERRORS):
                break                                               # the order itself was refused: do not try the other envelope
        return last


def _find_cost(obj):
    """The estimated cost in a preview response (shape unknown: look for a key containing 'estimatedcost')."""
    if isinstance(obj, dict):
        for k, v in obj.items():
            if "estimatedcost" in str(k).lower().replace("_", ""):
                if isinstance(v, dict):
                    v = v.get("value")
                try:
                    return float(v)
                except (TypeError, ValueError):
                    pass
        for v in obj.values():
            r = _find_cost(v)
            if r is not None:
                return r
    elif isinstance(obj, list):
        for v in obj:
            r = _find_cost(v)
            if r is not None:
                return r
    return None


_NOISY = {"marketMetadata", "icon", "logo", "team", "teamId", "safeName", "alias"}


def compact(obj, depth=0):
    """A short view of a preview reply: drop the bulky market/team/icon blocks."""
    if isinstance(obj, dict):
        return {k: compact(v, depth + 1) for k, v in obj.items() if k not in _NOISY}
    if isinstance(obj, list):
        return [compact(v, depth + 1) for v in obj[:6]]
    return obj


def echo_mismatch(plan, order):
    """Compare the order the exchange echoes with the order we MEANT. Returns a problem text or None."""
    if not order:
        return None
    body = plan["legs"][0]["body"]
    short = body["intent"] == "ORDER_INTENT_BUY_SHORT"
    want_side = "ORDER_SIDE_SELL" if short else "ORDER_SIDE_BUY"
    want_price = plan["p_long_limit"]
    got_price = _num(order.get("price"))
    bad = []
    if order.get("side") != want_side:
        bad.append(f"side {order.get('side')} (wanted {want_side})")
    if got_price is None or abs(got_price - want_price) > 1e-6:
        bad.append(f"Up-side price {got_price} (wanted {want_price})")
    if _num(order.get("quantity")) is not None and abs(_num(order.get("quantity")) - plan["qty"]) > 1e-9:
        bad.append(f"quantity {order.get('quantity')} (wanted {plan['qty']})")
    return "; ".join(bad) or None


def echoed_order(resp_json):
    o = resp_json.get("order") if isinstance(resp_json, dict) else None
    return o if isinstance(o, dict) else None


def _num(x):
    if isinstance(x, dict):
        x = x.get("value")
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def semantics_from_echo(order, requested):
    """What the exchange did with a BUY_SHORT whose price.value was `requested`, from the order it echoes back.
    The short side is synthetic: buying NO is the same as SELLING the long (Yes) side. If the echo is a SELL at the
    SAME price value, price.value is the long side's price. A SELL at 1 - requested, or a BUY at the same price,
    would mean price.value is the short side's own price."""
    if not order or order.get("intent") != "ORDER_INTENT_BUY_SHORT":
        return None
    price, side = _num(order.get("price")), order.get("side")
    if price is None:
        return None
    if side == "ORDER_SIDE_SELL":
        if abs(price - requested) < 1e-6:
            return "long_side_price"
        if abs(price - (1.0 - requested)) < 1e-6:
            return "instrument_price"
    elif side == "ORDER_SIDE_BUY" and abs(price - requested) < 1e-6:
        return "instrument_price"
    return None


def calibrate_short_price(preview_fn, slug, price=0.60):
    """Preview BUY_LONG and BUY_SHORT at the same price value and see what the exchange says they cost.
    Returns {'semantics': 'long_side_price' | 'instrument_price' | 'unknown', ...}."""
    out = {"semantics": "unknown", "long_cost": None, "short_cost": None, "detail": "", "raw": {}, "json": {}}
    bodies = {}
    for name, intent in (("long", "ORDER_INTENT_BUY_LONG"), ("short", "ORDER_INTENT_BUY_SHORT")):
        bodies[name] = {"marketSlug": slug, "intent": intent, "type": "ORDER_TYPE_LIMIT",
                        "price": {"value": f"{price:.3f}", "currency": "USD"}, "quantity": 1,
                        "tif": "TIME_IN_FORCE_IMMEDIATE_OR_CANCEL"}
    for name in ("long", "short"):
        try:
            r = preview_fn(bodies[name])
        except Exception as e:  # noqa: BLE001
            out["detail"] = f"{name} preview failed: {type(e).__name__}: {e}"
            return out
        out["raw"][name] = json.dumps(r["json"])[:400]
        if r["status"] != 200:
            out["detail"] = f"{name} preview refused ({r['status']}): {json.dumps(r['json'])[:300]}"
            return out
        out[f"{name}_cost"] = _find_cost(r["json"])
        out.setdefault("json", {})[name] = r["json"]
    lc, sc = out["long_cost"], out["short_cost"]
    from_echo = semantics_from_echo(echoed_order(out["json"]["short"]), price)
    from_cost = None
    if lc is not None and sc is not None and abs(lc - price) <= 0.08:
        from_cost = "long_side_price" if abs(sc - (1 - price)) < abs(sc - price) else "instrument_price"
    if from_echo and from_cost and from_echo != from_cost:
        out["detail"] = f"the echoed order says {from_echo} but the estimated cost says {from_cost} - cannot trust either"
        return out
    out["semantics"] = from_echo or from_cost or "unknown"
    if out["semantics"] == "unknown":
        out["detail"] = "the preview answered, but its reply did not show how the short-side price is read (no echoed order, no cost)"
    elif from_echo == "long_side_price" or (not from_echo and from_cost == "long_side_price"):
        how = "the exchange turned BUY_SHORT into a SELL of the Yes side at the same price value" if from_echo else f"BUY_SHORT at {price} costs about {sc:.3f} = 1 - {price}"
        out["detail"] = f"{how}: price.value is the LONG (Yes) side's price, as documented"
    else:
        out["detail"] = "price.value is the SHORT side's own price (the opposite of what the docs say)"
    return out


# ------------------------------------------------------------------ the dry run
PLAN_COLUMNS = ["plan_id", "time_local", "label", "direction", "qty", "paper_tid", "status", "problems",
                "first_leg", "hedge_leg", "k_side", "k_limit", "pm_intent", "pm_price_value", "expected_net_c",
                "gross_c", "fees_c", "worst_case_net_c", "cash_kalshi", "cash_polymarket", "semantics",
                "semantics_verified", "kalshi_body", "polymarket_body"]
PREVIEW_COLUMNS = ["plan_id", "time_local", "label", "http_status", "ms", "estimated_cost", "expected_cost", "response"]


class DryRun:
    def __init__(self, entries_fn, cfg=None, out_dir="data", stamp=None, preview_client=None, sync_preview=False,
                 now=time.time, on_log=None):
        self.cfg = cfg or LiveConfig()
        self.entries_fn = entries_fn
        self.preview_client = preview_client
        self.sync = sync_preview
        self.now = now
        self.log = on_log or (lambda s: log.info(s))
        self.semantics, self.verified = "long_side_price", False
        self.calibration = None
        self.counts = Counter()
        self.n_plans = 0
        self.busy_until = 0.0
        self.last_preview = 0.0
        self._warned_stop = False
        self.calib_attempts, self.calib_last = 0, 0.0
        stamp = stamp or datetime.now().strftime("%Y%m%d_%H%M%S")
        os.makedirs(out_dir, exist_ok=True)
        self.plan_path = os.path.join(out_dir, f"dryrun_plans_{stamp}.csv")
        self.preview_path = os.path.join(out_dir, f"dryrun_previews_{stamp}.csv")
        self._pf = open(self.plan_path, "w", newline="")
        self._pw = csv.writer(self._pf)
        self._pw.writerow(PLAN_COLUMNS)
        self._vf = open(self.preview_path, "w", newline="")
        self._vw = csv.writer(self._vf)
        self._vw.writerow(PREVIEW_COLUMNS)
        self._lock = threading.Lock()
        self._q = queue.Queue()
        if preview_client is not None and not sync_preview:
            threading.Thread(target=self._preview_worker, daemon=True).start()

    # ---- start-up check of the Polymarket short-price convention
    def calibrate(self, slug):
        if self.preview_client is None:
            self.log("DRY-RUN: no Polymarket previews (no key) - the short-side price convention is UNVERIFIED")
            return None
        self.calib_attempts += 1
        self.calib_last = time.time()
        res = calibrate_short_price(self.preview_client.preview, slug)
        self.calibration = res
        if res["semantics"] in SHORT_SEMANTICS:
            self.semantics, self.verified = res["semantics"], True
            self.log(f"DRY-RUN CHECK OK: {res['detail']}")
        else:
            self.log(f"DRY-RUN CHECK FAILED - convention UNVERIFIED (assuming the documented one): {res['detail']}")
        return res

    # ---- called by the paper trader for every signal
    def on_signal(self, tr):
        if os.path.exists(self.cfg.stop_file):
            self.counts["skipped: STOP file present"] += 1
            if not self._warned_stop:
                self._warned_stop = True
                self.log(f"DRY-RUN: the file {self.cfg.stop_file} exists - planning is switched off")
            return
        self._warned_stop = False
        entry = (self.entries_fn() or {}).get(tr.label)
        if entry is None:
            self.counts["skipped: unknown market"] += 1
            return
        now = self.now()
        if now < self.busy_until:
            self.counts["skipped: another plan in flight"] += 1
            return
        qty = int(min(self.cfg.max_contracts, math.floor(tr.qty)))
        min_q = max(1.0, float(entry.get("p_min_qty") or 1))
        if qty < min_q:
            self.counts["skipped: below minimum size"] += 1
            return
        plan, why = build_plan(entry, tr.dir, qty, tr.sig["k_px"], tr.sig["p_px"], self.cfg, self.semantics, tr.tid, now)
        if plan is None:
            self.counts["skipped: edge below minimum"] += 1
            return
        problems = verify_plan(plan, entry, self.cfg)
        self.n_plans += 1
        plan["plan_id"] = self.n_plans
        status = "planned" if not problems else "REJECTED_BY_SELF_CHECK"
        self.counts[status] += 1
        if problems:
            self.log(f"DRY-RUN #{plan['plan_id']} [{plan['label']}] REJECTED BY SELF-CHECK: " + "; ".join(problems))
        else:
            self.busy_until = now + self.cfg.plan_hold_s
            self.log(self._describe(plan))
            if plan["plan_id"] <= 3:                                # show the full request bodies for the first few
                for leg in plan["legs"]:
                    self.log(f"    {leg['exchange']} {leg['method']} {leg['path']} {json.dumps(leg['body'])}")
        self._write_plan(plan, status, problems)
        if not problems and self.preview_client is not None and (plan["plan_id"] <= self.cfg.preview_first
                                                                  or plan["plan_id"] % self.cfg.preview_every == 0):
            self._request_preview(plan)

    def _describe(self, p):
        first, hedge = p["legs"]
        pm, k = first["body"], hedge["body"]
        what = "BUY Up on Kalshi / SELL Up on Polymarket US" if p["direction"] == "K_BUY" else "SELL Up on Kalshi / BUY Up on Polymarket US"
        return (f"DRY-RUN WOULD SEND #{p['plan_id']} [{p['label']}] {what} x{p['qty']} | planned edge {p['net'] * 100:.1f}c net | "
                f"1) Polymarket US {pm['intent'].replace('ORDER_INTENT_', '')} at {pm['price']['value']} IOC | "
                f"2) Kalshi {k['side']} at {'<=' if k['side'] == 'bid' else '>='} {k['price']} IOC (worst acceptable) | "
                f"cash needed Kalshi ${p['cash_kalshi']:.2f} / Polymarket ${p['cash_polymarket']:.2f}"
                + ("" if self.verified else " | UNVERIFIED price convention"))

    def _write_plan(self, p, status, problems):
        first, hedge = p["legs"]
        row = [p["plan_id"], datetime.fromtimestamp(p["ts"]).strftime("%m-%d %H:%M:%S.%f")[:-3], p["label"], p["direction"], p["qty"],
               p["paper_tid"], status, "; ".join(problems), "polymarket", "kalshi", hedge["body"]["side"], hedge["body"]["price"],
               first["body"]["intent"], first["body"]["price"]["value"], round(p["net"] * 100, 2), round(p["gross"] * 100, 2),
               round(p["fees"] * 100, 2), round(p["worst_case_net"] * 100, 2), round(p["cash_kalshi"], 2), round(p["cash_polymarket"], 2),
               p["semantics"], self.verified, json.dumps(hedge["body"]), json.dumps(first["body"])]
        with self._lock:
            self._pw.writerow(row)
            self._pf.flush()

    # ---- Polymarket preview of the first leg (never places anything)
    def _request_preview(self, plan):
        if self.sync:
            self._do_preview(plan)
        else:
            self._q.put(plan)

    def _preview_worker(self):
        while True:
            plan = self._q.get()
            wait = self.cfg.preview_gap_s - (time.time() - self.last_preview)
            if wait > 0:
                time.sleep(wait)
            self._do_preview(plan)

    def _do_preview(self, plan):
        self.last_preview = time.time()
        body = plan["legs"][0]["body"]
        pm_long = body["intent"] == "ORDER_INTENT_BUY_LONG"
        v = float(body["price"]["value"])
        long_p = v if (pm_long or plan["semantics"] == "long_side_price") else 1.0 - v
        expected = plan["qty"] * (long_p if pm_long else 1.0 - long_p)
        try:
            r = self.preview_client.preview(body)
            cost = _find_cost(r["json"])
            ok = r["status"] == 200
            self.counts["preview ok" if ok else "preview REFUSED"] += 1
            text = json.dumps(r["json"])[:400]
            mism = echo_mismatch(plan, echoed_order(r["json"])) if ok else None
            if ok and mism:
                self.counts["preview MISMATCH"] += 1
                text = "MISMATCH: " + mism + " | " + text
                self.log(f"DRY-RUN #{plan['plan_id']} PREVIEW MISMATCH - the exchange read our order differently than we meant: {mism}")
            elif ok:
                note = "" if cost is None else f" (estimated cost ${cost:.3f}, expected about ${expected:.3f})"
                self.log(f"DRY-RUN #{plan['plan_id']} Polymarket preview OK{note}")
            else:
                self.log(f"DRY-RUN #{plan['plan_id']} Polymarket preview REFUSED the order ({r['status']}): {text}")
            row = [plan["plan_id"], datetime.now().strftime("%m-%d %H:%M:%S"), plan["label"], r["status"], round(r["ms"]), cost, round(expected, 3), text]
        except Exception as e:  # noqa: BLE001
            self.counts["preview error"] += 1
            self.log(f"DRY-RUN #{plan['plan_id']} Polymarket preview failed: {type(e).__name__}: {e}")
            row = [plan["plan_id"], datetime.now().strftime("%m-%d %H:%M:%S"), plan["label"], "", "", "", round(expected, 3), f"{type(e).__name__}: {e}"]
        with self._lock:
            self._vw.writerow(row)
            self._vf.flush()

    def status_line(self):
        c = self.counts
        skipped = sum(v for k, v in c.items() if k.startswith("skipped"))
        return (f"DRY-RUN: plans {c['planned']} (rejected by self-check {c['REJECTED_BY_SELF_CHECK']}), skipped {skipped}, "
                f"Polymarket previews ok {c['preview ok']} / refused {c['preview REFUSED']} / mismatched {c['preview MISMATCH']} / errors {c['preview error']}"
                + ("" if self.verified else " | price convention UNVERIFIED"))

    def close(self):
        for f in (self._pf, self._vf):
            try:
                f.close()
            except Exception:  # noqa: BLE001
                pass


def check_preview(client, slug, out=print):
    """Preview a BUY_LONG and a BUY_SHORT at the same price and print exactly what the exchange answers."""
    out(f"Checking Polymarket US previews on market {slug} (nothing is placed)")
    res = calibrate_short_price(client.preview, slug)
    for name in ("long", "short"):
        if name in res["json"]:
            out(f"  BUY_{name.upper()} at 0.60 -> {json.dumps(compact(res['json'][name]))[:1500]}")
        elif name in res["raw"]:
            out(f"  BUY_{name.upper()} at 0.60 -> {res['raw'][name]}")
    out(f"  request shape that worked: {getattr(client, 'shape', None) or 'none yet'}")
    out(f"  RESULT: {res['semantics']} - {res['detail']}")
    return res


def main():
    import argparse
    ap = argparse.ArgumentParser(description="Check the Polymarket US order preview (places nothing)")
    ap.add_argument("--check-preview", action="store_true")
    ap.add_argument("--slug", help="a Polymarket US market slug (default: an open 15-minute BTC window)")
    a = ap.parse_args()
    if not a.check_preview:
        ap.print_help()
        return
    import polymarket_us_feed
    key_id, secret = polymarket_us_feed.load_credentials()
    slug = a.slug
    if not slug:
        import crypto_markets_us
        now = time.time()
        wins = crypto_markets_us.fetch_us_windows(now, ("btc",), 3)
        cands = [(end, m) for (_a, end), m in wins.items() if end - now >= 300]
        if not cands:
            raise SystemExit("No open 15-minute BTC window with 5+ minutes left - run again in a moment or pass --slug")
        slug = min(cands, key=lambda c: c[0])[1]["slug"]
    check_preview(PreviewClient(key_id, secret), slug)


if __name__ == "__main__":
    main()
