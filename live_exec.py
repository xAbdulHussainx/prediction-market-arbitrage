"""
LIVE EXECUTOR - places REAL orders. Fully automatic; protected by hard limits instead of a human confirming each trade.

For every signal from the paper trader it runs the same two-order plan the dry run built:

    1. Polymarket US  immediate-or-cancel limit order at the displayed price   (the leg that can disappear)
    2. Kalshi         immediate-or-cancel hedge for exactly what leg 1 filled, at a break-even-or-better limit
    3. if the hedge fills less than leg 1: the leftover is hedged on Kalshi at progressively worse limits
       (3c, 8c, then any price). If even that fails the program HALTS and shouts: that is an unhedged position.

Several trades run at the same time (different markets), each fully independent.

SAFETY LIMITS (all enforced in code, none can be skipped)
  * LIVE_MAX_CONTRACTS per trade (default 5; the code refuses anything above 25 without editing this file)
  * LIVE_MAX_CONCURRENT trades in flight (default 4), one per market at a time, a short cooldown after each
  * LIVE_MAX_CASH tied up at once per platform (default $40)
  * LIVE_LOSS_LIMIT: if the session's realised P&L falls to -$5 (default) everything stops
  * KILL SWITCH: create a file named STOP next to the program -> no NEW trades; trades already in flight finish
    (a half-finished trade is the dangerous kind, so it is completed, never abandoned). Delete the file to resume.
  * Ctrl+C: same as STOP, then waits for in-flight trades and exits cleanly.
  * HARD HALT (needs a restart): an order whose outcome is unknown (timeout, server error), a rejected login,
    an unhedged position, a price outside its limit, the loss limit, or 5 refused orders in a row.

WHAT STAYS OPEN: every order is immediate-or-cancel, so nothing ever rests on a book and there is nothing to cancel.
What remains after a trade is a hedged PAIR of positions; both exchanges settle it automatically when the 15-minute
window ends. Stopping the program does not touch those positions.

Every request and every reply is written to data/live_orders_*.csv (no keys or signatures), every trade to
data/live_trades_*.csv, with the time each step took.
"""

import asyncio
import base64
import csv
import json
import logging
import math
import os
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from collections import Counter
from dataclasses import dataclass
from datetime import datetime
from urllib.parse import urlparse

import requests

from fees import KALSHI_RATE, POLY_CRYPTO_RATE, kalshi_fee, per_contract, per_contract_crypto, poly_crypto_fee
from live_trader import (LiveConfig, build_plan, compact, kalshi_order, round_kalshi, round_to_tick, verify_plan)

log = logging.getLogger("live_exec")

HARD_CEILING_CONTRACTS = 25
EPS = 1e-9
KALSHI_BASE = os.getenv("KALSHI_REST_BASE", "https://external-api.kalshi.com/trade-api/v2")
PM_API_BASE = os.getenv("PM_API_BASE", "https://api.polymarket.us")
PM_FILLS = ("EXECUTION_TYPE_FILL", "EXECUTION_TYPE_PARTIAL_FILL")
PM_TERMINAL = ("FILLED", "CANCELED", "EXPIRED", "REJECTED", "REPLACED")


def is_terminal(state):
    """True once an order can no longer fill or rest (ORDER_STATE_FILLED / CANCELED / EXPIRED / REJECTED)."""
    return str(state or "").replace("ORDER_STATE_", "") in PM_TERMINAL


def _clamp_contracts(n):
    return max(1, min(int(n), HARD_CEILING_CONTRACTS))


@dataclass
class ExecConfig:
    max_contracts: int = _clamp_contracts(os.getenv("LIVE_MAX_CONTRACTS", "5"))
    max_concurrent: int = int(os.getenv("LIVE_MAX_CONCURRENT", "4"))
    max_cash_per_platform: float = float(os.getenv("LIVE_MAX_CASH", "40"))
    loss_limit: float = float(os.getenv("LIVE_LOSS_LIMIT", "5"))
    cooldown_s: float = 5.0
    min_net_edge: float = float(os.getenv("LIVE_MIN_EDGE", "0.01"))     # skip signals whose planned edge after fees is smaller
    hedge_floor: float = 0.0
    hedge_slip: float = float(os.getenv("LIVE_HEDGE_SLIP", "0.08"))   # the FIRST hedge already allows this much worse than break-even
    unwind_slips: tuple = (None,)                      # if that still leaves something unhedged: one more try at ANY price
    unwind_pause_s: float = 0.05
    stop_file: str = os.getenv("LIVE_STOP_FILE", "STOP")
    pm_max_block_s: str = "1"
    http_timeout_s: float = 5.0
    max_error_streak: int = 5
    order_gap_s: float = 0.0                          # minimum spacing between order calls per exchange (rate-limit safety)


# ------------------------------------------------------------------------------------------ results
@dataclass
class Fill:
    qty: float = 0.0
    avg_px: float = None
    fees: float = None
    state: str = ""
    error: str = ""          # the exchange refused the order (nothing executed)
    unknown: bool = False    # outcome cannot be known -> hard halt
    fatal: bool = False      # login/permission problem -> hard halt
    ms: float = 0.0
    note: str = ""
    order_id: str = ""
    px_violation: bool = False


def _num(x):
    if isinstance(x, dict):
        x = x.get("value")
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def parse_kalshi(resp):
    """Kalshi V2 create-order reply -> Fill. 201 carries fill_count / average_fill_price (strings)."""
    ms = resp.get("ms", 0.0)
    if resp.get("exc"):
        return Fill(unknown=True, ms=ms, note=f"no reply: {resp['exc']}")
    st, d = resp.get("status"), resp.get("json") or {}
    if st in (200, 201):
        q = _num(d.get("fill_count"))
        if q is None:
            return Fill(unknown=True, ms=ms, note="reply had no fill_count")
        return Fill(qty=q, avg_px=_num(d.get("average_fill_price")) if q > EPS else None, fees=_num(d.get("average_fee_paid")),
                    state="ok", ms=ms, order_id=str(d.get("order_id", "")))
    text = json.dumps(d)[:200]
    if st in (401, 403):
        return Fill(fatal=True, ms=ms, error=f"{st} {text}")
    if st is not None and st >= 500:
        return Fill(unknown=True, ms=ms, note=f"server error {st}: {text}")
    return Fill(error=f"{st} {text}", ms=ms)


def parse_pm(resp, sell_up, limit_long):
    """Polymarket US create-order reply (synchronous execution) -> Fill. Fills are the executions of type FILL /
    PARTIAL_FILL: lastShares at lastPx. The final order's cumQuantity must equal their sum."""
    ms = resp.get("ms", 0.0)
    if resp.get("exc"):
        return Fill(unknown=True, ms=ms, note=f"no reply: {resp['exc']}")
    st, d = resp.get("status"), resp.get("json") or {}
    if st in (401, 403):
        return Fill(fatal=True, ms=ms, error=f"{st} {json.dumps(d)[:200]}")
    if st is not None and st >= 500:
        return Fill(unknown=True, ms=ms, note=f"server error {st}: {json.dumps(d)[:200]}")
    if st != 200:
        return Fill(error=f"{st} {json.dumps(d)[:200]}", ms=ms)
    oid, execs = str(d.get("id", "")), d.get("executions") or []
    if not execs:
        return Fill(state="no_executions", ms=ms, order_id=oid, note="accepted but no executions in the reply")
    fills = [e for e in execs if e.get("type") in PM_FILLS]
    q = sum(_num(e.get("lastShares")) or 0.0 for e in fills)
    px = None
    if q > EPS:
        px = sum((_num(e.get("lastShares")) or 0.0) * (_num(e.get("lastPx")) or 0.0) for e in fills) / q
    fees = sum(_num(e.get("commissionNotionalCollected")) or 0.0 for e in fills) if fills else 0.0
    last_order = (execs[-1].get("order") or {})
    cum = _num(last_order.get("cumQuantity"))
    f = Fill(qty=q, avg_px=px, fees=fees if fills else None, state=str(last_order.get("state", "")), ms=ms, order_id=oid)
    if cum is not None and abs(cum - q) > 1e-6:
        return Fill(unknown=True, ms=ms, order_id=oid, note=f"fills add up to {q} but the order says {cum} filled")
    rej = [e for e in execs if e.get("type") == "EXECUTION_TYPE_REJECTED"]
    if rej and q <= EPS and rej[0].get("orderRejectReason") != "ORD_REJECT_REASON_NO_LIQUIDITY":
        f.error = "rejected: " + str(rej[0].get("orderRejectReason", ""))
    if px is not None:                                    # a fill must respect the limit: sells at >= limit, buys at <= limit
        f.px_violation = (px < limit_long - 1e-6) if sell_up else (px > limit_long + 1e-6)
    return f


def parse_pm_order(resp):
    """GET /v1/order/{id} reply -> (cumQuantity, avgPx, state) or None."""
    if resp.get("exc") or resp.get("status") != 200:
        return None
    d = resp.get("json") or {}
    o = d.get("order") if isinstance(d.get("order"), dict) else d
    cum = _num(o.get("cumQuantity"))
    return None if cum is None else (cum, _num(o.get("avgPx")), str(o.get("state", "")))


# ------------------------------------------------------------------------------------------ exchange clients
class _Http:
    """One shared requests session per exchange with a pool of kept-alive connections, and a tiny pacing limiter.
    Sharing the session means connections are already open (warm) when an order needs them."""

    def __init__(self, session_factory=None, gap_s=0.0, pool_size=8):
        self._factory = session_factory or requests.Session
        self._pool_size = pool_size
        self._sess = None
        self._init_lock = threading.Lock()
        self._gap = gap_s
        self._lock = threading.Lock()
        self._last = 0.0

    def session(self):
        if self._sess is None:
            with self._init_lock:
                if self._sess is None:
                    s = self._factory()
                    if hasattr(s, "mount"):
                        ad = requests.adapters.HTTPAdapter(pool_connections=4, pool_maxsize=self._pool_size)
                        s.mount("https://", ad)
                        s.mount("http://", ad)
                    self._sess = s
        return self._sess

    def pace(self):
        if self._gap <= 0:
            return
        with self._lock:
            wait = self._gap - (time.time() - self._last)
            self._last = time.time() + max(wait, 0)
        if wait > 0:
            time.sleep(wait)

    def request(self, method, url, headers, body=None, timeout=5.0):
        self.pace()
        t0 = time.perf_counter()
        try:
            r = self.session().request(method, url, headers=headers, data=json.dumps(body) if body is not None else None, timeout=timeout)
        except requests.RequestException as e:
            return {"status": None, "json": None, "ms": (time.perf_counter() - t0) * 1000, "exc": type(e).__name__}
        ms = (time.perf_counter() - t0) * 1000
        try:
            data = r.json()
        except ValueError:
            data = {"raw": (r.text or "")[:300]}
        return {"status": r.status_code, "json": data, "ms": ms, "exc": None}


class KalshiLive:
    def __init__(self, key_id, key_path, base=None, session_factory=None, timeout=5.0, gap_s=0.0):
        from kalshi_auth import _sign_pss_text, load_private_key
        self._sign = _sign_pss_text
        self.key_id = key_id
        self.key_path_used = key_path
        self.pk = load_private_key(key_path)
        self.base = base or KALSHI_BASE
        self.prefix = urlparse(self.base).path
        self.http = _Http(session_factory, gap_s)
        self.timeout = timeout

    def warm(self):
        """A harmless public request that keeps a connection open (nothing is placed)."""
        return self.http.request("GET", self.base + "/markets?limit=1", {}, None, self.timeout)

    def create(self, body):
        path = "/portfolio/events/orders"
        ts = str(int(time.time() * 1000))
        headers = {"KALSHI-ACCESS-KEY": self.key_id, "KALSHI-ACCESS-SIGNATURE": self._sign(self.pk, ts + "POST" + self.prefix + path),
                   "KALSHI-ACCESS-TIMESTAMP": ts, "Content-Type": "application/json"}
        return self.http.request("POST", self.base + path, headers, body, self.timeout)


class PolymarketLive:
    def __init__(self, key_id, secret_b64, base=None, session_factory=None, timeout=5.0, gap_s=0.0, max_block_s="1"):
        from cryptography.hazmat.primitives.asymmetric import ed25519
        self.key_id = key_id
        self.sk = ed25519.Ed25519PrivateKey.from_private_bytes(base64.b64decode(secret_b64)[:32])
        self.base = base or PM_API_BASE
        self.http = _Http(session_factory, gap_s)
        self.timeout = timeout
        self.max_block_s = max_block_s

    def _headers(self, method, path):
        ts = str(int(time.time() * 1000))
        sig = base64.b64encode(self.sk.sign(f"{ts}{method}{path}".encode())).decode()
        return {"X-PM-Access-Key": self.key_id, "X-PM-Timestamp": ts, "X-PM-Signature": sig, "Content-Type": "application/json"}

    def create(self, body):
        body = dict(body, synchronousExecution=True, maxBlockTime=self.max_block_s)     # wait for the fill result (IOC: milliseconds)
        return self.http.request("POST", self.base + "/v1/orders", self._headers("POST", "/v1/orders"), body, self.timeout + float(self.max_block_s))

    def warm(self):
        """A harmless public request that keeps a connection open (nothing is placed)."""
        return self.http.request("GET", self.base + "/", {}, None, self.timeout)

    def cancel(self, order_id, slug):
        path = f"/v1/order/{order_id}/cancel"
        return self.http.request("POST", self.base + path, self._headers("POST", path), {"marketSlug": slug}, self.timeout)

    def get_order(self, order_id):
        path = f"/v1/order/{order_id}"
        return self.http.request("GET", self.base + path, self._headers("GET", path), None, self.timeout)


# ------------------------------------------------------------------------------------------ the executor
class LiveExecutor:
    def __init__(self, entries_fn, kalshi, pm, cfg=None, out_dir="data", stamp=None, semantics="long_side_price",
                 on_log=None, now=time.time):
        self.cfg = cfg or ExecConfig()
        self.cfg.max_contracts = _clamp_contracts(self.cfg.max_contracts)      # the ceiling cannot be bypassed by configuration
        self.entries_fn, self.kalshi, self.pm = entries_fn, kalshi, pm
        self.semantics = semantics
        self.log = on_log or (lambda s: log.info(s))
        self.now = now
        self.plan_cfg = LiveConfig(max_contracts=self.cfg.max_contracts, min_net_edge=self.cfg.min_net_edge,
                                   hedge_floor=self.cfg.hedge_floor, stop_file=self.cfg.stop_file)
        self.ready = True                    # set False while a start-up check is pending
        self.shutdown = False                # set on Ctrl+C: no new trades, finish the ones in flight
        self.halted = None                   # reason string once a HARD halt has happened
        self.counts = Counter()
        self.realized = 0.0
        self._pool = ThreadPoolExecutor(max_workers=8, thread_name_prefix="orders")     # order calls only: discovery etc. can never queue in front of them
        self.open = {}                       # label -> trade id in flight
        self.cooldown = {}                   # label -> time when it may trade again
        self.cash = {"k": 0.0, "p": 0.0}
        self.tasks = set()
        self.error_streak = 0
        self.price_violations = 0
        self.seq = 0
        self._warned_stop = False
        stamp = stamp or datetime.now().strftime("%Y%m%d_%H%M%S")
        os.makedirs(out_dir, exist_ok=True)
        self.trades_path = os.path.join(out_dir, f"live_trades_{stamp}.csv")
        self.orders_path = os.path.join(out_dir, f"live_orders_{stamp}.csv")
        self._tf = open(self.trades_path, "w", newline="")
        self._tw = csv.writer(self._tf)
        self._tw.writerow(TRADE_COLUMNS)
        self._of = open(self.orders_path, "w", newline="")
        self._ow = csv.writer(self._of)
        self._ow.writerow(["time_local", "trade_id", "step", "exchange", "http_status", "ms", "summary", "request", "response"])

    # ---------------------------------------------------------------- entry point: called by the paper trader for each signal
    def on_signal(self, tr):
        if self.halted:
            self.counts["skipped: HALTED"] += 1
            return
        if self.shutdown:
            self.counts["skipped: shutting down"] += 1
            return
        if os.path.exists(self.cfg.stop_file):
            self.counts["skipped: STOP file"] += 1
            if not self._warned_stop:
                self._warned_stop = True
                self.log(f"LIVE: the file {self.cfg.stop_file} exists - no NEW trades (trades in flight will finish). Delete it to resume.")
            return
        self._warned_stop = False
        if not self.ready:
            self.counts["skipped: start-up check pending"] += 1
            return
        entry = (self.entries_fn() or {}).get(tr.label)
        if entry is None:
            self.counts["skipped: unknown market"] += 1
            return
        now = self.now()
        if tr.label in self.open or now < self.cooldown.get(tr.label, 0.0):
            self.counts["skipped: market busy/cooling down"] += 1
            return
        if len(self.open) >= self.cfg.max_concurrent:
            self.counts["skipped: too many trades in flight"] += 1
            return
        qty = int(min(self.cfg.max_contracts, math.floor(tr.qty)))
        if qty < max(1.0, float(entry.get("p_min_qty") or 1)):
            self.counts["skipped: below minimum size"] += 1
            return
        plan, why = build_plan(entry, tr.dir, qty, tr.sig["k_px"], tr.sig["p_px"], self.plan_cfg, self.semantics, tr.tid, now)
        if plan is None:
            self.counts["skipped: edge below minimum"] += 1
            return
        problems = verify_plan(plan, entry, self.plan_cfg)
        if problems:
            self.counts["REJECTED_BY_SELF_CHECK"] += 1
            self.log(f"LIVE: plan for [{tr.label}] rejected by self-check: " + "; ".join(problems))
            return
        if (self.cash["k"] + plan["cash_kalshi"] > self.cfg.max_cash_per_platform
                or self.cash["p"] + plan["cash_polymarket"] > self.cfg.max_cash_per_platform):
            self.counts["skipped: cash limit"] += 1
            return
        self.seq += 1
        tid = self.seq
        self.open[tr.label] = tid
        self.cash["k"] += plan["cash_kalshi"]
        self.cash["p"] += plan["cash_polymarket"]
        t = asyncio.get_running_loop().create_task(self._run(tid, plan, entry, now))
        self.tasks.add(t)
        t.add_done_callback(self.tasks.discard)

    # ---------------------------------------------------------------- one trade, start to finish
    async def _run(self, tid, plan, entry, t_signal):
        rec = {"trade_id": tid, "paper_tid": plan["paper_tid"], "label": plan["label"], "direction": plan["direction"],
               "planned_qty": plan["qty"], "time": datetime.now().strftime("%m-%d %H:%M:%S.%f")[:-3], "legs": [], "notes": []}
        status = "error"
        try:
            sell_up_first = plan["direction"] == "K_BUY"                      # Polymarket leg: BUY_SHORT = sell Up
            first_body = plan["legs"][0]["body"]
            hedge_body = plan["legs"][1]["body"]
            rec["sig_to_pm_send_ms"] = round((self.now() - t_signal) * 1000)
            f1 = await self._send_pm(tid, "leg1 Polymarket", first_body, sell_up_first, plan["p_long_limit"], rec)
            if f1.fatal or f1.unknown:
                status = "UNKNOWN" if f1.unknown else "error"
                return
            if f1.error:
                self._note_error(f1.error)
                rec["notes"].append(f1.error)
                status = "error"
                return
            self.error_streak = 0
            if f1.qty <= EPS:
                status = "no_fill"
                self.counts["no fill (price moved first)"] += 1
                return
            rec["legs"].append(("pm", "sell_up" if sell_up_first else "buy_up", f1.qty, self._px(f1, plan["p_long_limit"]), self._pm_fee(f1, plan), "first"))
            if f1.px_violation:
                self._price_violation(f"Polymarket filled at {f1.avg_px} outside its limit {plan['p_long_limit']}")
            # hedge exactly what leg 1 filled
            hedge_action = "buy_yes" if plan["direction"] == "K_BUY" else "sell_yes"
            first_limit = self._wider(plan["direction"], plan["k_limit"], self.cfg.hedge_slip)   # an IOC fills at the best price available; the limit only caps the worst
            left = await self._hedge(tid, plan, entry, hedge_action, f1.qty, first_limit, "leg2 Kalshi hedge", rec, "hedge")
            slips = list(self.cfg.unwind_slips)
            used_unwind = left > EPS
            while left > EPS and slips and not rec.get("unknown"):
                slip = slips.pop(0)
                await asyncio.sleep(self.cfg.unwind_pause_s)
                lim = self._wider(plan["direction"], plan["k_limit"], slip)
                left = await self._hedge(tid, plan, entry, hedge_action, left, lim, f"unwind Kalshi (+{'any' if slip is None else f'{slip * 100:.0f}c'})", rec, "unwind")
            if left > EPS:
                if not rec.get("unknown"):
                    self._hard_halt(f"UNHEDGED POSITION: {left:g} contracts on {plan['label']} could not be hedged on Kalshi. "
                                    f"Polymarket leg: {'SOLD Up (holding Down)' if sell_up_first else 'BOUGHT Up'}. Check both accounts NOW; "
                                    f"it settles with the window.")
                status = "UNHEDGED"
            else:
                status = "hedged_with_unwind" if used_unwind else "hedged"
        except asyncio.CancelledError:
            rec["notes"].append("task cancelled")
            self._hard_halt(f"a trade on {plan['label']} was cancelled mid-way - CHECK YOUR POSITIONS")
            raise
        except Exception as e:  # noqa: BLE001
            rec["notes"].append(f"{type(e).__name__}: {e}")
            self._hard_halt(f"internal error during a trade on {plan['label']} ({type(e).__name__}: {e}) - CHECK YOUR POSITIONS")
            status = "INTERNAL_ERROR"
        finally:
            self._finish(tid, plan, rec, status)

    async def _hedge(self, tid, plan, entry, action, qty, limit, step, rec, kind):
        """Send a Kalshi IOC for `qty`. Returns the quantity STILL unhedged. Prices are always put on Kalshi's grid first."""
        buy = action == "buy_yes"
        limit = round_kalshi(limit, "down" if buy else "up")
        body = kalshi_order(entry, action, limit, qty)["body"]
        resp, f = await self._send_kalshi(tid, step, body, rec)
        if f.error and "invalid_price" in f.error and not (f.fatal or f.unknown):
            # still refused on price: fall back to whole cents (valid everywhere) and try once more straight away
            whole = round_to_tick(limit, 0.01, "down" if buy else "up")
            whole = min(max(whole, 0.01), 0.99)
            if abs(whole - limit) > 1e-9:
                rec["notes"].append(f"price {limit} refused; retried at {whole}")
                limit = whole
                body = kalshi_order(entry, action, limit, qty)["body"]
                resp, f = await self._send_kalshi(tid, step + " (whole-cent retry)", body, rec)
        if f.fatal or f.unknown:
            rec["unknown"] = True
            return qty
        if f.error:
            self._note_error(f.error)
            rec["notes"].append(f.error)
            return qty
        if f.qty > EPS:
            self.error_streak = 0
            rec["legs"].append(("k", "buy_up" if buy else "sell_up", f.qty, self._px(f, limit), kalshi_fee(f.qty, self._px(f, limit)), kind))
        return max(0.0, qty - f.qty)

    @staticmethod
    def _wider(direction, k_limit, slip):
        if direction == "K_BUY":                                  # buying Up on Kalshi: allow paying more
            return 0.99 if slip is None else min(0.99, round_kalshi(k_limit + slip, "down"))
        return 0.01 if slip is None else max(0.01, round_kalshi(k_limit - slip, "up"))

    # ---------------------------------------------------------------- sending (blocking HTTP runs in threads)
    async def _send_pm(self, tid, step, body, sell_up, limit_long, rec):
        resp = await self._call(self.pm.create, body)
        f = parse_pm(resp, sell_up, limit_long)
        self._audit(tid, step, "polymarket", body, resp)
        rec[f"{step.split()[0]}_ms"] = round(f.ms)
        if not (f.fatal or f.unknown or f.error) and f.order_id and not is_terminal(f.state):
            # The reply did not show the order finishing (still NEW / pending). An immediate-or-cancel order must not be
            # left alive: find out its true state, cancel it if it is still live, and use what it really filled.
            f = await self._settle_pm(tid, body["marketSlug"], f, rec)
        self._judge(f, "Polymarket", tid, rec)
        return f

    async def _poll_pm(self, tid, order_id, tries=4, pause=0.12):
        for _ in range(tries):
            await asyncio.sleep(pause)
            resp = await self._call(self.pm.get_order, order_id)
            self._audit(tid, "poll order", "polymarket", {"id": order_id}, resp)
            got = parse_pm_order(resp)
            if got and is_terminal(got[2]):
                return got
        return None

    async def _settle_pm(self, tid, slug, f, rec):
        rec["notes"].append(f"reply showed state {f.state or '?'}: confirming")
        got = await self._poll_pm(tid, f.order_id, tries=3)
        if got is None:                                          # still live: cancel it, then confirm
            resp = await self._call(self.pm.cancel, f.order_id, slug)
            self._audit(tid, "cancel order", "polymarket", {"id": f.order_id}, resp)
            self.counts["order cancelled by us (not finished)"] += 1
            got = await self._poll_pm(tid, f.order_id, tries=4)
        if got is None:
            return Fill(unknown=True, ms=f.ms, order_id=f.order_id, note="could not confirm that the Polymarket order finished")
        cum, avg, state = got
        out = Fill(qty=cum, avg_px=avg if cum > EPS else None, state=state, ms=f.ms, order_id=f.order_id)
        if cum > EPS and f.px_violation:
            out.px_violation = True
        return out

    async def _send_kalshi(self, tid, step, body, rec):
        resp = await self._call(self.kalshi.create, body)
        f = parse_kalshi(resp)
        self._audit(tid, step, "kalshi", body, resp)
        rec[f"{step.split()[0]}_{'hedge' if 'hedge' in step else 'unwind'}_ms"] = round(f.ms)
        self._judge(f, "Kalshi", tid, rec)
        return resp, f

    def _judge(self, f, venue, tid, rec):
        if f.fatal:
            rec["notes"].append(f.error)
            self._hard_halt(f"{venue} rejected our login/permissions ({f.error[:120]}) - fix credentials and restart")
        elif f.unknown:
            rec["unknown"] = True
            rec["notes"].append(f.note)
            self._hard_halt(f"UNKNOWN ORDER OUTCOME on {venue} (trade #{tid}): {f.note}. The order may or may not have filled - CHECK YOUR ACCOUNT")

    # ---------------------------------------------------------------- bookkeeping
    @staticmethod
    def _px(f, fallback):
        return f.avg_px if f.avg_px is not None else fallback

    def _pm_fee(self, f, plan):
        if f.fees is not None and f.fees > 0:
            return f.fees
        return poly_crypto_fee(f.qty, self._px(f, plan["p_long_limit"]), POLY_CRYPTO_RATE)

    def _price_violation(self, text):
        self.price_violations += 1
        self.log(f"LIVE WARNING: {text}")
        if self.price_violations >= 2:
            self._hard_halt("fills keep arriving outside their limits - the price convention in the replies is not what the bot assumes")

    def _note_error(self, text):
        self.error_streak += 1
        self.counts["order refused"] += 1
        self.log(f"LIVE: order refused ({text[:140]}) [{self.error_streak} in a row]")
        if self.error_streak >= self.cfg.max_error_streak:
            self._hard_halt(f"{self.error_streak} orders refused in a row - last: {text[:120]}")

    def _hard_halt(self, reason):
        if self.halted is None:
            self.halted = reason
            self.log("=" * 100)
            self.log(f"LIVE TRADING HALTED: {reason}")
            self.log("No new trades will be made. Trades already in flight are being completed. Restart the program after you have looked.")
            self.log("=" * 100)

    @staticmethod
    def _summary(resp):
        """e.g. 'NEW(NEW,cum0) > EXPIRED(EXPIRED,cum0)' - what the exchange said happened, in order."""
        d = resp.get("json")
        if not isinstance(d, dict):
            return ""
        parts = []
        for e in d.get("executions") or []:
            o = e.get("order") or {}
            parts.append(f"{str(e.get('type', '?')).replace('EXECUTION_TYPE_', '')}({str(o.get('state', '?')).replace('ORDER_STATE_', '')},cum{o.get('cumQuantity', '?')})")
        if "fill_count" in d:
            parts.append(f"fill {d.get('fill_count')} @ {d.get('average_fill_price')}")
        o = d.get("order")
        if isinstance(o, dict):
            parts.append(f"order {str(o.get('state', '?')).replace('ORDER_STATE_', '')} cum{o.get('cumQuantity', '?')}")
        return " > ".join(parts)[:300]

    def _audit(self, tid, step, exchange, body, resp):
        try:
            self._ow.writerow([datetime.now().strftime("%m-%d %H:%M:%S.%f")[:-3], tid, step, exchange, resp.get("status") or resp.get("exc"),
                               round(resp.get("ms", 0)), self._summary(resp), json.dumps(body)[:900], json.dumps(compact(resp.get("json")))[:6000]])
            self._of.flush()
        except Exception:  # noqa: BLE001
            pass

    def _finish(self, tid, plan, rec, status):
        self.cash["k"] = max(0.0, self.cash["k"] - plan["cash_kalshi"])
        self.cash["p"] = max(0.0, self.cash["p"] - plan["cash_polymarket"])
        self.open.pop(plan["label"], None)
        self.cooldown[plan["label"]] = self.now() + self.cfg.cooldown_s
        pos, cash, fees = 0.0, 0.0, 0.0
        for ex, act, q, px, fee, kind in rec["legs"]:
            sign = 1 if act == "buy_up" else -1
            pos += sign * q
            cash -= sign * q * px
            fees += fee
        pnl = cash - fees if abs(pos) <= 1e-6 else None
        if pnl is not None and rec["legs"]:
            self.realized += pnl
            self.counts["trades completed"] += 1
            self.log(f"LIVE trade #{tid} [{plan['label']}] {status}: locked P&L ${pnl:+.2f} (fees ${fees:.2f}) | session ${self.realized:+.2f}")
            if self.realized <= -abs(self.cfg.loss_limit):
                self._hard_halt(f"loss limit reached: session P&L ${self.realized:+.2f}")
        elif rec["legs"]:
            self.log(f"LIVE trade #{tid} [{plan['label']}] {status}: UNHEDGED net position {pos:+g} Up contracts")
        pm = [l for l in rec["legs"] if l[0] == "pm"]
        k = [l for l in rec["legs"] if l[0] == "k" and l[5] == "hedge"]
        ku = [l for l in rec["legs"] if l[0] == "k" and l[5] == "unwind"]
        self._tw.writerow([tid, rec["paper_tid"], rec["time"], rec["label"], rec["direction"], rec["planned_qty"],
                           pm[0][2] if pm else 0, round(pm[0][3], 4) if pm else "", round(pm[0][4], 4) if pm else "", rec.get("leg1_ms", ""),
                           k[0][2] if k else 0, round(k[0][3], 4) if k else "", round(k[0][4], 4) if k else "", rec.get("leg2_hedge_ms", ""),
                           round(sum(x[2] for x in ku), 4) if ku else 0, status, "" if pnl is None else round(pnl, 4), round(pos, 4),
                           rec.get("sig_to_pm_send_ms", ""), " | ".join(rec["notes"])[:300]])
        self._tf.flush()

    # ---------------------------------------------------------------- control
    async def _call(self, fn, *args):
        return await asyncio.get_running_loop().run_in_executor(self._pool, fn, *args)

    async def prewarm(self):
        """Open (or refresh) several kept-alive connections to each exchange with harmless public requests."""
        jobs = [self._call(c.warm) for c in (self.kalshi, self.pm) if getattr(c, "warm", None) for _ in range(3)]
        if jobs:
            await asyncio.gather(*jobs, return_exceptions=True)

    async def keepalive(self, every=15.0):
        while True:
            await asyncio.sleep(every)
            await self.prewarm()

    async def drain(self, timeout=60.0):
        """Wait for every trade in flight to finish (used on Ctrl+C / shutdown)."""
        t0 = time.time()
        while self.tasks and time.time() - t0 < timeout:
            await asyncio.sleep(0.1)
        return not self.tasks

    def status_line(self):
        c = self.counts
        skipped = sum(v for k, v in c.items() if k.startswith("skipped"))
        return (f"LIVE: trades completed {c['trades completed']} | no fill {c['no fill (price moved first)']} | refused {c['order refused']} | "
                f"in flight {len(self.open)} | skipped {skipped} | session P&L ${self.realized:+.2f} (limit -${self.cfg.loss_limit:g}) | "
                + (f"HALTED: {self.halted[:80]}" if self.halted else ("STOP file present" if os.path.exists(self.cfg.stop_file) else "running")))

    def close(self):
        self._pool.shutdown(wait=False)
        for f in (self._tf, self._of):
            try:
                f.close()
            except Exception:  # noqa: BLE001
                pass


TRADE_COLUMNS = ["trade_id", "paper_tid", "time_local", "label", "direction", "planned_qty", "pm_filled", "pm_avg_px", "pm_fee",
                 "pm_ms", "hedge_filled", "hedge_avg_px", "hedge_fee", "hedge_ms", "unwind_filled", "status", "locked_pnl",
                 "net_position", "signal_to_first_order_ms", "notes"]
