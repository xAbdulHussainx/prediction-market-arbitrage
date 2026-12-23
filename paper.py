"""
Paper-trading engine for the Kalshi <-> Polymarket gap strategy. No real orders
are ever sent - it simulates what WOULD have happened, including delays.

THE STRATEGY (every number here is a setting you can change in PaperConfig)
  * Watch one player/team per match (the two sides mirror each other).
  * A GAP exists when you could buy YES on one platform for less than you can
    sell it for on the other, by more than both fees (edge after fees).
        K_BUY : buy YES on Kalshi at its ask, sell YES on Polymarket at its bid
        K_SELL: sell YES on Kalshi at its bid, buy YES on Polymarket at its ask
    Selling YES on Polymarket is the same as buying the opposite outcome, so a
    filled pair is risk-free: it pays $1 whichever way the match goes.
  * Trade it: send both legs, each arriving after its own delay. The Polymarket
    leg also waits that market's `secondsDelay` (1s on tennis) before matching.
  * At fill time each leg only fills if its price is STILL there, and only for
    the size sitting at that price. Anything that doesn't fill leaves you with
    an unhedged position, which is closed out on Kalshi at the going price.

P&L = cash from sells - cash from buys - fees, once the position is flat.
The engine is clock-agnostic: live mode feeds it real time, replay feeds it the
recorded timestamps, so both use exactly the same logic.
"""

import csv
import heapq
import math
import os
from collections import deque
from dataclasses import dataclass, replace
from datetime import datetime

from fees import (KALSHI_RATE, POLY_RATE, POLY_CRYPTO_RATE, kalshi_fee, poly_fee, poly_crypto_fee,
                  per_contract, per_contract_crypto)
from signals import match_key


@dataclass
class PaperConfig:
    mode: str = "simultaneous"      # or "poly_first": send Kalshi hedge only after Polymarket fills
    decision_s: float = 0.05        # wait after a price change before acting (also filters same-millisecond flicker)
    kalshi_lat_s: float = 0.15      # order round trip to Kalshi
    poly_lat_s: float = 0.20        # order round trip to Polymarket (BEFORE its secondsDelay)
    default_poly_delay_s: float = 1.0   # used when a market's own delay is unknown
    poly_delay_override: float = None   # force one delay for every market (for what-if tests)
    min_net_edge: float = 0.01      # need >= 1 cent per contract AFTER fees to trade
    min_size: int = 5               # ignore gaps with fewer contracts than this showing
    max_contracts: int = 50         # never trade more than this per signal
    max_spread: float = 0.06        # ignore quotes wider than 6 cents (too thin to trust)
    price_lo: float = 0.03          # ignore near-decided markets
    price_hi: float = 0.97
    cooldown_s: float = 5.0         # per match, between signals
    unwind_s: float = 2.0           # how long to wait before closing an unhedged leftover
    unwind_tries: int = 3
    max_quote_age_s: float = 120.0
    max_open: int = 25
    max_edge: float = 0.30          # a gap bigger than this is almost surely bad data (mispaired / finished market)
    kalshi_fee_rate: float = KALSHI_RATE
    poly_fee_rate: float = POLY_RATE
    poly_crypto_fee_rate: float = POLY_CRYPTO_RATE   # used for markets flagged fee_kind='crypto'
    min_time_to_close_s: float = 30.0                # crypto: no new trades in the last 30s of a window
    min_rate_frac: float = 0.0                       # >0: a platform whose update rate falls below this fraction of its normal rate is 'degraded' - no signals, orders fail
    feed_stall_s: float = 0.0                        # >0: if a platform sends NOTHING for this long its quotes are stale - no signals, orders fail
    deplete_liquidity: bool = True                   # our own fills use up the displayed size until that quote updates


class Quote:
    __slots__ = ("bid", "ask", "bs", "as_", "ts")

    def __init__(self, bid, ask, bs, as_, ts):
        self.bid, self.ask, self.bs, self.as_, self.ts = bid, ask, bs, as_, ts


class Trade:
    def __init__(self, tid, label, match, sport, direction, qty, sig_ts, sig, delay):
        self.tid, self.label, self.match, self.sport = tid, label, match, sport
        self.dir, self.qty, self.sig_ts, self.sig, self.delay = direction, qty, sig_ts, sig, delay
        self.k_qty = self.p_qty = 0
        self.k_px = self.p_px = None
        self.k_ts = self.p_ts = None
        self.k_done = self.p_done = False
        self.cash = 0.0            # YES-equivalent cash: sells positive, buys negative
        self.fees = 0.0
        self.pos = 0               # net YES position (+long / -short)
        self.unwind_qty = 0
        self.unwind_px = None
        self.kpos = 0              # net YES position on Kalshi (+long / -short)
        self.ppos = 0              # net position in the matching Polymarket token
        self.fee_kind = "flat"
        self.close_ts = None
        self.k_id = self.p_id = ""
        self.p_slug = ""
        self.attempts = 0
        self.status = "open"
        self.pnl = 0.0
        self.residual = 0


COLUMNS = ["trade_id", "sig_ts", "label", "sport", "dir", "qty_target", "sig_k_px", "sig_p_px",
           "sig_gross_edge", "sig_net_edge", "k_fill_qty", "k_fill_px", "k_fill_ts",
           "p_fill_qty", "p_fill_px", "p_fill_ts", "matched_qty", "unwind_qty", "unwind_px",
           "residual_qty", "fees", "pnl", "status", "mode", "poly_delay_s",
           "fee_kind", "k_id", "p_id", "close_ts", "cash", "kpos", "ppos", "p_slug"]


class PaperTrader:
    def __init__(self, cfg=None, meta=None, out_path=None):
        """meta: {label: {"sport": ..., "poly_delay_s": ...}} (from market_map.json)."""
        self.cfg = cfg or PaperConfig()
        self.meta = meta or {}
        self.q = {}
        self.heap = []
        self._seq = 0
        self.now = 0.0
        self.pending_eval = set()
        self.on_signal = None        # optional listener called with each new Trade (used by the live dry run)
        self.last_seen = {}          # venue -> time of the last quote of ANY market (feed liveness)
        self._ev = {"k": deque(), "p": deque()}      # recent update times per platform (for the rate check)
        self._base = {}                              # venue -> normal number of updates per 10 seconds
        self._base_t = {}
        self.last_signal = {}
        self.open_match = set()
        self.open = {}
        self.closed = []
        self.canon = None            # set by caller; None = trade every label
        self.on_log = None           # optional callable(str) for live log lines
        self._tid = 0
        self.signals = 0
        self.skipped_unknown_size = 0
        self.skipped_implausible = 0
        self.skipped_stalled = 0
        self._fh = self._w = None
        if out_path:
            os.makedirs(os.path.dirname(out_path) or ".", exist_ok=True)
            self._fh = open(out_path, "w", newline="")
            self._w = csv.writer(self._fh)
            self._w.writerow(COLUMNS)

    # ---------------------------------------------------------------- clock
    def _push(self, at, fn, *args):
        self._seq += 1
        heapq.heappush(self.heap, (at, self._seq, fn, args))

    def advance_to(self, t):
        while self.heap and self.heap[0][0] <= t:
            at, _, fn, args = heapq.heappop(self.heap)
            if at > self.now:
                self.now = at
            fn(at, *args)
        if t > self.now:
            self.now = t

    # --------------------------------------------------------------- quotes
    def on_quote(self, label, platform, bid, ask, ts, bid_size=None, ask_size=None):
        if platform == "kalshi_book":
            venue = "k"
        elif platform == "polymarket":
            venue = "p"
        else:
            return
        self.advance_to(ts)          # fills due BEFORE this update see the OLD quote
        self.last_seen[venue] = ts
        self._note_event(venue, ts)
        self.q[(label, venue)] = Quote(bid, ask, bid_size, ask_size, ts)
        if self.canon is not None and label not in self.canon:
            return
        if label not in self.pending_eval:
            self.pending_eval.add(label)
            self._push(ts + self.cfg.decision_s, self._evaluate, label)

    # ----------------------------------------------------- feed-rate health
    def _note_event(self, venue, ts):
        dq = self._ev[venue]
        dq.append(ts)
        while dq and ts - dq[0] > 10.0:
            dq.popleft()
        if ts - self._base_t.get(venue, -1e18) >= 1.0:
            self._base_t[venue] = ts
            n, b = len(dq), self._base.get(venue)
            # learn the normal rate slowly, and never learn from a degraded stretch
            if b is None or n >= 0.5 * b:
                self._base[venue] = n if b is None else b + (n - b) * 0.01

    def _degraded(self, venue, at):
        f = self.cfg.min_rate_frac
        if not f:
            return False
        b = self._base.get(venue)
        if b is None or b < 20:          # not enough history, or a genuinely tiny market: don't judge
            return False
        dq = self._ev[venue]
        while dq and at - dq[0] > 10.0:
            dq.popleft()
        return len(dq) < f * b

    def _meta(self, label):
        m = self.meta.get(label) or {}
        d = self.cfg.poly_delay_override
        if d is None:
            d = m.get("poly_delay_s")
        if d is None:
            d = self.cfg.default_poly_delay_s
        return m.get("sport", "unknown"), float(d)

    def _pfee_pc(self, price, kind):
        """Per-contract Polymarket fee estimate, used only to decide whether a gap is worth trading."""
        if kind == "crypto":
            return per_contract_crypto(price, self.cfg.poly_crypto_fee_rate)
        return per_contract(price, self.cfg.poly_fee_rate)

    def _ok(self, q, at):
        c = self.cfg
        if q is None or q.bid is None or q.ask is None:
            return False
        if at - q.ts > c.max_quote_age_s:
            return False
        if q.ask <= q.bid or q.ask - q.bid > c.max_spread:
            return False
        return c.price_lo <= q.bid and q.ask <= c.price_hi

    # --------------------------------------------------------------- signal
    def _evaluate(self, at, label):
        self.pending_eval.discard(label)
        c = self.cfg
        key = match_key(label)
        if key in self.open_match or len(self.open) >= c.max_open:
            return
        if at - self.last_signal.get(key, -1e18) < c.cooldown_s:
            return
        kq, pq = self.q.get((label, "k")), self.q.get((label, "p"))
        if not (self._ok(kq, at) and self._ok(pq, at)):
            return
        if c.feed_stall_s and (at - self.last_seen.get("k", -1e18) > c.feed_stall_s
                               or at - self.last_seen.get("p", -1e18) > c.feed_stall_s):
            self.skipped_stalled += 1
            return
        if self._degraded("k", at) or self._degraded("p", at):
            self.skipped_stalled += 1
            return
        m = self.meta.get(label) or {}
        kind = m.get("fee_kind", "flat")
        close_ts = m.get("close_ts")
        if close_ts is not None and close_ts - at < c.min_time_to_close_s:
            return

        opts = []
        # K_BUY: buy Kalshi YES at ask, sell Polymarket YES at bid
        g1 = pq.bid - kq.ask
        n1 = g1 - per_contract(kq.ask, c.kalshi_fee_rate) - self._pfee_pc(pq.bid, kind)
        s1 = None if (kq.as_ is None or pq.bs is None) else min(kq.as_, pq.bs)
        opts.append((n1, g1, "K_BUY", s1))
        # K_SELL: sell Kalshi YES at bid, buy Polymarket YES at ask
        g2 = kq.bid - pq.ask
        n2 = g2 - per_contract(kq.bid, c.kalshi_fee_rate) - self._pfee_pc(pq.ask, kind)
        s2 = None if (kq.bs is None or pq.as_ is None) else min(kq.bs, pq.as_)
        opts.append((n2, g2, "K_SELL", s2))

        net, gross, direction, size = max(opts, key=lambda o: o[0])
        if net < c.min_net_edge:
            return
        if gross > c.max_edge:
            self.skipped_implausible += 1
            return
        if size is None:
            self.skipped_unknown_size += 1
            return
        qty = min(c.max_contracts, int(math.floor(size)))
        if qty < c.min_size:
            return

        sport, delay = self._meta(label)
        self._tid += 1
        sig = {"k_px": kq.ask if direction == "K_BUY" else kq.bid,
               "p_px": pq.bid if direction == "K_BUY" else pq.ask,
               "gross": gross, "net": net}
        tr = Trade(self._tid, label, key, sport, direction, qty, at, sig, delay)
        tr.fee_kind, tr.close_ts = kind, close_ts
        tr.k_id, tr.p_id = m.get("k_id", ""), m.get("p_id", "")
        tr.p_slug = m.get("p_slug", "")
        self.open[tr.tid] = tr
        self.open_match.add(key)
        self.last_signal[key] = at
        self.signals += 1
        if self.on_signal:
            try:
                self.on_signal(tr)
            except Exception:  # noqa: BLE001 - a listener must never be able to break the paper trader
                pass
        if self.on_log:
            if direction == "K_BUY":
                act = f"buy Kalshi {sig['k_px']:.2f} / sell Polymarket {sig['p_px']:.2f}"
            else:
                act = f"sell Kalshi {sig['k_px']:.2f} / buy Polymarket {sig['p_px']:.2f}"
            self.on_log(f"PAPER SIGNAL #{tr.tid} [{label}] {act} -> {net*100:.1f}c net x {qty} "
                        f"(Polymarket delay {delay:g}s, mode {c.mode})")

        p_at = at + c.poly_lat_s + delay
        self._push(p_at, self._poly_entry, tr)
        if c.mode == "simultaneous":
            self._push(at + c.kalshi_lat_s, self._kalshi_entry, tr)

    # ----------------------------------------------------------------- fills
    def _take(self, label, venue, side, want, limit):
        """Try to trade `want` contracts against the CURRENT quote. limit=None means market."""
        q = self.q.get((label, venue))
        if q is None or q.bid is None or q.ask is None:
            return 0, None
        if self.cfg.feed_stall_s and self.now - self.last_seen.get(venue, -1e18) > self.cfg.feed_stall_s:
            return 0, None          # that platform's feed has gone quiet: an order could not be trusted to fill
        if self._degraded(venue, self.now):
            return 0, None          # ...or has slowed to a trickle
        if side == "buy":
            px, sz = q.ask, q.as_
            if limit is not None and px > limit + 1e-9:
                return 0, None
        else:
            px, sz = q.bid, q.bs
            if limit is not None and px < limit - 1e-9:
                return 0, None
        if sz is None:
            return 0, None
        qty = min(want, int(math.floor(sz)))
        if qty > 0 and self.cfg.deplete_liquidity:
            if side == "buy":
                q.as_ = sz - qty
            else:
                q.bs = sz - qty
        return (qty, px) if qty > 0 else (0, None)

    def _book(self, tr, venue, side, qty, px, at):
        sign = 1 if side == "buy" else -1
        tr.pos += sign * qty
        tr.cash += -sign * qty * px
        if venue == "k":
            tr.kpos += sign * qty
            tr.fees += kalshi_fee(qty, px, self.cfg.kalshi_fee_rate)
        else:
            tr.ppos += sign * qty
            if tr.fee_kind == "crypto":
                tr.fees += poly_crypto_fee(qty, px, self.cfg.poly_crypto_fee_rate)
            else:
                tr.fees += poly_fee(qty, px, self.cfg.poly_fee_rate)

    def _kalshi_entry(self, at, tr):
        side = "buy" if tr.dir == "K_BUY" else "sell"
        qty, px = self._take(tr.label, "k", side, tr.qty, tr.sig["k_px"])
        if qty:
            self._book(tr, "k", side, qty, px, at)
            tr.k_qty, tr.k_px, tr.k_ts = qty, px, at
        tr.k_done = True
        self._after_entry(tr, at)

    def _poly_entry(self, at, tr):
        side = "sell" if tr.dir == "K_BUY" else "buy"
        qty, px = self._take(tr.label, "p", side, tr.qty, tr.sig["p_px"])
        if qty:
            self._book(tr, "p", side, qty, px, at)
            tr.p_qty, tr.p_px, tr.p_ts = qty, px, at
        tr.p_done = True
        if self.cfg.mode == "poly_first":
            if qty:      # hedge on Kalshi at the going price once Polymarket has filled
                self._push(at + self.cfg.kalshi_lat_s, self._kalshi_hedge, tr, qty)
            else:
                tr.k_done = True
                self._after_entry(tr, at)
            return
        self._after_entry(tr, at)

    def _kalshi_hedge(self, at, tr, qty_needed):
        side = "buy" if tr.dir == "K_BUY" else "sell"
        qty, px = self._take(tr.label, "k", side, qty_needed, None)
        if qty:
            self._book(tr, "k", side, qty, px, at)
            tr.k_qty, tr.k_px, tr.k_ts = qty, px, at
        tr.k_done = True
        self._after_entry(tr, at)

    def _after_entry(self, tr, at):
        if not (tr.k_done and tr.p_done):
            return
        if tr.pos == 0:
            self._finalize(tr, at)
        else:
            self._push(at + self.cfg.unwind_s, self._unwind, tr)

    def _unwind(self, at, tr):
        """Flatten a leftover position on Kalshi (no delay there)."""
        tr.attempts += 1
        need = abs(tr.pos)
        side = "sell" if tr.pos > 0 else "buy"
        qty, px = self._take(tr.label, "k", side, need, None)
        if qty:
            self._book(tr, "k", side, qty, px, at)
            tr.unwind_qty += qty
            tr.unwind_px = px
        if tr.pos == 0 or tr.attempts >= self.cfg.unwind_tries:
            self._finalize(tr, at)
        else:
            self._push(at + 1.0, self._unwind, tr)

    # --------------------------------------------------------------- closing
    def _finalize(self, tr, at, forced=False):
        tr.residual = abs(tr.pos)
        value = 0.0
        if tr.pos != 0:                       # still holding something: value at Kalshi's mid
            q = self.q.get((tr.label, "k")) or self.q.get((tr.label, "p"))
            mid = (q.bid + q.ask) / 2.0 if q and q.bid is not None else 0.5
            value = tr.pos * mid
        tr.pnl = tr.cash - tr.fees + value
        matched = min(tr.k_qty, tr.p_qty)
        if tr.k_qty == 0 and tr.p_qty == 0:
            tr.status = "no_fill"
        elif matched > 0 and tr.residual == 0 and tr.unwind_qty == 0:
            tr.status = "paired"
        elif matched > 0:
            tr.status = "paired_partial"
        else:
            tr.status = "one_leg_only"
        if forced and tr.residual:
            tr.status += "_open"
        self.open.pop(tr.tid, None)
        self.open_match.discard(tr.match)
        self.closed.append(tr)
        if self.on_log:
            self.on_log(f"PAPER CLOSED #{tr.tid} [{tr.label}] {tr.status}: Kalshi {tr.k_qty}"
                        f"{'' if tr.k_px is None else '@%.2f' % tr.k_px}, Polymarket {tr.p_qty}"
                        f"{'' if tr.p_px is None else '@%.2f' % tr.p_px} | P&L ${tr.pnl:.2f}")
        if self._w:
            self._w.writerow([
                tr.tid, f"{tr.sig_ts:.3f}", tr.label, tr.sport, tr.dir, tr.qty,
                tr.sig["k_px"], tr.sig["p_px"], round(tr.sig["gross"], 4), round(tr.sig["net"], 4),
                tr.k_qty, tr.k_px if tr.k_px is not None else "", f"{tr.k_ts:.3f}" if tr.k_ts else "",
                tr.p_qty, tr.p_px if tr.p_px is not None else "", f"{tr.p_ts:.3f}" if tr.p_ts else "",
                matched, tr.unwind_qty, tr.unwind_px if tr.unwind_px is not None else "",
                tr.residual, round(tr.fees, 2), round(tr.pnl, 4), tr.status, self.cfg.mode, tr.delay,
                tr.fee_kind, tr.k_id, tr.p_id, tr.close_ts if tr.close_ts is not None else "",
                round(tr.cash, 4), tr.kpos, tr.ppos, tr.p_slug])
            self._fh.flush()

    def close(self, at=None):
        """Finish: run what is still scheduled soon, then force-close anything open."""
        if at is None:
            at = self.now
        self.advance_to(at + 5.0)
        for tr in list(self.open.values()):
            self._finalize(tr, at, forced=True)
        if self._fh:
            self._fh.close()
            self._fh = None

    # --------------------------------------------------------------- summary
    def summary(self):
        done = self.closed
        filled = [t for t in done if t.status != "no_fill"]
        paired = [t for t in done if t.status.startswith("paired")]
        s = {
            "signals": self.signals,
            "closed": len(done),
            "no_fill": sum(1 for t in done if t.status == "no_fill"),
            "paired": sum(1 for t in done if t.status == "paired"),
            "partial": sum(1 for t in done if t.status.startswith("paired_partial")),
            "one_leg": sum(1 for t in done if t.status.startswith("one_leg")),
            "open": len(self.open),
            "pnl": sum(t.pnl for t in done),
            "fees": sum(t.fees for t in done),
            "avg_pnl": (sum(t.pnl for t in filled) / len(filled)) if filled else 0.0,
            "paired_pnl": sum(t.pnl for t in paired),
            "leg_loss": sum(t.pnl for t in done if t.status.startswith("one_leg")),
            "contracts": sum(max(t.k_qty, t.p_qty) for t in filled),
            "unknown_size_skips": self.skipped_unknown_size,
            "implausible_skips": self.skipped_implausible,
            "stalled_skips": self.skipped_stalled,
        }
        return s
