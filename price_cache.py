"""
A shared store holding the latest best bid/ask each feed has seen for each
mapped market. Both WebSocket feeds write into this. Everything runs on one
asyncio event loop (single thread), so updates can never interleave mid-way;
the lock is just a safety net.

Platform names used:
  "kalshi"       Kalshi ticker channel (1-second batched, no sizes)
  "kalshi_book"  Kalshi order-book feed (real time, with sizes)  [recorded only]
  "polymarket"   Polymarket market channel (sizes from a locally kept book)

Markets can be ADDED while running (crypto windows roll every 15 minutes):
add_markets() registers them and queues their ids so each feed can subscribe.
"""

import asyncio
import time


class PriceCache:
    def __init__(self, market_map, on_update=None, on_tick=None,
                 on_reconnect=None, on_trade=None):
        """
        on_update:    callback(label, snapshot) once both platforms have data
        on_tick:      callback(label, platform, bid, ask, ts, exch_ts, bid_size, ask_size)
                      on EVERY update
        on_reconnect: callback(platform) when a feed (re)connects
        on_trade:     callback(label, platform, side, price, size, ts, exch_ts)
        """
        self._lock = asyncio.Lock()
        self._on_update = on_update
        self._on_tick = on_tick
        self._on_reconnect = on_reconnect
        self._on_trade = on_trade

        self._by_kalshi_ticker = {}
        self._by_poly_token = {}
        self._state = {}
        self.entries = {}                 # label -> the market-map entry
        self._new = {"kalshi": [], "polymarket": []}
        for m in market_map:
            self._register(m)

        # Data messages received (used by the stall watchdog) and trade counts.
        self.msg_counts = {"kalshi": 0, "kalshi_book": 0, "polymarket": 0}
        self.trade_counts = {"kalshi": 0, "polymarket": 0}
        # Self-checks on my own parsing, shown in the progress line.
        self.health = {"poly_book_checks": 0, "poly_book_mismatch": 0,
                       "kalshi_book_checks": 0, "kalshi_book_mismatch": 0,
                       "kalshi_seq_gaps": 0}

    def _register(self, m):
        lab = m["label"]
        self._by_kalshi_ticker[m["kalshi_ticker"]] = lab
        self._by_poly_token[m["polymarket_token_id"]] = lab
        self._state[lab] = {"kalshi": None, "polymarket": None}
        self.entries[lab] = m

    # --- adding / removing markets while running ---------------------------
    def add_markets(self, entries):
        """Register new markets; returns the labels that were actually new."""
        new = []
        for m in entries:
            if m["label"] in self._state:
                continue
            self._register(m)
            self._new["kalshi"].append(m["kalshi_ticker"])
            self._new["polymarket"].append(m["polymarket_token_id"])
            new.append(m["label"])
        return new

    def take_new(self, platform):
        """Ids added since the last call (feeds subscribe to these)."""
        out, self._new[platform] = self._new[platform], []
        return out

    def requeue(self, platform, items):
        self._new[platform] = list(items) + self._new[platform]

    def remove_markets(self, labels):
        for lab in labels:
            m = self.entries.pop(lab, None)
            self._state.pop(lab, None)
            if m:
                self._by_kalshi_ticker.pop(m["kalshi_ticker"], None)
                self._by_poly_token.pop(m["polymarket_token_id"], None)

    # --- lookups ------------------------------------------------------------
    def label_for_kalshi_ticker(self, ticker):
        return self._by_kalshi_ticker.get(ticker)

    def label_for_polymarket_token(self, token_id):
        return self._by_poly_token.get(token_id)

    def count_message(self, platform):
        self.msg_counts[platform] = self.msg_counts.get(platform, 0) + 1

    def mark_reconnect(self, platform):
        """Drop this platform's stored prices - they're stale after a gap."""
        for sides in self._state.values():
            sides[platform] = None
        if self._on_reconnect:
            self._on_reconnect(platform)

    def peek(self, label, platform):
        sides = self._state.get(label)
        return sides.get(platform) if sides else None

    async def update(self, label, platform, bid, ask, ts=None,
                     exch_ts=None, bid_size=None, ask_size=None):
        """ts = moment the message ARRIVED here (feeds pass it in);
        exch_ts = the exchange's own timestamp for the update, if it gave one."""
        if label not in self._state:
            return
        if ts is None:
            ts = time.time()

        async with self._lock:
            self._state[label][platform] = {"bid": bid, "ask": ask, "ts": ts}
            snapshot = dict(self._state[label])

        if self._on_tick:
            self._on_tick(label, platform, bid, ask, ts, exch_ts, bid_size, ask_size)
        if self._on_update and snapshot.get("kalshi") and snapshot.get("polymarket"):
            self._on_update(label, snapshot)

    def record_trade(self, label, platform, side, price, size, ts, exch_ts=None):
        self.trade_counts[platform] = self.trade_counts.get(platform, 0) + 1
        if self._on_trade:
            self._on_trade(label, platform, side, price, size, ts, exch_ts)
