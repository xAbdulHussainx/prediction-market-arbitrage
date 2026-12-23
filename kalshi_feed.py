"""
Kalshi feed. Subscribes (one signed connection) to three channels:

  ticker           -> "kalshi"       quotes, delivered in ~1-second batches (the
                                     proven feed; drives the live alerts)
  orderbook_delta  -> "kalshi_book"  real-time quotes WITH sizes, built from a
                                     locally kept order book (recorded for the
                                     comparison; does not drive alerts)
  trade            -> trades file    executed trades

Resilience: ANY error is logged and retried with back-off, so a Kalshi hiccup
can never take down the Polymarket feed or the recording. If the order-book
sequence numbers keep breaking, the book feed switches itself off and the
ticker feed carries on.
"""

import asyncio
import json
import logging
import time

import websockets

import config
from kalshi_auth import build_ws_headers, load_private_key
from timeutil import to_epoch

log = logging.getLogger("kalshi_feed")

SEQ_GAP_LIMIT = 3          # this many sequence breaks...
SEQ_GAP_WINDOW_S = 300     # ...within this many seconds switches the book feed off

_book_enabled = True
_gap_times = []
_samples_logged = set()


class SequenceGap(Exception):
    """An order-book message was missed; the local book can't be trusted."""


async def run(price_cache):
    ws_url = config.KALSHI_WS_URLS[config.KALSHI_ENV]

    if not config.KALSHI_KEY_ID or not config.KALSHI_PRIVATE_KEY_PATH:
        log.error("Missing KALSHI_KEY_ID / KALSHI_PRIVATE_KEY_PATH in .env - "
                  "Kalshi feed cannot connect without them.")
        return

    try:
        private_key = load_private_key(config.KALSHI_PRIVATE_KEY_PATH)
    except FileNotFoundError:
        log.error("Kalshi private key file not found at: %s - check "
                  "KALSHI_PRIVATE_KEY_PATH in .env (and that the file name is exact).",
                  config.KALSHI_PRIVATE_KEY_PATH)
        return
    except Exception as e:  # noqa: BLE001
        log.error("Could not read the Kalshi private key file (%s: %s). It should "
                  "start with -----BEGIN RSA PRIVATE KEY-----", type(e).__name__, e)
        return

    backoff = 1
    while True:
        tickers = list(price_cache._by_kalshi_ticker.keys())
        if not tickers:            # an EMPTY list would mean "all markets" - wait for some instead
            await asyncio.sleep(2)
            continue
        try:
            headers = build_ws_headers(config.KALSHI_KEY_ID, private_key)
            async with websockets.connect(ws_url, additional_headers=headers) as ws:
                log.info("Kalshi connected, subscribing to %d ticker(s)", len(tickers))
                backoff = 1
                price_cache.mark_reconnect("kalshi")
                price_cache.mark_reconnect("kalshi_book")
                price_cache.take_new("kalshi")       # already part of the full list below
                session = KalshiSession(price_cache)

                await ws.send(json.dumps({
                    "id": 1,
                    "cmd": "subscribe",
                    "params": {"channels": ["ticker", "orderbook_delta", "trade"],
                               "market_tickers": tickers},
                }))

                pump = asyncio.create_task(_pump(ws, price_cache, session))
                try:
                    async for raw in ws:
                        await session.handle(raw, time.time())
                finally:
                    pump.cancel()

        except Exception as e:  # noqa: BLE001 - deliberate catch-all, see docstring
            log.warning("Kalshi feed problem (%s: %s) - reconnecting in %ss",
                        type(e).__name__, e, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)


async def _pump(ws, pc, session):
    """Subscribe to markets that were added after the connection was opened
    (crypto windows roll every 15 minutes). If Kalshi rejects the update, or the
    subscription ids never arrive, close the connection so the next reconnect
    subscribes to the whole current list instead."""
    msg_id = 100
    waited = 0
    while True:
        await asyncio.sleep(0.5)
        new = pc.take_new("kalshi")
        if not new:
            waited = 0
            continue
        sids = dict(session.sids)
        if len(sids) < 3:
            pc.requeue("kalshi", new)
            waited += 1
            if waited >= 20:
                log.warning("Kalshi subscription ids never arrived - reconnecting to pick up new markets")
                await ws.close()
                return
            continue
        waited = 0
        errors_before = session.error_count
        for chan, sid in sids.items():
            msg_id += 1
            await ws.send(json.dumps({"id": msg_id, "cmd": "update_subscription",
                                      "params": {"sids": [sid], "market_tickers": new,
                                                 "action": "add_markets"}}))
        ob = sids.get("orderbook_delta")
        if ob is not None:
            msg_id += 1
            await ws.send(json.dumps({"id": msg_id, "cmd": "update_subscription",
                                      "params": {"sids": [ob], "market_tickers": new,
                                                 "action": "get_snapshot"}}))
        log.info("Kalshi: subscribed to %d new market(s)", len(new))
        await asyncio.sleep(1.0)
        if session.error_count > errors_before:
            log.warning("Kalshi rejected the subscription update - reconnecting to resubscribe")
            await ws.close()
            return


def _k(price):
    return round(float(price), 4)


def _price(msg, name):
    """0-1 dollars from '<name>_dollars' (decimal string) or '<name>' (cents)."""
    if msg.get(f"{name}_dollars") is not None:
        return float(msg[f"{name}_dollars"])
    if msg.get(name) is not None:
        v = float(msg[name])
        return v / 100.0 if v > 1.0 else v
    return None


def _levels(levels):
    """[[price, size], ...] -> {price: size}. Accepts dollar strings or cents."""
    out = {}
    for lv in levels or []:
        p, s = float(lv[0]), float(lv[1])
        if p > 1.0:
            p /= 100.0
        if s > 0:
            out[_k(p)] = s
    return out


class KalshiSession:
    """State for ONE connection: the local order books and sequence numbers."""

    def __init__(self, price_cache):
        self.pc = price_cache
        self.books = {}        # ticker -> {"yes": {price: size}, "no": {price: size}}
        self.last_seq = {}     # sid -> last order-book seq seen
        self.sids = {}         # channel -> subscription id (from 'subscribed' replies)
        self.error_count = 0
        self._warned = 0

    def _warn(self, text):
        self._warned += 1
        if self._warned <= 20:
            log.warning(text)

    async def handle(self, raw, recv_ts):
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            log.warning("Kalshi sent non-JSON message: %r", str(raw)[:200])
            return

        mtype = data.get("type")
        if mtype == "ticker":
            await self._ticker(data, recv_ts)
        elif mtype in ("orderbook_snapshot", "orderbook_delta"):
            await self._orderbook(data, mtype, recv_ts)   # may raise SequenceGap
        elif mtype == "trade":
            self._trade(data, recv_ts)
        elif mtype == "error":
            self.error_count += 1
            err = data.get("msg", {})
            log.error("Kalshi error %s: %s", err.get("code"), err.get("msg"))
        elif mtype == "subscribed":
            msg = data.get("msg", {})
            if msg.get("channel") and msg.get("sid") is not None:
                self.sids[msg["channel"]] = msg["sid"]
            log.info("Kalshi subscription confirmed: %s", str(data)[:300])

    def _sample(self, kind, data):
        if kind not in _samples_logged:
            _samples_logged.add(kind)
            log.info("First Kalshi %s message (for debugging): %s", kind, str(data)[:500])

    # --- ticker channel (unchanged behaviour) --------------------------------
    async def _ticker(self, data, recv_ts):
        self.pc.count_message("kalshi")
        msg = data.get("msg", {})
        self._sample("ticker", data)
        label = self.pc.label_for_kalshi_ticker(msg.get("market_ticker"))
        if not label:
            return
        try:
            bid, ask = _price(msg, "yes_bid"), _price(msg, "yes_ask")
        except (TypeError, ValueError):
            self._warn(f"Unreadable Kalshi prices: {str(msg)[:300]}")
            return
        if bid is None or ask is None:
            return
        exch = to_epoch(msg.get("ts_ms") if msg.get("ts_ms") is not None else msg.get("ts"))
        await self.pc.update(label, "kalshi", bid, ask, recv_ts, exch_ts=exch)

    # --- order-book channel --------------------------------------------------
    async def _orderbook(self, data, mtype, recv_ts):
        global _book_enabled
        if not _book_enabled:
            return
        self.pc.count_message("kalshi_book")
        self._sample(mtype, data)

        sid, seq = data.get("sid"), data.get("seq")
        if mtype == "orderbook_delta" and seq is not None:
            last = self.last_seq.get(sid)
            if last is not None and seq != last + 1:
                self.pc.health["kalshi_seq_gaps"] += 1
                now = time.time()
                _gap_times.append(now)
                recent = [t for t in _gap_times if now - t <= SEQ_GAP_WINDOW_S]
                _gap_times[:] = recent
                if len(recent) >= SEQ_GAP_LIMIT:
                    _book_enabled = False
                    log.error("Kalshi order-book sequence keeps breaking - switching the "
                              "book feed OFF (ticker feed continues).")
                    return
                raise SequenceGap(f"expected seq {last + 1}, got {seq}")
        if seq is not None:
            self.last_seq[sid] = seq

        msg = data.get("msg", {})
        ticker = msg.get("market_ticker")
        label = self.pc.label_for_kalshi_ticker(ticker)
        if not label:
            return

        try:
            if mtype == "orderbook_snapshot":
                yes_lv = msg.get("yes_dollars_fp", msg.get("yes"))
                no_lv = msg.get("no_dollars_fp", msg.get("no"))
                self.books[ticker] = {"yes": _levels(yes_lv), "no": _levels(no_lv)}
            else:
                book = self.books.get(ticker)
                if book is None:
                    return                      # no snapshot yet - can't apply a delta
                side = msg["side"]
                price = _k(_price(msg, "price"))
                delta = float(msg["delta_fp"] if msg.get("delta_fp") is not None else msg["delta"])
                new = book[side].get(price, 0.0) + delta
                if new > 1e-9:
                    book[side][price] = new
                else:
                    book[side].pop(price, None)
            exch = to_epoch(msg.get("ts_ms") if msg.get("ts_ms") is not None else msg.get("ts"))
            await self._emit(label, ticker, recv_ts, exch)
        except (TypeError, ValueError, KeyError) as e:
            self._warn(f"Unreadable Kalshi {mtype} ({type(e).__name__}: {e}): {str(msg)[:300]}")

    async def _emit(self, label, ticker, recv_ts, exch_ts):
        book = self.books[ticker]
        yes, no = book["yes"], book["no"]
        if not yes or not no:
            return
        best_yes_bid = max(yes)
        best_no_bid = max(no)
        bid = best_yes_bid
        ask = round(1.0 - best_no_bid, 4)    # a NO bid at p is a YES offer at 1-p
        if ask < bid:
            self._warn(f"Kalshi book crossed for {ticker}: bid {bid} ask {ask} - skipped")
            return

        # Self-check against the ticker feed (it can lag up to ~1s, so only a
        # persistently high mismatch rate means the price convention is wrong).
        q = self.pc.peek(label, "kalshi")
        if q and 0 <= recv_ts - q["ts"] < 2.0:
            self.pc.health["kalshi_book_checks"] += 1
            if abs(q["bid"] - bid) > 0.02 or abs(q["ask"] - ask) > 0.02:
                self.pc.health["kalshi_book_mismatch"] += 1

        await self.pc.update(label, "kalshi_book", bid, ask, recv_ts,
                             exch_ts=exch_ts, bid_size=yes[best_yes_bid],
                             ask_size=no[best_no_bid])

    # --- trade channel -------------------------------------------------------
    def _trade(self, data, recv_ts):
        msg = data.get("msg", {})
        self._sample("trade", data)
        label = self.pc.label_for_kalshi_ticker(msg.get("market_ticker"))
        if not label:
            return
        try:
            price = _price(msg, "yes_price")
            size = msg.get("count_fp", msg.get("count"))
            size = float(size) if size is not None else None
            side = msg.get("taker_outcome_side") or msg.get("taker_side") or msg.get("taker_book_side")
            exch = to_epoch(msg.get("ts_ms") if msg.get("ts_ms") is not None else msg.get("ts"))
        except (TypeError, ValueError):
            self._warn(f"Unreadable Kalshi trade: {str(msg)[:300]}")
            return
        self.pc.record_trade(label, "kalshi", side, price, size, recv_ts, exch)
