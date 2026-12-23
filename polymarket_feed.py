"""
Polymarket feed (public 'market' channel, no auth). Prices still come straight
from the messages' best bid/ask (the proven approach). On top of that it keeps
a local copy of each order book so it can record the SIZE sitting at the best
bid and ask, and it records Polymarket's own timestamps and executed trades.

The local book is rebuilt from a full 'book' snapshot on every (re)connect, and
checked against the best bid/ask the exchange sends - the mismatch rate shows
in the progress line, so if my book-keeping is wrong you'll see it.

Resilience: ANY error is logged and retried with back-off, so a Polymarket
hiccup can never take down the Kalshi feed or the recording.
"""

import asyncio
import json
import logging
import time

import websockets

import config
from timeutil import to_epoch

log = logging.getLogger("polymarket_feed")

HEARTBEAT_INTERVAL_S = 10
STALL_RECONNECT_S = 30     # with 8+ markets subscribed, 30s of silence means the stream stalled: reconnect
_last_data = 0.0

_books = {}          # asset_id -> {"bids": {price: size}, "asks": {price: size}}
_warned = 0


def _k(price):
    return round(float(price), 4)


def _warn(text):
    global _warned
    _warned += 1
    if _warned <= 20:
        log.warning(text)


async def run(price_cache):
    backoff = 1
    while True:
        token_ids = list(price_cache._by_poly_token.keys())
        if not token_ids:
            await asyncio.sleep(2)
            continue
        try:
            async with websockets.connect(config.POLYMARKET_WS_URL) as ws:
                log.info("Polymarket connected, subscribing to %d token(s)", len(token_ids))
                backoff = 1
                _books.clear()
                global _last_data
                _last_data = time.time()
                price_cache.mark_reconnect("polymarket")
                price_cache.take_new("polymarket")     # already part of the full list below

                await ws.send(json.dumps({
                    "assets_ids": token_ids,
                    "type": "market",
                    "custom_feature_enabled": True,
                }))

                heartbeat_task = asyncio.create_task(_heartbeat(ws))
                pump_task = asyncio.create_task(_pump(ws, price_cache))
                try:
                    async for raw in ws:
                        recv_ts = time.time()
                        if raw in ("PONG", "PING"):
                            continue
                        await _handle_message(raw, price_cache, recv_ts)
                finally:
                    heartbeat_task.cancel()
                    pump_task.cancel()

        except Exception as e:  # noqa: BLE001 - deliberate catch-all, see docstring
            log.warning("Polymarket feed problem (%s: %s) - reconnecting in %ss",
                        type(e).__name__, e, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)


async def _pump(ws, pc):
    """Subscribe to tokens added while running (crypto windows roll every 15 min)."""
    while True:
        await asyncio.sleep(0.5)
        new = pc.take_new("polymarket")
        for i in range(0, len(new), 100):
            await ws.send(json.dumps({"assets_ids": new[i:i + 100], "operation": "subscribe"}))
        if new:
            log.info("Polymarket: subscribed to %d new token(s)", len(new))
        if len(pc._by_poly_token) >= 8 and time.time() - _last_data > STALL_RECONNECT_S:
            log.warning("Polymarket sent no data for %ds - reconnecting for a fresh snapshot", STALL_RECONNECT_S)
            await ws.close()
            return


async def _heartbeat(ws):
    while True:
        await asyncio.sleep(HEARTBEAT_INTERVAL_S)
        try:
            await ws.send("PING")
        except Exception:  # noqa: BLE001
            return


async def _handle_message(raw, price_cache, recv_ts):
    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        log.warning("Polymarket sent non-JSON message: %r", str(raw)[:200])
        return

    global _last_data
    _last_data = time.time()
    events = data if isinstance(data, list) else [data]
    for event in events:
        if not isinstance(event, dict):
            continue
        price_cache.count_message("polymarket")
        try:
            et = event.get("event_type")
            if et == "book":
                await _handle_book(event, price_cache, recv_ts)
            elif et == "price_change":
                await _handle_price_change(event, price_cache, recv_ts)
            elif et == "best_bid_ask":
                await _handle_best_bid_ask(event, price_cache, recv_ts)
            elif et == "last_trade_price":
                _handle_trade(event, price_cache, recv_ts)
        except (TypeError, ValueError, KeyError) as e:
            _warn(f"Unreadable Polymarket {event.get('event_type')} event "
                  f"({type(e).__name__}: {e}): {str(event)[:300]}")


def _sizes_at(asset_id, bid, ask):
    """Contracts sitting at the given best bid / ask in our local book."""
    book = _books.get(asset_id)
    if not book:
        return None, None
    return book["bids"].get(_k(bid)), book["asks"].get(_k(ask))


async def _handle_book(event, price_cache, recv_ts):
    asset_id = event.get("asset_id")
    label = price_cache.label_for_polymarket_token(asset_id)
    if not label:
        return
    bids = {_k(l["price"]): float(l["size"]) for l in event.get("bids", []) if float(l["size"]) > 0}
    asks = {_k(l["price"]): float(l["size"]) for l in event.get("asks", []) if float(l["size"]) > 0}
    _books[asset_id] = {"bids": bids, "asks": asks}
    if not bids or not asks:
        return
    best_bid, best_ask = max(bids), min(asks)
    await price_cache.update(label, "polymarket", best_bid, best_ask, recv_ts,
                             exch_ts=to_epoch(event.get("timestamp")),
                             bid_size=bids[best_bid], ask_size=asks[best_ask])


async def _handle_price_change(event, price_cache, recv_ts):
    exch = to_epoch(event.get("timestamp"))
    for change in event.get("price_changes", []):
        asset_id = change.get("asset_id")
        label = price_cache.label_for_polymarket_token(asset_id)
        if not label:
            continue

        # Keep the local book in step: 'size' is the new total at that price
        # level, and 0 means the level is gone.
        book = _books.get(asset_id)
        if book is not None and change.get("price") is not None and change.get("size") is not None:
            side = "bids" if str(change.get("side", "")).upper() == "BUY" else "asks"
            price, size = _k(change["price"]), float(change["size"])
            if size > 0:
                book[side][price] = size
            else:
                book[side].pop(price, None)

        bid, ask = change.get("best_bid"), change.get("best_ask")
        if bid is None or ask is None:
            continue
        bid, ask = float(bid), float(ask)

        # Self-check: does our local book agree with the exchange's best prices?
        if book is not None and book["bids"] and book["asks"]:
            price_cache.health["poly_book_checks"] += 1
            if _k(bid) != max(book["bids"]) or _k(ask) != min(book["asks"]):
                price_cache.health["poly_book_mismatch"] += 1

        bsz, asz = _sizes_at(asset_id, bid, ask)
        await price_cache.update(label, "polymarket", bid, ask, recv_ts,
                                 exch_ts=exch, bid_size=bsz, ask_size=asz)


async def _handle_best_bid_ask(event, price_cache, recv_ts):
    asset_id = event.get("asset_id")
    label = price_cache.label_for_polymarket_token(asset_id)
    if not label:
        return
    bid, ask = event.get("best_bid"), event.get("best_ask")
    if bid is None or ask is None:
        return
    bid, ask = float(bid), float(ask)
    bsz, asz = _sizes_at(asset_id, bid, ask)
    await price_cache.update(label, "polymarket", bid, ask, recv_ts,
                             exch_ts=to_epoch(event.get("timestamp")),
                             bid_size=bsz, ask_size=asz)


def _handle_trade(event, price_cache, recv_ts):
    label = price_cache.label_for_polymarket_token(event.get("asset_id"))
    if not label:
        return
    price = float(event["price"]) if event.get("price") is not None else None
    size = float(event["size"]) if event.get("size") is not None else None
    price_cache.record_trade(label, "polymarket", event.get("side"), price, size,
                             recv_ts, to_epoch(event.get("timestamp")))
