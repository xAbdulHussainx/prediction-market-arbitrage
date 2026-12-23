"""
Polymarket US feed - real-time order books for the 15-minute crypto windows (the exchange you can trade
from the US). Same job as polymarket_feed.py (the global site), same output: it writes the best bid/ask and
the size sitting at each into the shared PriceCache under the platform name "polymarket", so the recorder,
paper trader, replay and settlement tools all work unchanged.

How it connects (from Polymarket US's docs):
  * wss://api.polymarket.us/v1/ws/markets, handshake signed with your API key (Ed25519 over
    timestamp + "GET" + path). Reading prices needs the key but never places an order.
  * subscribe: {"subscribe": {"requestId", "subscriptionType", "marketSlugs": [...up to 100...]}}
    - SUBSCRIPTION_TYPE_MARKET_DATA  -> a full top-of-book snapshot on every change (bids/offers best-first)
    - SUBSCRIPTION_TYPE_TRADE        -> executed trades
  * Only a market in state MARKET_STATE_OPEN produces a quote; pre-open / suspended / auction books are
    recorded as "no quote" so nothing is ever paper-traded against them.

Credentials (.env): POLYMARKET_US_KEY_ID and POLYMARKET_US_SECRET_KEY (base64 Ed25519 secret).
The key is only used to sign the handshake. It is never printed or written anywhere.

Resilience: any error is logged and retried with back-off; if the stream goes silent it reconnects.
The first few messages that are not prices or trades (acknowledgements, errors) are logged so a mistake
in my reading of the docs shows up in the terminal instead of failing silently.
"""

import asyncio
import base64
import json
import logging
import os
import re
import time
from datetime import datetime, timezone
from urllib.parse import urlparse

import websockets
from cryptography.hazmat.primitives.asymmetric import ed25519
from dotenv import load_dotenv

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
load_dotenv(os.path.join(BASE_DIR, ".env"))

log = logging.getLogger("polymarket_us_feed")

WS_URL = os.getenv("PM_WS_URL", "wss://api.polymarket.us/v1/ws/markets")
WS_PATH = urlparse(WS_URL).path                      # the signed path: /v1/ws/markets
MAX_PER_SUBSCRIPTION = 100
STALL_RECONNECT_S = 30                               # with 8+ markets subscribed, 30s of silence = stalled stream
SUB_BOOK = "SUBSCRIPTION_TYPE_MARKET_DATA"
SUB_TRADE = "SUBSCRIPTION_TYPE_TRADE"
OPEN = "MARKET_STATE_OPEN"

_last_data = 0.0
_other_logged = 0
_state_seen = {}                                     # slug -> last market state (to log transitions)


def _clean(v):
    return (v or "").strip().strip('"').strip("'")


def load_credentials():
    key_id, secret = _clean(os.getenv("POLYMARKET_US_KEY_ID")), _clean(os.getenv("POLYMARKET_US_SECRET_KEY"))
    if not key_id or not secret:
        raise SystemExit("Polymarket US credentials missing: set POLYMARKET_US_KEY_ID and POLYMARKET_US_SECRET_KEY in .env "
                         "(create a key at polymarket.us/developer)")
    return key_id, secret


def build_headers(key_id, secret_b64, now_ms=None):
    """Handshake headers: Ed25519 signature of timestamp + "GET" + path, base64. Timestamp must be within 30s of server time."""
    sk = ed25519.Ed25519PrivateKey.from_private_bytes(base64.b64decode(secret_b64)[:32])
    ts = str(int(time.time() * 1000) if now_ms is None else now_ms)
    sig = base64.b64encode(sk.sign(f"{ts}GET{WS_PATH}".encode())).decode()
    return {"X-PM-Access-Key": key_id, "X-PM-Timestamp": ts, "X-PM-Signature": sig}


# ---------------------------------------------------------------- parsing helpers
_FRAC = re.compile(r"(\.\d{6})\d+")


def parse_ts(s):
    """ISO timestamp (any number of fractional digits, with or without Z) -> epoch seconds, or None."""
    if not s:
        return None
    try:
        d = datetime.fromisoformat(_FRAC.sub(r"\1", str(s)).replace("Z", "+00:00"))
    except ValueError:
        return None
    return (d if d.tzinfo else d.replace(tzinfo=timezone.utc)).timestamp()


def _num(x):
    """float from {"value": "0.55", "currency": "USD"}, "0.55" or 0.55; None if missing/invalid."""
    if isinstance(x, dict):
        x = x.get("value")
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def _level(levels, best):
    """(price, size) of the best level; best = max for bids, min for offers. Tolerates unsorted input."""
    pts = [(_num(l.get("px")), _num(l.get("qty"))) for l in (levels or []) if isinstance(l, dict)]
    pts = [(p, q) for p, q in pts if p is not None]
    if not pts:
        return None, None
    p = best(p for p, _ in pts)
    return p, sum(q or 0.0 for pp, q in pts if pp == p)


def subscribe_msg(request_id, sub_type, slugs):
    return json.dumps({"subscribe": {"requestId": request_id, "subscriptionType": sub_type, "marketSlugs": list(slugs)}})


def _note_other(m):
    global _other_logged
    text = json.dumps(m)[:300]
    if any("error" in str(k).lower() for k in m):
        log.warning("Polymarket US error message: %s", text)
    elif _other_logged < 6:
        _other_logged += 1
        log.info("Polymarket US message: %s", text)


# ---------------------------------------------------------------- message handling
async def handle_message(raw, price_cache, recv_ts):
    global _last_data
    try:
        data = json.loads(raw)
    except (ValueError, TypeError):
        log.warning("Polymarket US: unreadable message %r", str(raw)[:120])
        return
    for m in (data if isinstance(data, list) else [data]):
        if not isinstance(m, dict):
            continue
        if "marketData" in m:
            _last_data = time.time()
            await _on_book(m["marketData"] or {}, price_cache, recv_ts)
        elif "marketDataLite" in m:
            _last_data = time.time()
            await _on_lite(m["marketDataLite"] or {}, price_cache, recv_ts)
        elif "trade" in m:
            _on_trade(m["trade"] or {}, price_cache, recv_ts)
        else:
            _note_other(m)


async def _on_book(md, pc, recv_ts):
    slug = md.get("marketSlug")
    label = pc.label_for_polymarket_token(slug)
    if label is None:
        return
    pc.count_message("polymarket")
    state = md.get("state")
    if state != _state_seen.get(slug):
        if slug in _state_seen:
            log.info("Polymarket US %s: %s -> %s", slug, _state_seen[slug].replace("MARKET_STATE_", ""), str(state).replace("MARKET_STATE_", ""))
        _state_seen[slug] = state
    bid, bsz = _level(md.get("bids"), max)
    ask, asz = _level(md.get("offers"), min)
    if state is not None and state != OPEN:          # not tradable: record "no quote"
        bid = ask = bsz = asz = None
    await pc.update(label, "polymarket", bid, ask, recv_ts, parse_ts(md.get("transactTime")), bsz, asz)


async def _on_lite(md, pc, recv_ts):
    slug = md.get("marketSlug")
    label = pc.label_for_polymarket_token(slug)
    if label is None:
        return
    pc.count_message("polymarket")
    await pc.update(label, "polymarket", _num(md.get("bestBid")), _num(md.get("bestAsk")), recv_ts, None, None, None)


def _on_trade(tr, pc, recv_ts):
    slug = tr.get("marketSlug")
    label = pc.label_for_polymarket_token(slug)
    price, size = _num(tr.get("price")), _num(tr.get("quantity"))
    if label is None or price is None or size is None:
        return
    taker = (tr.get("taker") or {}).get("side")
    side = "buy" if taker == "ORDER_SIDE_BUY" else ("sell" if taker == "ORDER_SIDE_SELL" else "")
    pc.record_trade(label, "polymarket", side, price, size, recv_ts, parse_ts(tr.get("tradeTime")))


# ---------------------------------------------------------------- connection loop
async def _subscribe(ws, slugs, counter):
    for i in range(0, len(slugs), MAX_PER_SUBSCRIPTION):
        chunk = slugs[i:i + MAX_PER_SUBSCRIPTION]
        counter[0] += 1
        await ws.send(subscribe_msg(f"md-{counter[0]}", SUB_BOOK, chunk))
        await ws.send(subscribe_msg(f"tr-{counter[0]}", SUB_TRADE, chunk))


async def _pump(ws, pc, counter):
    """Subscribe to windows added after the connection opened; reconnect if the stream stalls."""
    while True:
        await asyncio.sleep(0.5)
        new = pc.take_new("polymarket")
        if new:
            await _subscribe(ws, new, counter)
            log.info("Polymarket US: subscribed to %d new window(s)", len(new))
        if len(pc._by_poly_token) >= 8 and time.time() - _last_data > STALL_RECONNECT_S:
            log.warning("Polymarket US sent no data for %ds - reconnecting for a fresh snapshot", STALL_RECONNECT_S)
            await ws.close()
            return


async def run(price_cache):
    global _last_data
    key_id, secret = load_credentials()
    backoff = 1
    while True:
        slugs = list(price_cache._by_poly_token.keys())
        if not slugs:
            await asyncio.sleep(2)
            continue
        try:
            headers = build_headers(key_id, secret)
            async with websockets.connect(WS_URL, additional_headers=headers) as ws:
                log.info("Polymarket US connected, subscribing to %d window(s)", len(slugs))
                backoff = 1
                _last_data = time.time()
                price_cache.mark_reconnect("polymarket")
                price_cache.take_new("polymarket")          # already part of the full list below
                counter = [0]
                await _subscribe(ws, slugs, counter)
                pump = asyncio.create_task(_pump(ws, price_cache, counter))
                try:
                    async for raw in ws:
                        await handle_message(raw, price_cache, time.time())
                finally:
                    pump.cancel()
            log.warning("Polymarket US connection closed - reconnecting")
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            code = getattr(getattr(e, "response", None), "status_code", None)
            if code in (401, 403):
                log.error("Polymarket US refused the connection (%s): check POLYMARKET_US_KEY_ID / POLYMARKET_US_SECRET_KEY, "
                          "and that this computer's clock is accurate (signatures must be within 30 s of server time)", code)
                backoff = 30
            else:
                log.warning("Polymarket US feed error (%s: %s) - retrying in %ds", type(e).__name__, e, backoff)
        await asyncio.sleep(backoff)
        backoff = min(backoff * 2, 30)
