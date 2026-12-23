"""
Crypto discovery for the paper trader - pairs Kalshi and Polymarket "Up or Down" windows.

WHICH MARKETS CAN BE PAIRED
  * 15-minute (the real match): Kalshi KX{ASSET}15M ("price up in next 15 mins?") and
    Polymarket {asset}-updown-15m-{start}. Same question: is the price at the end of the
    window higher than at the start? Each window is one new market on both platforms.
  * Hourly / daily: Kalshi's hourly and daily crypto markets are mostly FIXED-PRICE ladders
    ("Bitcoin above $X at 5 PM"), while Polymarket's are "up or down vs the window's open".
    Those are different bets, so a price gap between them is NOT an arbitrage. We only pair
    a Kalshi market if it is itself an up/down market (no dollar strike) whose window ends at
    exactly the same moment, with the same length, as a Polymarket Up/Down window. Expect few
    or none - the notes printed by discover() say how many Kalshi markets were skipped and why.

WHAT STAYS DIFFERENT EVEN FOR PAIRED WINDOWS
  Kalshi settles on a 60-second average of the CF Benchmarks Real-Time Index; Polymarket settles
  on Chainlink's BTC/USD stream. Close, but not the same number. When a move is tiny the two
  can disagree - so "hedged" crypto pairs are NOT guaranteed. settle_paper.py checks that
  against the real results.

Run  python crypto_markets.py  to preview what would be paired right now.
"""

import argparse
import re
import time
from datetime import datetime, timezone

from discover_tennis import _get_json, _json_list, fetch_kalshi_markets

GAMMA_EVENTS_URL = "https://gamma-api.polymarket.com/events"
WINDOWS = {"15m": 900, "1h": 3600, "1d": 86400}
ASSETS = {"btc": "BTC", "eth": "ETH", "sol": "SOL", "xrp": "XRP"}   # polymarket slug prefix -> Kalshi code
DEFAULT_POLY_DELAY_S = 0.25      # Polymarket's crypto taker hold: reported 250ms (cut to 50ms in Aug 2026?)
NEGATIVE_CACHE_S = 45

_UPDOWN_RE = re.compile(r"\b(up|down|higher|lower)\b", re.I)
_FIXED_RE = re.compile(r"\$|\babove\b|\bbelow\b|\bbetween\b|\bat or\b", re.I)


def iso_to_epoch(s):
    if not s:
        return None
    try:
        return datetime.fromisoformat(str(s).replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def is_updown(market):
    """A Kalshi market that asks up/down (not 'above $X')."""
    title = " ".join(str(market.get(k) or "") for k in ("title", "yes_sub_title"))
    return bool(_UPDOWN_RE.search(title)) and not _FIXED_RE.search(title)


def poly_event(slug, cache, now):
    hit = cache.get(slug)
    if hit and (hit[0] is not None or now - hit[1] < NEGATIVE_CACHE_S):
        return hit[0]
    try:
        data = _get_json(GAMMA_EVENTS_URL, {"slug": slug})
    except Exception:  # noqa: BLE001 - a missing window just means "not listed (yet)"
        data = None
    if isinstance(data, list):
        ev = data[0] if data else None
    elif isinstance(data, dict) and data.get("slug"):
        ev = data
    else:
        ev = None
    cache[slug] = (ev, now)
    return ev


def up_token(event):
    """(token id of the UP outcome, market dict) from a Polymarket up/down event."""
    for m in event.get("markets", []):
        outs = [str(o).lower() for o in _json_list(m.get("outcomes"))]
        toks = _json_list(m.get("clobTokenIds"))
        if len(outs) == 2 and len(toks) == 2 and not m.get("closed"):
            i = outs.index("up") if "up" in outs else 0
            return str(toks[i]), m
    return None


def discover(now, assets=("btc", "eth", "sol", "xrp"), horizons=("15m", "1h", "1d"),
             cache=None, ahead=3, poly_delay=DEFAULT_POLY_DELAY_S):
    """Returns (entries, notes). Entries follow the market_map.json shape, one per window,
    tracking the UP side (Kalshi YES == Polymarket Up)."""
    cache = cache if cache is not None else {}
    entries, notes = [], []
    for asset in assets:
        code = ASSETS[asset]
        for hz in horizons:
            dur = WINDOWS[hz]
            series = f"KX{code}15M" if hz == "15m" else f"KX{code}D"
            try:
                kmk = fetch_kalshi_markets([series], pause_s=0)
            except Exception as e:  # noqa: BLE001
                notes.append(f"{code} {hz}: could not read Kalshi {series} ({type(e).__name__})")
                continue
            candidates = [m for m in kmk if hz == "15m" or is_updown(m)]
            paired = 0
            for km in candidates:
                ce = iso_to_epoch(km.get("close_time") or km.get("expiration_time"))
                if ce is None or ce < now or ce - now > dur * ahead:
                    continue
                start = int(round(ce - dur))
                slug = f"{asset}-updown-{hz}-{start}"
                ev = poly_event(slug, cache, now)
                got = up_token(ev) if ev else None
                if not got:
                    continue
                token, pm = got
                delay = max(poly_delay, float(pm.get("secondsDelay") or 0))
                end = datetime.fromtimestamp(ce, timezone.utc)
                entries.append({
                    "label": f"{code} {hz} {end:%m-%d %H:%M}Z | Up",
                    "match_id": km.get("event_ticker") or km["ticker"],
                    "player": "Up",
                    "kalshi_ticker": km["ticker"],
                    "polymarket_token_id": token,
                    "polymarket_slug": slug,
                    "sport": "crypto",
                    "poly_delay_s": delay,
                    "fee_kind": "crypto",
                    "close_ts": float(ce),
                    "k_id": km["ticker"],
                    "p_id": token,
                    "horizon": hz,
                    "asset": code,
                })
                paired += 1
            if hz != "15m" or paired == 0:
                why = ""
                if hz != "15m" and not candidates and kmk:
                    why = " (Kalshi's are fixed-price 'above/below' markets - a different bet from Polymarket's up/down)"
                notes.append(f"{code} {hz}: {len(kmk)} Kalshi markets, {len(candidates)} up/down, "
                             f"{paired} paired with Polymarket{why}")
    return entries, notes


def main():
    ap = argparse.ArgumentParser(description="Preview which crypto windows would be paired right now")
    ap.add_argument("--assets", default="btc,eth,sol,xrp")
    ap.add_argument("--horizons", default="15m,1h,1d")
    a = ap.parse_args()
    entries, notes = discover(time.time(), tuple(a.assets.split(",")), tuple(a.horizons.split(",")))
    print(f"Paired windows: {len(entries)}")
    for e in sorted(entries, key=lambda e: (e["close_ts"], e["label"])):
        left = e["close_ts"] - time.time()
        print(f"  {e['label']:<28} ends in {left / 60:5.1f} min   Kalshi {e['kalshi_ticker']}   {e['polymarket_slug']}")
    for n in notes:
        print("  note:", n)


if __name__ == "__main__":
    main()
