"""
Crypto discovery for Polymarket US - pairs its 15-minute Up/Down windows with Kalshi's.

Both exchanges settle these on CF Benchmarks' Bitcoin/Ethereum/... Real-Time Index using the 60-second
average, so a Polymarket US window and the Kalshi KX{ASSET}15M window with the same end time are the same
bet (Kalshi YES = price went up = Polymarket US YES/long). Only 15-minute windows are paired.

Public data only (no key): GET https://gateway.polymarket.us/v1/markets?categories=crypto&active=true&closed=false
Each market carries assetPriceTerms: marketType UP_DOWN, horizon "15m", asset symbol, windowEnd, priceToBeat...

Entries follow the same shape as crypto_markets.py. The US market SLUG plays the role of the "token id":
that is what the live feed subscribes to and what settlement looks up.

Run  python crypto_markets_us.py  to preview what would be paired right now.
"""

import argparse
import os
import time
from datetime import datetime, timezone

import requests

from crypto_markets import ASSETS, iso_to_epoch
from discover_tennis import fetch_kalshi_markets

GATEWAY = os.getenv("PM_GATEWAY_BASE", "https://gateway.polymarket.us")
API = os.getenv("PM_API_BASE", "https://api.polymarket.us")
HORIZON_S = 900
PAGE = 100
MAX_PAGES = 12
MATCH_TOL_S = 2.0
US_DELAY_S = float(os.getenv("PAPER_US_DELAY", "0.0"))     # no taker hold is documented for Polymarket US; set if you find one
UP_DOWN = "ASSET_PRICE_MARKET_TYPE_UP_DOWN"


def _get(path, params):
    last = None
    for base in (GATEWAY, API):                             # public data lives on the gateway; the API host is a fallback
        try:
            r = requests.get(base + path, params=params, timeout=20)
            if r.status_code == 429:
                time.sleep(2)
                continue
            r.raise_for_status()
            return r.json()
        except requests.RequestException as e:
            last = e
    raise last or RuntimeError("Polymarket US request failed")


def fetch_us_windows(now, assets, ahead=3):
    """Open 15-minute Up/Down windows for the given assets that end within `ahead` windows. -> {(asset, end_epoch): market}"""
    out = {}
    wanted = {a.lower() for a in assets}
    offset = 0
    for _ in range(MAX_PAGES):
        data = _get("/v1/markets", {"categories": "crypto", "active": "true", "closed": "false", "limit": PAGE, "offset": offset})
        markets = data.get("markets") or []
        for m in markets:
            t = m.get("assetPriceTerms") or {}
            sym = ((t.get("asset") or {}).get("symbol") or "").lower()
            if t.get("marketType") != UP_DOWN or t.get("horizon") != "15m" or sym not in wanted:
                continue
            end = iso_to_epoch(t.get("windowEnd"))
            if end is None or end <= now or end - now > HORIZON_S * ahead:
                continue
            out[(sym, round(end))] = m
        if len(markets) < PAGE:
            break
        offset += PAGE
    return out


def discover(now, assets=("btc", "eth", "sol", "xrp"), cache=None, ahead=3, poly_delay=None):
    """Returns (entries, notes) in the market_map.json shape, one per window, tracking the UP side."""
    delay = US_DELAY_S if poly_delay is None else poly_delay
    entries, notes = [], []
    us = fetch_us_windows(now, assets, ahead)
    for asset in assets:
        code = ASSETS[asset]
        try:
            kmk = fetch_kalshi_markets([f"KX{code}15M"], pause_s=0)
        except Exception as e:  # noqa: BLE001
            notes.append(f"{code}: could not read Kalshi KX{code}15M ({type(e).__name__})")
            continue
        kal = []
        for km in kmk:
            ce = iso_to_epoch(km.get("close_time") or km.get("expiration_time"))
            if ce is not None and ce > now:
                kal.append((ce, km))
        n_us = sum(1 for (a, _e) in us if a == asset)
        paired = 0
        for (a, end), pm in sorted(us.items(), key=lambda kv: kv[0][1]):
            if a != asset:
                continue
            match = next((km for ce, km in kal if abs(ce - end) <= MATCH_TOL_S), None)
            if match is None:
                continue
            slug = pm["slug"]
            dt = datetime.fromtimestamp(end, timezone.utc)
            entries.append({
                "label": f"{code} 15m {dt:%m-%d %H:%M}Z | Up",
                "match_id": match.get("event_ticker") or match["ticker"],
                "player": "Up",
                "kalshi_ticker": match["ticker"],
                "polymarket_token_id": slug,                 # the slug is the id the live feed and settlement use
                "polymarket_slug": slug,
                "sport": "crypto",
                "poly_delay_s": delay,
                "fee_kind": "crypto",
                "close_ts": float(end),
                "k_id": match["ticker"],
                "p_id": slug,
                "horizon": "15m",
                "asset": code,
                "venue": "us",
                "p_tick": pm.get("orderPriceMinTickSize"),        # needed to build valid orders
                "p_min_qty": pm.get("minimumTradeQty"),
                "k_shard": match.get("exchange_index"),           # Kalshi shard (crypto lives on shard 2)
            })
            paired += 1
        notes.append(f"{code}: {n_us} Polymarket US window(s), {len(kal)} Kalshi window(s), {paired} paired")
    return entries, notes


def main():
    ap = argparse.ArgumentParser(description="Preview which Polymarket US / Kalshi 15-minute windows would be paired right now")
    ap.add_argument("--assets", default="btc,eth,sol,xrp")
    ap.add_argument("--ahead", type=int, default=3)
    a = ap.parse_args()
    entries, notes = discover(time.time(), tuple(a.assets.split(",")), ahead=a.ahead)
    print(f"Paired windows: {len(entries)}")
    for e in sorted(entries, key=lambda e: (e["close_ts"], e["label"])):
        print(f"  {e['label']:<28} ends in {(e['close_ts'] - time.time()) / 60:5.1f} min   Kalshi {e['kalshi_ticker']}   US {e['polymarket_slug']}")
    for n in notes:
        print("  note:", n)


if __name__ == "__main__":
    main()
