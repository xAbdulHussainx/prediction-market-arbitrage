"""
Central configuration for the arb bot.

MARKET_MAP is the most important thing to get right: each entry pairs one
Kalshi market ticker with the corresponding Polymarket YES token ID, for
events you've manually verified resolve on identical criteria. Garbage in
here means garbage signals out - see the README before adding pairs.
"""

import json
import os

from dotenv import load_dotenv

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

# Load .env HERE, before any os.getenv below. (Loading it later in main.py was a
# bug: this file is imported first, so the key settings were always empty.)
load_dotenv(os.path.join(BASE_DIR, ".env"))

MARKET_MAP_FILE = os.path.join(BASE_DIR, "market_map.json")

KALSHI_WS_URLS = {
    "prod": "wss://external-api-ws.kalshi.com/trade-api/ws/v2",
    "demo": "wss://external-api-ws.demo.kalshi.co/trade-api/ws/v2",
}

POLYMARKET_WS_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"

KALSHI_ENV = os.getenv("KALSHI_ENV", "prod")
KALSHI_KEY_ID = os.getenv("KALSHI_KEY_ID", "").strip().strip('"').strip("'")
KALSHI_PRIVATE_KEY_PATH = os.getenv("KALSHI_PRIVATE_KEY_PATH", "").strip().strip('"').strip("'")
# A relative path in .env is relative to this folder, wherever you run from.
if KALSHI_PRIVATE_KEY_PATH and not os.path.isabs(KALSHI_PRIVATE_KEY_PATH):
    KALSHI_PRIVATE_KEY_PATH = os.path.join(BASE_DIR, KALSHI_PRIVATE_KEY_PATH)

# Fill this in with real, verified pairs before running main.py - either by
# hand for a single pair, or by running discover_markets.py to build
# market_map.json for a whole event (e.g. every match in a tournament).
_PLACEHOLDER_MAP = [
    {
        "label": "EXAMPLE - replace me",
        "kalshi_ticker": "REPLACE-WITH-REAL-TICKER",
        "polymarket_token_id": "REPLACE-WITH-REAL-TOKEN-ID",
    },
]

if os.path.exists(MARKET_MAP_FILE):
    with open(MARKET_MAP_FILE) as f:
        MARKET_MAP = json.load(f)
else:
    MARKET_MAP = _PLACEHOLDER_MAP
