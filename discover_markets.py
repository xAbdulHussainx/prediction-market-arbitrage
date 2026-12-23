"""
Bulk market discovery: instead of hand-typing one Kalshi ticker + one
Polymarket token ID at a time, point this at a whole event (e.g. "US Open
Men's Singles") on each platform and it will:

  1. Pull every market in the Kalshi series
  2. Pull every market in the Polymarket event
  3. Propose best-guess matches by comparing titles
  4. Ask you to confirm/skip each one - nothing gets saved automatically
  5. Append confirmed pairs to market_map.json, which config.py loads

Usage:
    python discover_markets.py <kalshi_series_ticker> <polymarket_event_slug> [more_slugs...]

    You can pass as many Polymarket event slugs as you want in one run -
    e.g. all 4 of this week's live games at once:

    python discover_markets.py KXNFLGAME bills-texans-2026-09-13 \
        falcons-steelers-2026-09-13 cowboys-giants-2026-09-13 \
        rams-titans-2026-09-13

Finding the two identifiers:
  - Kalshi series ticker: browse kalshi.com to the tournament's markets,
    the series ticker is the common prefix shared across its match tickers
    (e.g. all US Open men's matches might share a "KXUSOM" style prefix -
    check the specific event on kalshi.com, or GET
    https://api.elections.kalshi.com/trade-api/v2/series to search by name).
  - Polymarket event slug: the last part of the event's URL on
    polymarket.com, e.g. polymarket.com/event/<this-part>.

This only ever proposes matches - it does not verify that both sides
resolve on identical criteria. Read the actual resolution rules on both
platforms before trusting any pair, same as a manually-added one.
"""

import difflib
import json
import os
import re
import sys

import requests

KALSHI_MARKETS_URL = "https://api.elections.kalshi.com/trade-api/v2/markets"
POLYMARKET_EVENT_URL = "https://gamma-api.polymarket.com/events/slug/{slug}"

MARKET_MAP_FILE = os.path.join(os.path.dirname(__file__), "market_map.json")

STOPWORDS = {
    "will", "win", "wins", "the", "match", "vs", "vs.", "beat", "beats",
    "defeat", "defeats", "to", "a", "final", "semifinal", "quarterfinal",
    "round", "of", "men's", "women's", "singles", "champion", "winner",
}

# Sub-market noise to exclude from Polymarket events - spreads, totals,
# quarter/half lines, and props all live in the same event as the plain
# moneyline question, and we only want the moneyline for this matcher.
NON_MONEYLINE_KEYWORDS = (
    "spread", "total", "1st half", "2nd half", "1h ", "2h ", "1q", "2q",
    "3q", "4q", "quarter", "over ", "under ", "by more than", "by over",
    "passing", "rushing", "receiving", "reception", "touchdown", "interception",
    "sacks", "field goal", "combo",
)

_MONTHS = ["JAN", "FEB", "MAR", "APR", "MAY", "JUN",
           "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"]


def slug_to_kalshi_date_fragment(slug: str):
    """'nfl-was-phi-2026-09-13' -> '26SEP13', matching Kalshi's ticker date
    format, so we can filter out unrelated weeks' games. Returns None if the
    slug doesn't end in a recognizable YYYY-MM-DD date."""
    m = re.search(r"(\d{4})-(\d{2})-(\d{2})$", slug)
    if not m:
        return None
    year, month, day = m.groups()
    try:
        mon = _MONTHS[int(month) - 1]
    except (IndexError, ValueError):
        return None
    return f"{year[-2:]}{mon}{day}"


def is_moneyline_question(question: str) -> bool:
    q = question.lower()
    return not any(kw in q for kw in NON_MONEYLINE_KEYWORDS)


def normalize(title: str) -> str:
    words = re.findall(r"[a-zA-Z']+", title.lower())
    significant = [w for w in words if w not in STOPWORDS]
    return " ".join(sorted(significant))


def fetch_kalshi_markets(series_ticker: str):
    markets = []
    cursor = None
    while True:
        params = {"series_ticker": series_ticker, "status": "open", "limit": 100}
        if cursor:
            params["cursor"] = cursor
        resp = requests.get(KALSHI_MARKETS_URL, params=params, timeout=15)
        resp.raise_for_status()
        data = resp.json()
        markets.extend(data.get("markets", []))
        cursor = data.get("cursor")
        if not cursor:
            break
    return [{"ticker": m["ticker"], "title": m["title"]} for m in markets]


def fetch_polymarket_markets(event_slugs):
    """Accepts a single slug (str) or a list of slugs, and returns the
    combined markets across all of them."""
    if isinstance(event_slugs, str):
        event_slugs = [event_slugs]

    out = []
    for slug in event_slugs:
        resp = requests.get(POLYMARKET_EVENT_URL.format(slug=slug), timeout=15)
        resp.raise_for_status()
        event = resp.json()

        for m in event.get("markets", []):
            question = m.get("question", "")
            if not is_moneyline_question(question):
                continue

            token_ids_raw = m.get("clobTokenIds")
            if not token_ids_raw:
                continue
            token_ids = json.loads(token_ids_raw)
            if not token_ids:
                continue
            out.append({
                "yes_token_id": token_ids[0],  # first ID is always the YES token
                "question": question,
                "event_slug": slug,
            })
    return out


def propose_matches(kalshi_markets, poly_markets):
    proposals = []
    for km in kalshi_markets:
        k_norm = normalize(km["title"])
        best = None
        best_score = 0.0
        for pm in poly_markets:
            p_norm = normalize(pm["question"])
            score = difflib.SequenceMatcher(None, k_norm, p_norm).ratio()
            if score > best_score:
                best_score = score
                best = pm
        proposals.append({
            "kalshi_ticker": km["ticker"],
            "kalshi_title": km["title"],
            "poly_match": best,
            "score": best_score,
        })
    return sorted(proposals, key=lambda p: p["score"], reverse=True)


def load_existing_map():
    if os.path.exists(MARKET_MAP_FILE):
        with open(MARKET_MAP_FILE) as f:
            return json.load(f)
    return []


def save_map(entries):
    with open(MARKET_MAP_FILE, "w") as f:
        json.dump(entries, f, indent=2)


def main():
    if len(sys.argv) < 3:
        print(f"Usage: python {sys.argv[0]} <kalshi_series_ticker> <polymarket_event_slug> [more_slugs...]")
        sys.exit(1)

    series_ticker = sys.argv[1]
    event_slugs = sys.argv[2:]

    print(f"Fetching Kalshi markets for series '{series_ticker}'...")
    kalshi_markets = fetch_kalshi_markets(series_ticker)
    print(f"  found {len(kalshi_markets)} open market(s) in the series")

    date_fragments = {f for f in (slug_to_kalshi_date_fragment(s) for s in event_slugs) if f}
    if date_fragments:
        kalshi_markets = [
            m for m in kalshi_markets
            if any(frag in m["ticker"] for frag in date_fragments)
        ]
        print(f"  narrowed to {len(kalshi_markets)} market(s) matching "
              f"{', '.join(sorted(date_fragments))}")
    else:
        print("  could not parse a date from the event slug(s) - "
              "matching against the FULL open series, which may include "
              "unrelated weeks. Consider using dated slugs.")

    print(f"Fetching Polymarket markets for {len(event_slugs)} event(s)...")
    poly_markets = fetch_polymarket_markets(event_slugs)
    print(f"  found {len(poly_markets)} market(s) total")

    if not kalshi_markets or not poly_markets:
        print("Nothing to match - check the series ticker / event slugs are correct.")
        return

    proposals = propose_matches(kalshi_markets, poly_markets)
    existing = load_existing_map()
    existing_tickers = {e["kalshi_ticker"] for e in existing}

    print("\nReview each proposed match. This is a guess based on title "
          "similarity only - nothing is saved until you confirm, and you "
          "still need to independently check resolution criteria match.\n")

    added = 0
    for p in proposals:
        if p["kalshi_ticker"] in existing_tickers:
            continue  # already in market_map.json

        print("-" * 70)
        print(f"Kalshi:     {p['kalshi_title']}  [{p['kalshi_ticker']}]")
        if p["poly_match"]:
            print(f"Polymarket: {p['poly_match']['question']}  "
                  f"[event: {p['poly_match']['event_slug']}]")
            print(f"Confidence: {p['score']:.0%}")
        else:
            print("Polymarket: no candidate found")
            continue

        answer = input("Add this pair? [y/N/q to quit]: ").strip().lower()
        if answer == "q":
            break
        if answer != "y":
            continue

        label = input("  Label for this pair (e.g. 'Alcaraz vs Djokovic'): ").strip()
        existing.append({
            "label": label or p["kalshi_title"],
            "kalshi_ticker": p["kalshi_ticker"],
            "polymarket_token_id": p["poly_match"]["yes_token_id"],
        })
        added += 1

    if added:
        save_map(existing)
        print(f"\nSaved {added} new pair(s) to {MARKET_MAP_FILE} "
              f"({len(existing)} total).")
    else:
        print("\nNo pairs added.")


if __name__ == "__main__":
    main()
