"""
Automatic tennis market pairing - no manual ticker/slug entry.

What it does:
  1. Pulls every open ATP/WTA (and challenger) singles match market from Kalshi
     (each match = 2 markets, one per player: "<Player> wins").
  2. Pulls every open tennis event from Polymarket's public Gamma API and
     picks out the plain match-winner (moneyline) market from each one.
  3. Pairs matches by player names (accent-insensitive, order-insensitive)
     and date (+/- 1 day, because matches often start after midnight UTC).
  4. Maps each player to the Polymarket token whose OUTCOME NAME matches that
     player, so Kalshi "Sabalenka wins" is always paired with Polymarket's
     Sabalenka token and never the opponent's.
  5. Writes confident pairs to market_map.json. Anything ambiguous goes to
     tennis_review.json instead - this script never guesses.

Usage:
    python discover_tennis.py                 # pair everything confident
    python discover_tennis.py --dry-run       # show what it would do, write nothing
    python discover_tennis.py --limit 20      # only the 20 soonest matches
    python discover_tennis.py --replace       # rebuild market_map.json from scratch
    python discover_tennis.py --include-itf   # also pull ITF (lower-tier) matches
"""

import argparse
import difflib
import json
import os
import re
import sys
import time
import unicodedata
from datetime import date

import requests

KALSHI_MARKETS_URL = "https://api.elections.kalshi.com/trade-api/v2/markets"
GAMMA_EVENTS_URL = "https://gamma-api.polymarket.com/events"
GAMMA_TAG_URL = "https://gamma-api.polymarket.com/tags/slug/{slug}"

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
MARKET_MAP_FILE = os.path.join(BASE_DIR, "market_map.json")
REVIEW_FILE = os.path.join(BASE_DIR, "tennis_review.json")

# Singles match-winner series only (doubles, set/game markets, table tennis,
# Davis Cup and exhibitions live in other series and are deliberately skipped).
KALSHI_SERIES = [
    "KXATPMATCH",
    "KXWTAMATCH",
    "KXATPCHALLENGERMATCH",
    "KXWTACHALLENGERMATCH",
]
ITF_SERIES = ["KXITFMATCH", "KXITFWMATCH"]

ACCEPT_SCORE = 0.90        # both players must score at least this to auto-accept
REVIEW_SCORE = 0.70        # between this and ACCEPT_SCORE -> manual review file
AMBIGUITY_GAP = 0.05       # best must beat the runner-up by this much
DATE_TOLERANCE_DAYS = 1

_MONTHS = {m: i + 1 for i, m in enumerate(
    ["JAN", "FEB", "MAR", "APR", "MAY", "JUN",
     "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"])}
_TICKER_DATE = re.compile(r"-(\d{2})([A-Z]{3})(\d{2})")
_SLUG_DATE = re.compile(r"(\d{4})-(\d{2})-(\d{2})$")

# Polymarket puts set winners, game totals, handicaps etc. in the same event
# as the match winner. Their outcomes can also be player names, so we have to
# filter on the question text.
NON_MONEYLINE_RE = re.compile(
    r"\b(set|sets|games?|total|spread|handicap|o/u|over|under|tiebreak|aces)\b",
    re.I,
)


# --------------------------------------------------------------------------
# HTTP
# --------------------------------------------------------------------------

def _get_json(url, params=None, retries=6):
    """GET with exponential back-off on HTTP 429 (Kalshi rate-limits bursts)."""
    delay = 1.0
    for _ in range(retries):
        resp = requests.get(url, params=params, timeout=20)
        if resp.status_code == 429:
            time.sleep(delay)
            delay = min(delay * 2, 30)
            continue
        resp.raise_for_status()
        return resp.json()
    raise RuntimeError(f"Rate-limited too many times fetching {url}")


# --------------------------------------------------------------------------
# Kalshi side
# --------------------------------------------------------------------------

def fetch_kalshi_markets(series_tickers, pause_s=0.25):
    out = []
    for series in series_tickers:
        cursor = None
        while True:
            params = {"series_ticker": series, "status": "open", "limit": 200}
            if cursor:
                params["cursor"] = cursor
            data = _get_json(KALSHI_MARKETS_URL, params)
            out.extend(data.get("markets", []))
            cursor = data.get("cursor")
            if not cursor:
                break
        time.sleep(pause_s)
    return out


def kalshi_event_date(event_ticker):
    """'KXATPMATCH-26SEP28BORDJO' -> date(2026, 9, 28)."""
    m = _TICKER_DATE.search(event_ticker)
    if not m:
        return None
    yy, mon, dd = m.groups()
    if mon not in _MONTHS:
        return None
    try:
        return date(2000 + int(yy), _MONTHS[mon], int(dd))
    except ValueError:
        return None


def kalshi_player_name(market):
    name = (market.get("yes_sub_title") or market.get("title") or "").strip()
    name = re.sub(r"^will\s+", "", name, flags=re.I)
    name = re.sub(r"\s+(wins?|to win)\b.*$", "", name, flags=re.I)
    return name.strip()


def build_kalshi_events(markets):
    """Group per-player markets into head-to-head events."""
    grouped = {}
    for m in markets:
        et = m.get("event_ticker")
        if et:
            grouped.setdefault(et, []).append(m)

    events = []
    for et, ms in grouped.items():
        if len(ms) != 2:
            continue  # not a clean head-to-head
        d = kalshi_event_date(et)
        if d is None:
            continue
        players = [{"name": kalshi_player_name(m), "ticker": m["ticker"]} for m in ms]
        if any(not p["name"] for p in players):
            continue
        events.append({"event_ticker": et, "date": d, "players": players})
    return events


# --------------------------------------------------------------------------
# Polymarket side
# --------------------------------------------------------------------------

def _paginate_events(params, page_size=100, max_pages=40):
    events, offset = [], 0
    for _ in range(max_pages):
        page = _get_json(GAMMA_EVENTS_URL, dict(params, limit=page_size, offset=offset))
        if not page:
            break
        events.extend(page)
        if len(page) < page_size:
            break
        offset += page_size
    return events


def fetch_polymarket_tennis_events():
    base = {"closed": "false", "active": "true"}
    events = _paginate_events(dict(base, tag_slug="tennis"))
    if not events:
        # Fall back to resolving the tag's numeric ID first.
        tag = _get_json(GAMMA_TAG_URL.format(slug="tennis"))
        tag_id = tag.get("id") if isinstance(tag, dict) else None
        if tag_id:
            events = _paginate_events(dict(base, tag_id=tag_id))
    return events


def _json_list(value):
    if isinstance(value, str):
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return []
    return value or []


def pick_moneyline_market(event):
    """Return (outcomes, tokens, secondsDelay) for the single plain match-winner
    market in an event, or None if there isn't exactly one."""
    candidates = []
    for m in event.get("markets", []):
        outcomes = _json_list(m.get("outcomes"))
        tokens = _json_list(m.get("clobTokenIds"))
        if len(outcomes) != 2 or len(tokens) != 2:
            continue
        if {str(o).lower() for o in outcomes} & {"yes", "no", "over", "under"}:
            continue
        if any("/" in str(o) for o in outcomes):
            continue  # doubles pairs are written "A/B"
        smt = (m.get("sportsMarketType") or "").lower()
        if smt and smt != "moneyline":
            continue
        if NON_MONEYLINE_RE.search(m.get("question") or ""):
            continue
        if m.get("closed") or m.get("active") is False:
            continue
        candidates.append((outcomes, tokens, m.get("secondsDelay")))
    return candidates[0] if len(candidates) == 1 else None


def build_poly_events(raw_events):
    events = []
    for ev in raw_events:
        slug = ev.get("slug") or ""
        title = ev.get("title") or ""
        if "doubles" in slug.lower() or "doubles" in title.lower():
            continue
        if slug.endswith("-more-markets"):
            continue
        m = _SLUG_DATE.search(slug)
        if not m:
            continue
        try:
            d = date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
        except ValueError:
            continue
        picked = pick_moneyline_market(ev)
        if not picked:
            continue
        outcomes, tokens, delay = picked
        events.append({
            "slug": slug,
            "date": d,
            "delay": delay,
            "players": [{"name": str(outcomes[i]), "token": str(tokens[i])} for i in range(2)],
        })
    return events


# --------------------------------------------------------------------------
# Matching
# --------------------------------------------------------------------------

def fold(s):
    s = unicodedata.normalize("NFKD", s)
    s = "".join(c for c in s if not unicodedata.combining(c))
    return re.sub(r"[^a-z\s]", " ", s.lower()).strip()


def name_score(a, b):
    """0..1 similarity between two player names. Accent-insensitive; treats a
    shared surname with the same first initial as a near-certain match, and a
    shared surname with a DIFFERENT first initial (e.g. Alexander vs Mischa
    Zverev) as a weak one."""
    ta, tb = fold(a).split(), fold(b).split()
    if not ta or not tb:
        return 0.0
    full = difflib.SequenceMatcher(None, " ".join(ta), " ".join(tb)).ratio()

    rule = 0.0
    if ta[-1] == tb[-1]:
        if len(ta) == 1 or len(tb) == 1 or ta[0][0] == tb[0][0]:
            rule = 0.97
        else:
            rule = 0.55
    return max(rule, full * 0.98)


def score_event_pair(ke, pe):
    k1, k2 = ke["players"]
    p1, p2 = pe["players"]
    straight = min(name_score(k1["name"], p1["name"]), name_score(k2["name"], p2["name"]))
    crossed = min(name_score(k1["name"], p2["name"]), name_score(k2["name"], p1["name"]))
    if straight >= crossed:
        return straight, [(k1, p1), (k2, p2)]
    return crossed, [(k1, p2), (k2, p1)]


def pair_events(kalshi_events, poly_events):
    accepted, review, unmatched = [], [], []
    tentative = []

    for ke in kalshi_events:
        scored = []
        for pe in poly_events:
            if abs((ke["date"] - pe["date"]).days) > DATE_TOLERANCE_DAYS:
                continue
            score, assign = score_event_pair(ke, pe)
            if score >= REVIEW_SCORE:
                scored.append((score, pe, assign))
        scored.sort(key=lambda x: x[0], reverse=True)

        if not scored:
            unmatched.append(ke)
            continue

        best = scored[0]
        runner_up = scored[1][0] if len(scored) > 1 else 0.0
        if best[0] >= ACCEPT_SCORE and (best[0] - runner_up) >= AMBIGUITY_GAP:
            tentative.append((ke, best))
        else:
            reason = "ambiguous: two close candidates" if best[0] >= ACCEPT_SCORE \
                else "low name-match confidence"
            review.append({"ke": ke, "candidates": scored[:3], "reason": reason})

    # One-to-one check: a Polymarket event claimed by two Kalshi events is
    # suspicious, so demote every claimant to review rather than pick one.
    claims = {}
    for ke, best in tentative:
        claims.setdefault(best[1]["slug"], []).append((ke, best))
    for slug, group in claims.items():
        if len(group) == 1:
            accepted.append(group[0])
        else:
            for ke, best in group:
                review.append({"ke": ke, "candidates": [best],
                               "reason": f"multiple Kalshi matches claim {slug}"})
    return accepted, review, unmatched


def entries_for(ke, best):
    score, pe, assign = best
    k1, k2 = ke["players"]
    title = f"{k1['name']} vs {k2['name']}"
    return [{
        "label": f"{title} | {kp['name']}",
        "match_id": ke["event_ticker"],
        "player": kp["name"],
        "kalshi_ticker": kp["ticker"],
        "polymarket_token_id": pp["token"],
        "polymarket_slug": pe["slug"],
        "sport": "tennis",
        "poly_delay_s": pe.get("delay"),
        "match_score": round(score, 3),
    } for kp, pp in assign]


# --------------------------------------------------------------------------
# Output
# --------------------------------------------------------------------------

def load_map():
    if os.path.exists(MARKET_MAP_FILE):
        with open(MARKET_MAP_FILE) as f:
            return json.load(f)
    return []


def write_review(review):
    out = []
    for r in review:
        ke = r["ke"]
        out.append({
            "kalshi_event": ke["event_ticker"],
            "kalshi_players": [p["name"] for p in ke["players"]],
            "reason": r["reason"],
            "candidates": [{
                "score": round(s, 3),
                "polymarket_slug": pe["slug"],
                "polymarket_players": [p["name"] for p in pe["players"]],
            } for s, pe, _ in r["candidates"]],
        })
    with open(REVIEW_FILE, "w") as f:
        json.dump(out, f, indent=2)


def main():
    ap = argparse.ArgumentParser(description="Auto-pair Kalshi and Polymarket tennis markets")
    ap.add_argument("--dry-run", action="store_true", help="print results, write nothing")
    ap.add_argument("--replace", action="store_true", help="rebuild market_map.json instead of merging")
    ap.add_argument("--limit", type=int, default=0, help="only keep the N soonest matches")
    ap.add_argument("--include-itf", action="store_true", help="also pull ITF matches")
    args = ap.parse_args()

    series = KALSHI_SERIES + (ITF_SERIES if args.include_itf else [])
    print(f"Fetching Kalshi tennis markets ({', '.join(series)})...")
    kalshi_events = build_kalshi_events(fetch_kalshi_markets(series))
    print(f"  {len(kalshi_events)} head-to-head matches")

    print("Fetching Polymarket tennis events...")
    poly_events = build_poly_events(fetch_polymarket_tennis_events())
    print(f"  {len(poly_events)} usable match-winner markets")

    if not kalshi_events or not poly_events:
        print("Nothing to pair - one side returned no matches. Check your connection "
              "and whether tennis is currently in season.")
        return

    accepted, review, unmatched = pair_events(kalshi_events, poly_events)
    accepted.sort(key=lambda x: (x[0]["date"], x[0]["event_ticker"]))
    if args.limit:
        accepted = accepted[:args.limit]

    print(f"\nPaired confidently: {len(accepted)}   "
          f"Needs review: {len(review)}   "
          f"No Polymarket counterpart: {len(unmatched)}")

    for ke, best in accepted[:15]:
        score, pe, _ = best
        names = " vs ".join(p["name"] for p in ke["players"])
        print(f"  {ke['date']}  {names:<40} [{score:.0%}]  <-> {pe['slug']}")
    if len(accepted) > 15:
        print(f"  ... and {len(accepted) - 15} more")

    if args.dry_run:
        print("\nDry run - nothing written.")
        return

    new_entries = [e for ke, best in accepted for e in entries_for(ke, best)]
    existing = [] if args.replace else load_map()
    by_ticker = {e["kalshi_ticker"]: e for e in existing}
    for e in new_entries:
        by_ticker[e["kalshi_ticker"]] = e
    with open(MARKET_MAP_FILE, "w") as f:
        json.dump(list(by_ticker.values()), f, indent=2)
    print(f"\nWrote {len(new_entries)} player entries ({len(accepted)} matches) -> "
          f"{MARKET_MAP_FILE}  (map now holds {len(by_ticker)} entries)")

    if review:
        write_review(review)
        print(f"{len(review)} ambiguous matches saved to {REVIEW_FILE} for you to look at - "
              "none of them were added to the map.")


if __name__ == "__main__":
    main()
