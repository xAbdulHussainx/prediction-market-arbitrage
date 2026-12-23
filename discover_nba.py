"""
Automatic NBA pairing - same idea as discover_tennis.py, for team sports.

  1. Pulls every open Kalshi NBA game-winner market (series KXNBAGAME). Each game
     is two markets, one per team; the team code is the end of the ticker
     (e.g. KXNBAGAME-26OCT26BOSDET-BOS).
  2. Pulls Polymarket's open NBA events and picks out the plain moneyline market
     (not spreads, totals, halves or quarters).
  3. Pairs games when BOTH teams match (accent- and order-insensitive) and the
     date is within a day. Anything unclear goes to nba_review.json, never guessed.
  4. Maps each team to the Polymarket token whose OUTCOME NAME is that team, and
     records the market's secondsDelay so the paper trader knows how long a
     Polymarket order would wait.

Usage:
    python discover_nba.py --dry-run      # preview
    python discover_nba.py                # merge into market_map.json (keeps tennis)
    python discover_nba.py --days 1       # today + tomorrow only (default)
"""

import argparse
import json
import os
import re
import sys
from datetime import date, timedelta

from discover_tennis import (
    GAMMA_EVENTS_URL, GAMMA_TAG_URL, MARKET_MAP_FILE, _get_json, _json_list,
    _paginate_events, _SLUG_DATE, fetch_kalshi_markets, fold, kalshi_event_date,
    load_map,
)

REVIEW_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "nba_review.json")
KALSHI_SERIES = ["KXNBAGAME"]

TEAMS = {
    "ATL": ("Hawks", ["atlanta hawks", "hawks"]),
    "BOS": ("Celtics", ["boston celtics", "celtics"]),
    "BKN": ("Nets", ["brooklyn nets", "nets"]),
    "CHA": ("Hornets", ["charlotte hornets", "hornets"]),
    "CHI": ("Bulls", ["chicago bulls", "bulls"]),
    "CLE": ("Cavaliers", ["cleveland cavaliers", "cavaliers", "cavs"]),
    "DAL": ("Mavericks", ["dallas mavericks", "mavericks", "mavs"]),
    "DEN": ("Nuggets", ["denver nuggets", "nuggets"]),
    "DET": ("Pistons", ["detroit pistons", "pistons"]),
    "GSW": ("Warriors", ["golden state warriors", "warriors", "golden state"]),
    "HOU": ("Rockets", ["houston rockets", "rockets"]),
    "IND": ("Pacers", ["indiana pacers", "pacers"]),
    "LAC": ("Clippers", ["los angeles clippers", "la clippers", "clippers"]),
    "LAL": ("Lakers", ["los angeles lakers", "la lakers", "lakers"]),
    "MEM": ("Grizzlies", ["memphis grizzlies", "grizzlies"]),
    "MIA": ("Heat", ["miami heat", "heat"]),
    "MIL": ("Bucks", ["milwaukee bucks", "bucks"]),
    "MIN": ("Timberwolves", ["minnesota timberwolves", "timberwolves", "wolves"]),
    "NOP": ("Pelicans", ["new orleans pelicans", "pelicans"]),
    "NYK": ("Knicks", ["new york knicks", "knicks"]),
    "OKC": ("Thunder", ["oklahoma city thunder", "thunder"]),
    "ORL": ("Magic", ["orlando magic", "magic"]),
    "PHI": ("76ers", ["philadelphia 76ers", "76ers", "sixers"]),
    "PHX": ("Suns", ["phoenix suns", "suns"]),
    "POR": ("Trail Blazers", ["portland trail blazers", "trail blazers", "blazers"]),
    "SAC": ("Kings", ["sacramento kings", "kings"]),
    "SAS": ("Spurs", ["san antonio spurs", "spurs"]),
    "TOR": ("Raptors", ["toronto raptors", "raptors"]),
    "UTA": ("Jazz", ["utah jazz", "jazz"]),
    "WAS": ("Wizards", ["washington wizards", "wizards"]),
}
CODE_ALIASES = {"GS": "GSW", "SA": "SAS", "NO": "NOP", "NY": "NYK", "PHO": "PHX",
                "BRK": "BKN", "CHO": "CHA", "WSH": "WAS", "UTH": "UTA"}

_ALIAS_RES = [(code, re.compile(r"\b" + re.escape(fold(a)) + r"\b"))
              for code, (_, aliases) in TEAMS.items() for a in aliases]

# Moneyline-only: halves, quarters, spreads, totals and props live in the same event.
NON_ML_RE = re.compile(
    r"\b(spread|total|totals|o/u|over|under|1h|2h|1q|2q|3q|4q|half|quarter|first|second|"
    r"points|rebounds|assists|margin)\b", re.I)


def team_from_text(text):
    """Return the team code a piece of text refers to, or None if none/ambiguous."""
    f = fold(text or "")
    hits = {code for code, rx in _ALIAS_RES if rx.search(f)}
    return hits.pop() if len(hits) == 1 else None


def code_from_ticker(ticker):
    code = ticker.rsplit("-", 1)[-1].upper()
    code = CODE_ALIASES.get(code, code)
    return code if code in TEAMS else None


# ------------------------------------------------------------------ Kalshi side
def build_kalshi_games(markets):
    grouped = {}
    for m in markets:
        et = m.get("event_ticker")
        if et:
            grouped.setdefault(et, []).append(m)
    games = []
    for et, ms in grouped.items():
        if len(ms) != 2:
            continue
        d = kalshi_event_date(et)
        codes = [code_from_ticker(m["ticker"]) for m in ms]
        if d is None or None in codes or codes[0] == codes[1]:
            continue
        suffix = et.split("-", 1)[-1][7:]            # after 'YYMMMDD': AWAY+HOME codes
        order = sorted(zip(codes, ms), key=lambda cm: suffix.find(cm[0]) if suffix.find(cm[0]) >= 0 else 99)
        games.append({"event_ticker": et, "date": d, "teams": [
            {"code": c, "ticker": m["ticker"]} for c, m in order]})
    return games


# -------------------------------------------------------------- Polymarket side
def fetch_polymarket_nba_events():
    base = {"closed": "false", "active": "true"}
    events = _paginate_events(dict(base, tag_slug="nba"))
    if not events:
        tag = _get_json(GAMMA_TAG_URL.format(slug="nba"))
        tag_id = tag.get("id") if isinstance(tag, dict) else None
        if tag_id:
            events = _paginate_events(dict(base, tag_id=tag_id))
    return events


def pick_moneyline(event):
    """(outcomes, tokens, delay) of the one plain moneyline market, or None."""
    cands = []
    for m in event.get("markets", []):
        outcomes = _json_list(m.get("outcomes"))
        tokens = _json_list(m.get("clobTokenIds"))
        if len(outcomes) != 2 or len(tokens) != 2:
            continue
        if {str(o).lower() for o in outcomes} & {"yes", "no", "over", "under"}:
            continue
        smt = (m.get("sportsMarketType") or "").lower()
        if smt and smt != "moneyline":
            continue
        if NON_ML_RE.search(m.get("question") or "") and not smt:
            continue
        if m.get("closed") or m.get("active") is False:
            continue
        codes = [team_from_text(str(o)) for o in outcomes]
        if None in codes or codes[0] == codes[1]:
            continue
        cands.append((outcomes, tokens, m.get("secondsDelay"), codes))
    return cands[0] if len(cands) == 1 else None


def build_poly_games(raw_events):
    games = []
    for ev in raw_events:
        slug = ev.get("slug") or ""
        if slug.endswith("-more-markets"):
            continue
        m = _SLUG_DATE.search(slug)
        if not m:
            continue
        try:
            d = date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
        except ValueError:
            continue
        picked = pick_moneyline(ev)
        if not picked:
            continue
        outcomes, tokens, delay, codes = picked
        games.append({"slug": slug, "date": d, "delay": delay, "teams": [
            {"code": codes[i], "token": str(tokens[i]), "name": str(outcomes[i])} for i in range(2)]})
    return games


# ---------------------------------------------------------------------- pairing
def pair_games(kalshi_games, poly_games):
    accepted, review, unmatched = [], [], []
    for kg in kalshi_games:
        want = {t["code"] for t in kg["teams"]}
        cands = [pg for pg in poly_games
                 if {t["code"] for t in pg["teams"]} == want and abs((pg["date"] - kg["date"]).days) <= 1]
        if not cands:
            unmatched.append(kg)
        elif len(cands) == 1:
            accepted.append((kg, cands[0]))
        else:
            review.append({"kg": kg, "cands": cands, "reason": "several Polymarket events for this game"})
    # one Polymarket event can only belong to one Kalshi game
    claims = {}
    for kg, pg in accepted:
        claims.setdefault(pg["slug"], []).append((kg, pg))
    final = []
    for slug, group in claims.items():
        if len(group) == 1:
            final.append(group[0])
        else:
            for kg, pg in group:
                review.append({"kg": kg, "cands": [pg], "reason": f"several Kalshi games claim {slug}"})
    return final, review, unmatched


def entries_for(kg, pg):
    nick = {t["code"]: TEAMS[t["code"]][0] for t in kg["teams"]}
    a, b = kg["teams"]
    title = f"{nick[a['code']]} vs {nick[b['code']]}"
    tok = {t["code"]: t["token"] for t in pg["teams"]}
    return [{
        "label": f"{title} | {nick[t['code']]}",
        "match_id": kg["event_ticker"],
        "player": nick[t["code"]],
        "kalshi_ticker": t["ticker"],
        "polymarket_token_id": tok[t["code"]],
        "polymarket_slug": pg["slug"],
        "sport": "nba",
        "poly_delay_s": pg.get("delay"),
        "match_score": 1.0,
    } for t in kg["teams"]]


def main():
    ap = argparse.ArgumentParser(description="Auto-pair Kalshi and Polymarket NBA games")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--replace", action="store_true", help="rebuild market_map.json (drops tennis entries!)")
    ap.add_argument("--days", type=int, default=1, help="only games within this many days from today")
    args = ap.parse_args()

    print("Fetching Kalshi NBA markets...")
    kg = build_kalshi_games(fetch_kalshi_markets(KALSHI_SERIES))
    horizon = date.today() + timedelta(days=args.days)
    kg = [g for g in kg if date.today() - timedelta(days=1) <= g["date"] <= horizon]
    print(f"  {len(kg)} games in the next {args.days} day(s)")

    print("Fetching Polymarket NBA events...")
    pg = build_poly_games(fetch_polymarket_nba_events())
    print(f"  {len(pg)} usable moneyline markets")

    if not kg or not pg:
        print("Nothing to pair - one side returned no games (off day, or listing not up yet).")
        return
    accepted, review, unmatched = pair_games(kg, pg)
    print(f"\nPaired: {len(accepted)}   Needs review: {len(review)}   No Polymarket counterpart: {len(unmatched)}")
    for g, p in sorted(accepted, key=lambda x: x[0]["date"]):
        names = " vs ".join(TEAMS[t["code"]][0] for t in g["teams"])
        print(f"  {g['date']}  {names:<28} secondsDelay={p.get('delay')}  <-> {p['slug']}")
    if args.dry_run:
        print("\nDry run - nothing written.")
        return

    new = [e for g, p in accepted for e in entries_for(g, p)]
    existing = [] if args.replace else load_map()
    by_ticker = {e["kalshi_ticker"]: e for e in existing}
    for e in new:
        by_ticker[e["kalshi_ticker"]] = e
    with open(MARKET_MAP_FILE, "w") as f:
        json.dump(list(by_ticker.values()), f, indent=2)
    print(f"\nWrote {len(new)} team entries ({len(accepted)} games) -> {MARKET_MAP_FILE} "
          f"(map now holds {len(by_ticker)} entries)")
    if review:
        with open(REVIEW_FILE, "w") as f:
            json.dump([{"kalshi_event": r["kg"]["event_ticker"], "reason": r["reason"],
                        "polymarket": [c["slug"] for c in r["cands"]]} for r in review], f, indent=2)
        print(f"{len(review)} unclear games saved to {REVIEW_FILE}; none were added.")


if __name__ == "__main__":
    main()
