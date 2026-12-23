"""
Settle paper trades against the REAL results.

Crypto 'hedged pairs' are only risk-free if Kalshi and Polymarket resolve the same way.
They use different price sources (CF Benchmarks vs Chainlink), so on tiny moves they can
disagree. This script fetches each platform's actual result for every traded window and
recomputes the profit honestly:

    settled P&L = cash - fees + (Kalshi position x Kalshi result) + (Polymarket position x Polymarket result)

    python settle_paper.py                           # newest data/paper_trades_*.csv
    python settle_paper.py data/paper_trades_X.csv

Run it at least a few minutes after the windows have closed. Windows without a published
result yet are listed as 'pending' - just run it again later. Writes <file>_settled.csv.
"""

import csv
import glob
import json
import os
import sys

import requests

KALSHI_MARKET_URL = "https://api.elections.kalshi.com/trade-api/v2/markets/{ticker}"
GAMMA_MARKETS_URL = "https://gamma-api.polymarket.com/markets"
GAMMA_EVENTS_URL = "https://gamma-api.polymarket.com/events"
US_GATEWAY = "https://gateway.polymarket.us"
WINDOW_SECONDS = {"15m": 900, "1h": 3600, "1d": 86400}


def kalshi_result(ticker, session=requests):
    """1 if Kalshi settled YES (price went up), 0 if NO, None if not settled yet."""
    r = session.get(KALSHI_MARKET_URL.format(ticker=ticker), timeout=15)
    r.raise_for_status()
    res = ((r.json().get("market") or {}).get("result") or "").lower()
    return {"yes": 1, "no": 0}.get(res)


def _lst(v):
    if isinstance(v, str):
        try:
            return json.loads(v)
        except json.JSONDecodeError:
            return []
    return v or []


def poly_slug(row):
    """The Polymarket window name, e.g. btc-updown-15m-1793077200 (start of the window).
    Newer paper files store it; older ones are rebuilt from the label and the close time."""
    if row.get("p_slug"):
        return row["p_slug"]
    parts = row["label"].split(" ")            # ["BTC", "15m", "10-27", "05:15Z", "|", "Up"]
    asset, hz = parts[0].lower(), parts[1]
    return f"{asset}-updown-{hz}-{int(float(row['close_ts'])) - WINDOW_SECONDS[hz]}"


def _winner_from_market(m, token):
    toks = [str(t) for t in _lst(m.get("clobTokenIds"))]
    if str(token) not in toks:
        return "skip"
    prices = _lst(m.get("outcomePrices"))
    if not prices or not (m.get("closed") or m.get("umaResolutionStatus") == "resolved"):
        return None
    try:
        p = float(prices[toks.index(str(token))])
    except (ValueError, IndexError):
        return None
    if p >= 0.99:
        return 1
    if p <= 0.01:
        return 0
    return None


def polymarket_result(row, session=requests):
    """1 if this window's Up token won, 0 if it lost, None if not resolved yet.
    Looks the window up by name (events?slug=...): the token-id lookup returns nothing."""
    token = row["p_id"]
    r = session.get(GAMMA_EVENTS_URL, params={"slug": poly_slug(row)}, timeout=15)
    r.raise_for_status()
    data = r.json()
    events = data if isinstance(data, list) else [data]
    for ev in events:
        for m in (ev or {}).get("markets", []) or []:
            res = _winner_from_market(m, token)
            if res != "skip":
                return res
    return None


def polymarket_us_result(row, session=requests):
    """Polymarket US window: 1 if it settled Up, 0 if Down, None if not settled yet.
    Uses the market's own terms: Up when settlementPrice >= priceToBeat (BRTI 60-second averages)."""
    slug = row["p_id"]
    r = session.get(f"{US_GATEWAY}/v1/market/slug/{slug}", timeout=15)
    r.raise_for_status()
    data = r.json()
    m = data.get("market") if isinstance(data.get("market"), dict) else data
    terms = (m or {}).get("assetPriceTerms") or {}
    def val(x):
        try:
            return float((x or {}).get("value") if isinstance(x, dict) else x)
        except (TypeError, ValueError):
            return None
    settle_px, open_px = val(terms.get("settlementPrice")), val(terms.get("priceToBeat"))
    if settle_px is None or open_px is None:
        return None
    return 1 if settle_px >= open_px else 0


def polymarket_auto_result(row, session=requests):
    """Global Polymarket windows have an all-digit token id; Polymarket US windows are identified by a slug."""
    if str(row["p_id"]).isdigit():
        return polymarket_result(row, session)
    return polymarket_us_result(row, session)


def settle(rows, kfn=kalshi_result, pfn=polymarket_auto_result):
    """kfn(ticker) and pfn(row) return 1 / 0 / None (not settled yet)."""
    kc, pc = {}, {}
    out = []
    for r in rows:
        r = dict(r)
        kpos, ppos = float(r.get("kpos") or 0), float(r.get("ppos") or 0)
        if not r.get("k_id") or (kpos == 0 and ppos == 0):
            r.update(k_res="", p_res="", settled_pnl=r.get("pnl", 0), settle_status="nothing_to_settle"
                     if r.get("k_id") else "no_ids")
            out.append(r)
            continue
        try:
            if r["k_id"] not in kc:
                kc[r["k_id"]] = kfn(r["k_id"])
            if r["p_id"] not in pc:
                pc[r["p_id"]] = pfn(r)
        except Exception as e:  # noqa: BLE001
            r.update(k_res="", p_res="", settled_pnl="", settle_status=f"error:{type(e).__name__}")
            out.append(r)
            continue
        kres, pres = kc[r["k_id"]], pc[r["p_id"]]
        if kres is None or pres is None:
            r.update(k_res="" if kres is None else kres, p_res="" if pres is None else pres,
                     settled_pnl="", settle_status="pending")
        else:
            val = float(r["cash"]) - float(r["fees"]) + kpos * kres + ppos * pres
            r.update(k_res=kres, p_res=pres, settled_pnl=round(val, 4),
                     settle_status="mismatch" if kres != pres else "settled")
        out.append(r)
    return out


def report(rows):
    traded = [r for r in rows if r["settle_status"] not in ("no_ids", "nothing_to_settle")]
    done = [r for r in traded if r["settle_status"] in ("settled", "mismatch")]
    pend = [r for r in traded if r["settle_status"] == "pending"]
    mism = [r for r in done if r["settle_status"] == "mismatch"]
    assumed = sum(float(r["pnl"]) for r in done)
    real = sum(float(r["settled_pnl"]) for r in done)
    lines = ["SETTLEMENT CHECK", "=" * 60,
             f"Trades holding a position: {len(traded)}   settled: {len(done)}   still waiting for results: {len(pend)}",
             f"P&L if hedged pairs were risk-free (what paper trading assumed): ${assumed:,.2f}",
             f"P&L using the REAL results:                                      ${real:,.2f}",
             f"Windows where Kalshi and Polymarket resolved DIFFERENTLY: {len(mism)} of {len(done)}"]
    for r in mism[:8]:
        lines.append(f"  {r['label']}: Kalshi {'UP' if int(r['k_res']) else 'DOWN'}, "
                     f"Polymarket {'UP' if int(r['p_res']) else 'DOWN'}  ->  ${float(r['settled_pnl']):,.2f} "
                     f"(assumed ${float(r['pnl']):,.2f})")
    if pend:
        lines.append(f"{len(pend)} trade(s) not settled yet - run this again in a few minutes.")
    return "\n".join(lines)


def main():
    path = sys.argv[1] if len(sys.argv) > 1 else None
    if path is None:
        files = sorted(glob.glob(os.path.join("data", "paper_trades_*.csv")))
        files = [f for f in files if not f.endswith("_settled.csv") and not f.endswith("_tradelog.csv")]
        if not files:
            print("No paper_trades files in data/.")
            return
        path = files[-1]
    rows = list(csv.DictReader(open(path, newline="")))
    if not rows or "k_id" not in rows[0]:
        print("This file has no settlement columns (it isn't from a crypto run).")
        return
    out = settle(rows)
    dest = path.replace(".csv", "_settled.csv")
    with open(dest, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(out[0].keys()))
        w.writeheader()
        w.writerows(out)
    print(report(out))
    print(f"\n(saved to {dest})")
    try:                                   # also write a plain list of the trades that were actually made
        import trade_log
        print()
        trade_log.write(dest, show_last=0)
    except Exception as e:  # noqa: BLE001
        print(f"(could not write the trade list: {type(e).__name__}: {e})")


if __name__ == "__main__":
    main()
