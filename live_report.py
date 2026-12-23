"""
Summarise a LIVE run (data/live_trades_*.csv and live_orders_*.csv).

    python live_report.py                       # newest live run
    python live_report.py data/live_trades_us_<stamp>.csv

Shows how many trades completed, how often the first leg filled, hedge and unwind results, the real P&L the bot
locked in, how long each step took, and every order the exchanges refused.
"""

import csv
import glob
import os
import statistics
import sys
from collections import Counter


def _f(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def _q(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(round(p * (len(xs) - 1))))]


def build(trades_path):
    rows = list(csv.DictReader(open(trades_path, newline="")))
    orders_path = trades_path.replace("live_trades_", "live_orders_")
    orders = list(csv.DictReader(open(orders_path, newline=""))) if os.path.exists(orders_path) else []
    out = [f"LIVE RUN REPORT  -  {os.path.basename(trades_path)}", "=" * 64]
    if not rows:
        return "\n".join(out + ["(no trades were attempted yet)"])
    st = Counter(r["status"] for r in rows)
    out.append(f"Trades attempted: {len(rows)}   |   by outcome: {dict(st)}")
    filled = [r for r in rows if _f(r["pm_filled"]) and _f(r["pm_filled"]) > 0]
    out.append(f"First leg (Polymarket) filled: {len(filled)} of {len(rows)} ({100 * len(filled) / len(rows):.0f}%)")
    done = [r for r in rows if r["locked_pnl"] != ""]
    pnl = [_f(r["locked_pnl"]) for r in done]
    if done:
        out.append(f"Completed trades: {len(done)}   locked P&L (after fees, from the fills) ${sum(pnl):+.2f}   winners {sum(1 for x in pnl if x > 0)}   average ${sum(pnl) / len(pnl):+.3f}")
        out.append(f"  contracts hedged: {sum(_f(r['hedge_filled']) or 0 for r in done):.0f}   unwound on worse prices: {sum(1 for r in done if r['status'] == 'hedged_with_unwind')} trades")
    bad = [r for r in rows if r["status"] in ("UNHEDGED", "UNKNOWN", "INTERNAL_ERROR")]
    if bad:
        out.append(f"\n!!! {len(bad)} trade(s) need your attention (positions may be open):")
        for r in bad[:5]:
            out.append(f"  #{r['trade_id']} {r['label']} {r['status']}: net position {r['net_position']} | {r['notes'][:120]}")
    lat = []
    for name, col in (("signal -> first order sent", "signal_to_first_order_ms"), ("Polymarket order round trip", "pm_ms"), ("Kalshi hedge round trip", "hedge_ms")):
        v = [_f(r[col]) for r in rows if _f(r[col]) is not None and r[col] != ""]
        if v:
            lat.append(f"  {name:<30} median {statistics.median(v):6.0f} ms | 90th {_q(v, .9):6.0f} ms | worst {max(v):6.0f} ms (n={len(v)})")
    if lat:
        out.append("\nTIMING"); out += lat
    if orders:
        by = Counter((o["exchange"], o["http_status"]) for o in orders)
        out.append(f"\nORDER CALLS: {dict(by)}")
        slow = [o for o in orders if _f(o["ms"]) is not None and _f(o["ms"]) > 1500]
        if slow:
            out.append(f"  orders that took longer than 1.5 s: {len(slow)} of {len(orders)}  (these are the ones to look at: see the 'summary' column for what the exchange said)")
        cancelled = [o for o in orders if o["step"] in ("cancel order",)]
        if cancelled:
            out.append(f"  orders the bot had to cancel itself because their reply never showed them finishing: {len(cancelled)}")
        refused = [o for o in orders if o["http_status"] not in ("200", "201")]
        for o in refused[:5]:
            out.append(f"  refused/failed ({o['exchange']} {o['http_status']}): {o['response'][:160]}")
    out.append("\nEvery request and reply is in " + os.path.basename(orders_path) + ". Hedged pairs settle automatically when their windows close.")
    return "\n".join(out)


def main():
    path = sys.argv[1] if len(sys.argv) > 1 else None
    if path is None:
        files = sorted(glob.glob(os.path.join("data", "live_trades_*.csv")))
        if not files:
            print("No live_trades files in data/.")
            return
        path = files[-1]
    print(build(path))


if __name__ == "__main__":
    main()
