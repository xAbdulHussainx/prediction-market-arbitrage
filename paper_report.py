"""
Simple P&L report for paper trading.

    python paper_report.py                      # newest data/paper_trades_*.csv
    python paper_report.py data/paper_trades_X.csv
"""

import collections
import csv
import glob
import os
import statistics
import sys
from datetime import datetime


def num(x, d=0.0):
    try:
        return float(x)
    except (TypeError, ValueError):
        return d


def build(path):
    rows = list(csv.DictReader(open(path, newline="")))
    if not rows:
        return "No paper trades in this file yet."
    out = []
    n = len(rows)
    st = collections.Counter(r["status"].split("_open")[0] for r in rows)
    pnl = sum(num(r["pnl"]) for r in rows)
    fees = sum(num(r["fees"]) for r in rows)
    filled = [r for r in rows if r["status"] != "no_fill"]
    wins = [r for r in filled if num(r["pnl"]) > 0]
    t0, t1 = min(num(r["sig_ts"]) for r in rows), max(num(r["sig_ts"]) for r in rows)

    out.append(f"PAPER TRADING REPORT  -  {os.path.basename(path)}")
    out.append("=" * 64)
    out.append(f"Period: {datetime.fromtimestamp(t0):%b %d %H:%M} to {datetime.fromtimestamp(t1):%H:%M}"
               f"   |   mode: {rows[0]['mode']}")
    out.append(f"Signals: {n}    traded (at least one leg filled): {len(filled)}    missed (no fill): {st['no_fill']}")
    out.append("")
    settled_cols = "settled_pnl" in rows[0]
    out.append(f"NET P&L{' (ASSUMED - hedged pairs treated as risk-free)' if settled_cols else ''}:  ${pnl:,.2f}      (fees paid: ${fees:,.2f})")
    if settled_cols:
        done = [r for r in rows if r.get("settle_status") in ("settled", "mismatch")]
        pend = [r for r in rows if r.get("settle_status") == "pending"]
        mism = [r for r in done if r["settle_status"] == "mismatch"]
        real = sum(num(r["settled_pnl"]) for r in done)
        out.append(f"REAL P&L (using each platform's actual result): ${real:,.2f} on {len(done)} trades"
                   f"   |   still pending: {len(pend)}   |   trades in windows where the platforms DISAGREED: {len(mism)}")
    if filled:
        out.append(f"Average per traded signal: ${pnl/len(filled):,.2f}      winners: {len(wins)}/{len(filled)} ({100*len(wins)/len(filled):.0f}%)")
    out.append("")
    out.append("How the signals ended:")
    labels = {"paired": "both legs filled, fully hedged", "paired_partial": "both legs, but sizes differed (leftover closed out)",
              "one_leg_only": "only one leg filled (closed out at a loss/gain)", "no_fill": "nothing filled (price moved first)"}
    for k in ("paired", "paired_partial", "one_leg_only", "no_fill"):
        if st[k]:
            sub = [r for r in rows if r["status"].split("_open")[0] == k]
            out.append(f"  {labels[k]:<52} {st[k]:>4}   P&L ${sum(num(r['pnl']) for r in sub):>9,.2f}")

    by = collections.defaultdict(list)
    for r in rows:
        by[r["sport"]].append(r)
    if len(by) > 1 or "unknown" not in by:
        out.append("")
        out.append("By sport:")
        for sp, rs in sorted(by.items()):
            out.append(f"  {sp:<10} signals {len(rs):>4}   P&L ${sum(num(r['pnl']) for r in rs):>9,.2f}")

    delays = collections.defaultdict(list)
    for r in rows:
        delays[r["poly_delay_s"]].append(r)
    out.append("")
    out.append("By Polymarket order delay (seconds):")
    for d, rs in sorted(delays.items()):
        fl = [r for r in rs if r["status"] != "no_fill"]
        pr = [r for r in rs if r["status"].startswith("paired")]
        out.append(f"  {d:>4}s   signals {len(rs):>4}   hedged pairs {len(pr):>3}   P&L ${sum(num(r['pnl']) for r in rs):>9,.2f}")

    pairs = [r for r in rows if r["status"].startswith("paired") and num(r["matched_qty"]) > 0]
    if pairs:
        exp = statistics.mean(num(r["sig_net_edge"]) for r in pairs) * 100
        real = statistics.mean(num(r["pnl"]) / num(r["matched_qty"]) for r in pairs) * 100
        out.append("")
        out.append(f"Hedged pairs: expected edge {exp:.2f} cents/contract after fees, realized {real:.2f}")

    out.append("")
    out.append("Best and worst trades:")
    seen = set()
    for r in sorted(rows, key=lambda r: num(r["pnl"]), reverse=True)[:3] + sorted(rows, key=lambda r: num(r["pnl"]))[:3]:
        if r["trade_id"] in seen:
            continue
        seen.add(r["trade_id"])
        out.append(f"  {datetime.fromtimestamp(num(r['sig_ts'])):%H:%M:%S}  ${num(r['pnl']):>8.2f}  {r['status']:<14} {r['label'][:48]}")

    hours = collections.defaultdict(float)
    for r in rows:
        hours[datetime.fromtimestamp(num(r["sig_ts"])).strftime("%H:00")] += num(r["pnl"])
    if len(hours) > 1:
        out.append("")
        out.append("P&L by hour:")
        for h, v in sorted(hours.items()):
            out.append(f"  {h}  ${v:>9,.2f}")
    out.append("")
    out.append("Paper results ignore competition from other traders and real-world order failures,")
    out.append("so treat them as a best case.")
    return "\n".join(out)


def main():
    if len(sys.argv) > 1:
        path = sys.argv[1]
    else:
        files = [f for f in sorted(glob.glob(os.path.join("data", "paper_trades_*.csv"))) if not f.endswith("_tradelog.csv")]
        if not files:
            print("No paper_trades files in data/. Run main.py (or replay_paper.py --out) first.")
            return
        settled = [f for f in files if f.endswith("_settled.csv")]
        path = settled[-1] if settled and (not [f for f in files if not f.endswith("_settled.csv")]
                                           or settled[-1].replace("_settled.csv", ".csv") == [f for f in files if not f.endswith("_settled.csv")][-1]) else files[-1]
    print(build(path))


if __name__ == "__main__":
    main()
