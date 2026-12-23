"""
Replay a recording through the paper trader - results in seconds, no waiting.

    python replay_paper.py data/ticks_X.csv                 # default settings
    python replay_paper.py data/ticks_X.csv --sweep         # compare delays x modes
    python replay_paper.py data/ticks_X.csv --poly-delay 0  # what if Polymarket had NO delay
    python replay_paper.py data/ticks_X.csv --poly-fee 0    # what if Polymarket charges no fee

Uses the real-time Kalshi book rows ('kalshi_book') and Polymarket rows, with
each row's arrival time (recv_ts) as the clock - i.e. only what you could have
known at that moment.
"""

import argparse
import csv
import os
import re
import sys
from datetime import datetime, timezone
from dataclasses import replace

from paper import PaperConfig, PaperTrader
from signals import canonical_labels, match_key


def load_meta():
    """Sport / delay per label from market_map.json if it exists."""
    import json
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "market_map.json")
    meta = {}
    if os.path.exists(path):
        for e in json.load(open(path)):
            meta[e["label"]] = {"sport": e.get("sport", "tennis"), "poly_delay_s": e.get("poly_delay_s")}
    return meta


CRYPTO_RE = re.compile(r"^[A-Z]+ (15m|1h|1d) (\d\d)-(\d\d) (\d\d):(\d\d)Z \| Up$")


def crypto_meta(labels, year=None):
    """Crypto windows are recognised from their labels, e.g. 'BTC 15m 10-27 07:00Z | Up'."""
    year = year or datetime.now(timezone.utc).year
    out = {}
    for l in labels:
        m = CRYPTO_RE.match(l)
        if m:
            mo, d, h, mi = (int(x) for x in m.groups()[1:])
            out[l] = {"sport": "crypto", "poly_delay_s": 0.25, "fee_kind": "crypto",
                      "close_ts": datetime(year, mo, d, h, mi, tzinfo=timezone.utc).timestamp()}
    return out


def f(x):
    return float(x) if x not in ("", None) else None


def run(path, cfg, meta, out_path=None, labels=None):
    if labels is None:
        labels = set()
        with open(path, newline="") as fh:
            r = csv.reader(fh); next(r, None)
            for row in r:
                labels.add(row[2])
    pt = PaperTrader(cfg, meta=meta, out_path=out_path)
    pt.canon = canonical_labels(labels)
    last = 0.0
    with open(path, newline="") as fh:
        r = csv.reader(fh); next(r, None)
        for row in r:
            plat = row[1]
            if plat != "kalshi_book" and plat != "polymarket":
                continue
            ts = float(row[0])
            last = ts
            pt.on_quote(row[2], plat, f(row[3]), f(row[4]), ts,        # blank = "no quote" (e.g. a market not open yet)
                        f(row[6]) if len(row) > 6 else None, f(row[7]) if len(row) > 7 else None)
    pt.close(last)
    return pt


def load_results(settled_csv):
    """{label: (kalshi_up, polymarket_up)} from a *_settled.csv made by settle_paper.py."""
    res = {}
    with open(settled_csv, newline="") as fh:
        for r in csv.DictReader(fh):
            if r.get("k_res") not in ("", None) and r.get("p_res") not in ("", None):
                res[r["label"]] = (int(float(r["k_res"])), int(float(r["p_res"])))
    return res


def real_pnl(pt, res):
    """Re-value every simulated trade with the REAL window results.
    Windows with no known result keep their assumed P&L (counted in 'unknown')."""
    total, unknown, mismatched = 0.0, 0, 0
    for t in pt.closed:
        if t.k_qty == 0 and t.p_qty == 0:
            continue
        if t.label in res:
            k, p = res[t.label]
            total += t.cash - t.fees + t.kpos * k + t.ppos * p
            mismatched += (k != p)
        else:
            total += t.pnl
            unknown += 1
    return total, unknown, mismatched


def fmt(s):
    return (f"signals {s['signals']:>4} | both legs {s['paired']+s['partial']:>3} | one leg only {s['one_leg']:>3} | "
            f"no fill {s['no_fill']:>4} | fees ${s['fees']:7.2f} | NET P&L ${s['pnl']:8.2f}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("ticks")
    ap.add_argument("--mode", default="poly_first", choices=["simultaneous", "poly_first"])
    ap.add_argument("--poly-delay", type=float, default=None, help="force this delay (seconds) on every market")
    ap.add_argument("--poly-fee", type=float, default=None, help="Polymarket fee rate (0 = free)")
    ap.add_argument("--crypto-fee", type=float, default=None, help="Polymarket CRYPTO fee rate (default 0.25, 0 = free)")
    ap.add_argument("--kalshi-lat", type=float, default=None, help="Kalshi order round trip, seconds")
    ap.add_argument("--poly-lat", type=float, default=None, help="Polymarket order round trip, seconds")
    ap.add_argument("--min-edge", type=float, default=None)
    ap.add_argument("--max-contracts", type=int, default=None)
    ap.add_argument("--sweep", action="store_true")
    ap.add_argument("--out", default=None, help="write every simulated trade to this CSV")
    ap.add_argument("--settled", default=None, help="a *_settled.csv from settle_paper.py: also print the REAL P&L using those results")
    a = ap.parse_args()

    meta = load_meta()
    base = PaperConfig()
    if a.poly_fee is not None: base = replace(base, poly_fee_rate=a.poly_fee)
    if a.min_edge is not None: base = replace(base, min_net_edge=a.min_edge)
    if a.max_contracts is not None: base = replace(base, max_contracts=a.max_contracts)
    if a.crypto_fee is not None: base = replace(base, poly_crypto_fee_rate=a.crypto_fee)
    if a.kalshi_lat is not None: base = replace(base, kalshi_lat_s=a.kalshi_lat)
    if a.poly_lat is not None: base = replace(base, poly_lat_s=a.poly_lat)

    labels = set()
    with open(a.ticks, newline="") as fh:
        r = csv.reader(fh); next(r, None)
        for row in r:
            labels.add(row[2])

    cmeta = crypto_meta(labels)
    if cmeta and "ticks_us_" in os.path.basename(a.ticks):
        for v in cmeta.values():
            v["poly_delay_s"] = 0.0          # Polymarket US: no taker hold documented (use --poly-delay to test one)
    if cmeta:
        meta.update(cmeta)
        # same safeguards the live crypto mode uses: never trade against a silent feed or a stale quote
        base = replace(base, feed_stall_s=5.0, max_quote_age_s=20.0, min_rate_frac=0.15)
        print(f"crypto recording: {len(cmeta)} windows; stale-data guards ON")

    if a.sweep:
        print(f"{'Polymarket delay':<18}{'order mode':<14}| result")
        print("-" * 110)
        for delay in (0.0, 1.0, 3.0):
            for mode in ("simultaneous", "poly_first"):
                cfg = replace(base, mode=mode, poly_delay_override=delay)
                pt = run(a.ticks, cfg, meta, labels=labels)
                print(f"{delay:>5.1f}s{'':<12}{mode:<14}| {fmt(pt.summary())}")
        return

    cfg = replace(base, mode=a.mode, poly_delay_override=a.poly_delay)
    pt = run(a.ticks, cfg, meta, out_path=a.out, labels=labels)
    print(fmt(pt.summary()))
    if a.settled:
        total, unknown, mism = real_pnl(pt, load_results(a.settled))
        print(f"REAL P&L using the actual window results: ${total:,.2f}   "
              f"(trades in a window that resolved differently: {mism}; trades whose window result is unknown: {unknown})")
    print(pt.summary())


if __name__ == "__main__":
    main()
