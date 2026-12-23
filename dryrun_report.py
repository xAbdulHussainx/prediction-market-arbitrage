"""
Summarise a live-trading DRY RUN (data/dryrun_plans_*.csv) and compare it with what the paper trader did.

    python dryrun_report.py                       # newest dry run
    python dryrun_report.py data/dryrun_plans_us_<stamp>.csv

Shows: how many orders would have been sent, whether every self-check passed, what Polymarket's preview
endpoint said (and whether the short-side price convention was verified), and - using the paper trader's own
record of the same signals - how many of those trades the LIVE limits would have blocked (the paper
trader always completes the hedge at any price; a real order has a worst acceptable price).
"""

import csv
import glob
import os
import sys
from collections import Counter


def _f(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def build(plans_path, paper_path=None, previews_path=None):
    plans = list(csv.DictReader(open(plans_path, newline="")))
    stamp = os.path.basename(plans_path).replace("dryrun_plans_", "").replace(".csv", "")
    d = os.path.dirname(plans_path)
    paper_path = paper_path or os.path.join(d, f"paper_trades_{stamp}.csv")
    previews_path = previews_path or os.path.join(d, f"dryrun_previews_{stamp}.csv")
    paper = {}
    if os.path.exists(paper_path):
        for r in csv.DictReader(open(paper_path, newline="")):
            paper[r["trade_id"]] = r
    previews = list(csv.DictReader(open(previews_path, newline=""))) if os.path.exists(previews_path) else []

    out = [f"LIVE DRY RUN REPORT  -  {os.path.basename(plans_path)}", "=" * 64]
    good = [p for p in plans if p["status"] == "planned"]
    bad = [p for p in plans if p["status"] != "planned"]
    out.append(f"Orders that WOULD have been sent: {len(good)} trades ({len(good) * 2} orders)   |   rejected by the self-check: {len(bad)}")
    if bad:
        for p in bad[:5]:
            out.append(f"  REJECTED #{p['plan_id']} {p['label']}: {p['problems']}")
    if not good:
        return "\n".join(out + ["(no plans yet)"])
    verified = Counter(p["semantics_verified"] for p in good)
    out.append(f"Short-side price convention: {good[0]['semantics']}   verified by the exchange's preview: {'YES' if verified.get('True') else 'NO (unverified - do not go live)'}")
    by_dir = Counter(p["direction"] for p in good)
    out.append(f"Directions: {dict(by_dir)}   |   contracts per trade: {sorted(set(int(float(p['qty'])) for p in good))}")
    net = [_f(p["expected_net_c"]) for p in good]
    out.append(f"Planned edge after fees: average {sum(net) / len(net):.2f}c per contract (range {min(net):.1f}c to {max(net):.1f}c)")
    ck = [_f(p["cash_kalshi"]) for p in good]; cp = [_f(p["cash_polymarket"]) for p in good]
    out.append(f"Cash a single trade needs: Kalshi up to ${max(ck):.2f}, Polymarket US up to ${max(cp):.2f}")

    if previews:
        ok = [r for r in previews if r["http_status"] == "200"]
        mism = [r for r in ok if str(r["response"]).startswith("MISMATCH")]
        out.append(f"\nPolymarket PREVIEW (the exchange checking the first order of a plan without placing it): {len(ok)} ok, {len(previews) - len(ok)} refused/failed of {len(previews)}"
                   f"   |   read differently than we meant (side/price/quantity): {len(mism)}" + ("  <-- LOOK AT THESE" if mism else ""))
        for r in mism[:3]:
            out.append(f"  MISMATCH #{r['plan_id']}: {r['response'][:200]}")
        for r in previews:
            if r["http_status"] != "200":
                out.append(f"  refused #{r['plan_id']} ({r['http_status']}): {r['response'][:160]}")
                break
        cmp = [(_f(r["estimated_cost"]), _f(r["expected_cost"])) for r in ok if _f(r["estimated_cost"]) is not None]
        if cmp:
            worst = max(abs(a - b) for a, b in cmp)
            out.append(f"  estimated cost vs what I expected: largest difference ${worst:.3f} over {len(cmp)} previews" + ("  <-- CHECK THIS" if worst > 0.25 else ""))
    else:
        out.append("\n(no Polymarket previews were made)")

    if paper:
        seen = [p for p in good if p["paper_tid"] in paper]
        filled = [p for p in seen if paper[p["paper_tid"]]["status"] != "no_fill"]
        sig_ts = [_f(r["sig_ts"]) for r in paper.values() if _f(r.get("sig_ts")) is not None]
        hours = (max(sig_ts) - min(sig_ts)) / 3600 if len(sig_ts) > 1 else None
        out.append(f"\nCOMPARISON WITH THE PAPER TRADER on the same signals: {len(seen)} plans matched ({len(paper) - len(seen)} paper signals were skipped because "
                   f"a plan was already in flight), {len(filled)} filled in the paper simulation ({100 * len(filled) / max(len(seen), 1):.0f}%)")
        first_bad, hedge_bad, ok_both, scaled_all, scaled_ok = [], [], [], 0.0, 0.0
        for p in filled:
            r = paper[p["paper_tid"]]
            q_paper = max(_f(r["matched_qty"]) or 0, _f(r["k_fill_qty"]) or 0, 1)
            pnl = (_f(r["pnl"]) or 0.0) * float(p["qty"]) / q_paper
            scaled_all += pnl
            kp, pp = _f(r["k_fill_px"]), _f(r["p_fill_px"])
            v = _f(p["pm_price_value"])
            plong = (v if p["semantics"] == "long_side_price" else 1.0 - v) if p["pm_intent"] == "ORDER_INTENT_BUY_SHORT" else v
            klim = _f(p["k_limit"])
            first_ok = pp is None or ((pp >= plong - 1e-9) if p["direction"] == "K_BUY" else (pp <= plong + 1e-9))
            hedge_ok = kp is None or ((kp <= klim + 1e-9) if p["k_side"] == "bid" else (kp >= klim - 1e-9))
            if not first_ok:
                first_bad.append(p)
            if not hedge_ok:
                hedge_bad.append(p)
            if first_ok and hedge_ok:
                ok_both.append(p)
                scaled_ok += pnl
        out.append(f"  paper P&L of those trades, scaled to the plan size: ${scaled_all:.2f}")
        out.append(f"  paper fills where the FIRST leg (Polymarket) filled worse than the live limit: {len(first_bad)}   |   where the Kalshi HEDGE filled worse than "
                   f"its worst-acceptable price: {len(hedge_bad)}   (a real order would not have filled there)")
        out.append(f"  trades that would ALSO have passed both live limits: {len(ok_both)} of {len(filled)} -> scaled P&L ${scaled_ok:.2f}; "
                   f"fill rate {100 * len(filled) / max(len(seen), 1):.0f}% in paper -> {100 * len(ok_both) / max(len(seen), 1):.0f}% with live limits")
        if hours:
            out.append(f"  at {int(float(good[0]['qty']))} contracts that is about {len(ok_both) / hours:.1f} trades and ${scaled_ok / hours:.2f} an hour (before real-world frictions)")
    out.append("\nNothing was sent. Every order above exists only in this log.")
    return "\n".join(out)


def main():
    path = sys.argv[1] if len(sys.argv) > 1 else None
    if path is None:
        files = sorted(glob.glob(os.path.join("data", "dryrun_plans_*.csv")))
        if not files:
            print("No dryrun_plans files in data/. Start the bot with:  python main.py --crypto-us --dry-run-live")
            return
        path = files[-1]
    print(build(path))


if __name__ == "__main__":
    main()
