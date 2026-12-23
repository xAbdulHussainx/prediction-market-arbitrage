"""
Simple lag report for a recording.

    python report.py                  # newest data/ticks_*.csv
    python report.py data/ticks_X.csv # a specific file

It replays the recording through the same 5-point move detector the live bot
uses, then pairs moves that happened on both platforms (same direction, within
60 seconds) and says who moved first and by how much.
"""

import csv
import glob
import os
import statistics
import sys
from datetime import datetime

from signals import MoveDetector, canonical_labels, valid_mid

PAIR_WINDOW_S = 60.0     # a move on the other platform within this counts as "followed"
SAME_TIME_S = 1.0        # closer than this = effectively simultaneous
SUSPECT_DIFF = 0.10      # platforms disagree by more than 10 points = suspicious pair
NAMES = {"kalshi": "Kalshi", "polymarket": "Polymarket"}


def read_rows(path):
    with open(path, newline="") as f:
        r = csv.reader(f)
        next(r, None)
        for row in r:
            try:
                if row[1] not in ("kalshi", "polymarket"):
                    continue          # e.g. 'kalshi_book' rows are for the newer analysis
                yield float(row[0]), row[1], row[2], float(row[3]), float(row[4])
            except (ValueError, IndexError):
                continue


def pair_events(events):
    """Pair each move with the nearest same-direction move on the other platform."""
    by_label = {}
    for e in events:
        by_label.setdefault(e["label"], []).append(e)

    pairs, lone = [], []
    for label, evs in by_label.items():
        evs.sort(key=lambda e: e["ts"])
        used = set()
        for i, e in enumerate(evs):
            if i in used:
                continue
            best = None
            for j, f in enumerate(evs):
                if j == i or j in used or f["platform"] == e["platform"]:
                    continue
                if (f["move"] > 0) != (e["move"] > 0):
                    continue
                dt = abs(f["ts"] - e["ts"])
                if dt <= PAIR_WINDOW_S and (best is None or dt < best[0]):
                    best = (dt, j)
            used.add(i)
            if best is None:
                lone.append(e)
            else:
                used.add(best[1])
                f = evs[best[1]]
                first, second = (e, f) if e["ts"] <= f["ts"] else (f, e)
                pairs.append({"label": label, "first": first, "second": second,
                              "lag": second["ts"] - first["ts"]})
    return pairs, lone


def pct(values, p):
    s = sorted(values)
    return s[min(len(s) - 1, int(round(p * (len(s) - 1))))]


def clock(ts):
    return datetime.fromtimestamp(ts).strftime("%H:%M:%S")


def build_report(path):
    labels = {row[2] for row in read_rows(path)}
    watched = canonical_labels(labels)

    detector = MoveDetector()
    events = []
    counts = {"kalshi": 0, "polymarket": 0}
    first_ts = last_ts = None
    last_mid, diffs, last_sample = {}, {}, {}
    seen = {}   # label -> set(platforms)

    for ts, platform, label, bid, ask in read_rows(path):
        first_ts = ts if first_ts is None else first_ts
        last_ts = ts
        counts[platform] = counts.get(platform, 0) + 1
        seen.setdefault(label, set()).add(platform)
        if label not in watched:
            continue

        ev = detector.update(label, platform, bid, ask, ts)
        if ev:
            events.append(ev)

        mid = valid_mid(bid, ask)
        if mid is not None:
            last_mid[(label, platform)] = mid
            a, b = last_mid.get((label, "kalshi")), last_mid.get((label, "polymarket"))
            if a is not None and b is not None and ts - last_sample.get(label, 0) >= 10:
                last_sample[label] = ts
                diffs.setdefault(label, []).append(abs(a - b))

    if first_ts is None:
        return "No price data in this file."

    both = [l for l in watched if seen.get(l, set()) >= {"kalshi", "polymarket"}]
    suspects = [l for l in both
                if len(diffs.get(l, [])) >= 5 and statistics.median(diffs[l]) > SUSPECT_DIFF]
    pairs, lone = pair_events(events)

    dur = last_ts - first_ts
    out = []
    out.append(f"LAG REPORT  -  {os.path.basename(path)}")
    out.append("=" * 60)
    out.append(f"Recorded:  {clock(first_ts)} to {clock(last_ts)}  "
               f"({int(dur // 3600)}h {int(dur % 3600 // 60)}m)")
    out.append(f"Price changes saved:  Kalshi {counts['kalshi']:,}  |  "
               f"Polymarket {counts['polymarket']:,}")
    out.append(f"Matches with data from BOTH platforms:  {len(both)} of {len(watched)}")
    if suspects:
        out.append(f"!! {len(suspects)} match(es) where the platforms disagree by more than "
                   f"{SUSPECT_DIFF*100:.0f} points - possibly mis-paired, check:")
        for s in suspects[:5]:
            out.append(f"     {s}")
    out.append("")
    out.append(f"Sudden moves of 5+ points:  {len(pairs) + len(lone)}")
    out.append(f"  Seen on both platforms (within {PAIR_WINDOW_S:.0f}s):  {len(pairs)}")

    if pairs:
        poly_first = [p for p in pairs if p["lag"] >= SAME_TIME_S and p["first"]["platform"] == "polymarket"]
        kal_first = [p for p in pairs if p["lag"] >= SAME_TIME_S and p["first"]["platform"] == "kalshi"]
        same = [p for p in pairs if p["lag"] < SAME_TIME_S]
        out.append(f"      Polymarket moved first:  {len(poly_first)}")
        out.append(f"      Kalshi moved first:      {len(kal_first)}")
        out.append(f"      Same second (<{SAME_TIME_S:.0f}s):      {len(same)}")
        lags = [p["lag"] for p in pairs]
        out.append(f"      Lag between them:  median {statistics.median(lags):.1f}s   "
                   f"typical range {pct(lags, .25):.1f}s - {pct(lags, .75):.1f}s   "
                   f"longest {max(lags):.1f}s")
    k_only = sum(1 for e in lone if e["platform"] == "kalshi")
    p_only = sum(1 for e in lone if e["platform"] == "polymarket")
    out.append(f"  Only one platform moved:  {len(lone)}  "
               f"(Kalshi only {k_only}, Polymarket only {p_only})")

    if pairs:
        out.append("")
        out.append("Longest lags:")
        for p in sorted(pairs, key=lambda p: p["lag"], reverse=True)[:5]:
            f, s = p["first"], p["second"]
            out.append(f"  {clock(f['ts'])}  {p['label']}")
            out.append(f"     {NAMES[f['platform']]} {f['from']:.2f} -> {f['to']:.2f}, "
                       f"{NAMES[s['platform']]} followed {p['lag']:.1f}s later")
    out.append("")
    out.append("Note: times are when each update ARRIVED at this computer, so a")
    out.append("small lag can partly be network delay rather than a real tradable gap.")
    return "\n".join(out)


def main():
    if len(sys.argv) > 1:
        path = sys.argv[1]
    else:
        files = sorted(glob.glob(os.path.join("data", "ticks_*.csv")))
        if not files:
            print("No recordings found in data/. Run main.py first.")
            return
        path = files[-1]

    text = build_report(path)
    print(text)
    out_path = path.replace("ticks_", "report_").replace(".csv", ".txt")
    with open(out_path, "w") as f:
        f.write(text + "\n")
    print(f"\n(saved to {out_path})")


if __name__ == "__main__":
    main()
