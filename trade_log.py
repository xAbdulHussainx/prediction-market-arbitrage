
import csv
import glob
import os
import re
import sys
from datetime import datetime

COLUMNS = ["time", "market", "outcome", "window_ends_utc", "kalshi_action", "kalshi_contracts", "kalshi_price",
           "polymarket_action", "polymarket_contracts", "polymarket_price", "gap_cents",
           "closed_out_contracts", "closed_out_price", "how_it_ended", "kalshi_result",
           "polymarket_result", "fees_usd", "profit_loss_usd", "pl_type", "status"]

_CRYPTO = re.compile(r"^([A-Z]+) (\w+) (\d\d-\d\d) (\d\d:\d\d)Z \| Up$")


def num(x, default=None):
    try:
        return float(x)
    except (TypeError, ValueError):
        return default


def _price(x):
    v = num(x)
    return "" if v is None else f"{v:.2f}"


def _result(x):
    v = num(x)
    return "" if v is None else ("Up" if v == 1 else "Down")


def build_rows(rows):
    out = []
    for r in rows:
        if r.get("status") == "no_fill":
            continue
        k_qty, p_qty = num(r.get("k_fill_qty"), 0), num(r.get("p_fill_qty"), 0)
        if not k_qty and not p_qty:
            continue
        buy_kalshi = r["dir"] == "K_BUY"
        k_px, p_px = num(r.get("k_fill_px")), num(r.get("p_fill_px"))
        gap = ""
        if k_px is not None and p_px is not None:
            gap = round(((p_px - k_px) if buy_kalshi else (k_px - p_px)) * 100, 1)

        m = _CRYPTO.match(r["label"])
        parts = r["label"].split(" | ")
        market = m.group(1) if m else parts[0]                 # coin, or the game
        outcome = "Up" if m else (parts[1] if len(parts) > 1 else "")   # what the contracts are about (e.g. the team to win)
        window = f"{m.group(3)} {m.group(4)}" if m else ""
        is_crypto = bool(m)

        status = r["status"]
        unwind_qty, unwind_px = num(r.get("unwind_qty"), 0), num(r.get("unwind_px"))
        residual = num(r.get("residual_qty"), 0)
        if residual:
            ended = f"still holding {int(residual)} leftover contracts when the bot stopped"
        elif status.startswith("one_leg"):
            leg = "Kalshi" if k_qty else "Polymarket"
            ended = f"only the {leg} order filled - closed out on Kalshi"
        elif unwind_qty:
            ended = "both legs filled, sizes differed - leftover closed out on Kalshi; rest held to settlement"
        else:
            ended = ("both legs filled - held to settlement" if is_crypto
                     else "both legs filled - locked in (both platforms pay on the same game result)")

        settled = r.get("settle_status") in ("settled", "mismatch")
        pl = num(r.get("settled_pnl")) if settled else num(r.get("pnl"), 0)
        out.append({
            "time": datetime.fromtimestamp(num(r["sig_ts"])).strftime("%m-%d %H:%M:%S"),
            "market": market, "outcome": outcome, "window_ends_utc": window,
            "kalshi_action": ("BUY" if buy_kalshi else "SELL") if k_qty else "",
            "kalshi_contracts": int(k_qty) if k_qty else "", "kalshi_price": _price(k_px),
            "polymarket_action": ("SELL" if buy_kalshi else "BUY") if p_qty else "",
            "polymarket_contracts": int(p_qty) if p_qty else "", "polymarket_price": _price(p_px),
            "gap_cents": gap,
            "closed_out_contracts": int(unwind_qty) if unwind_qty else "",
            "closed_out_price": _price(unwind_px) if unwind_qty else "",
            "how_it_ended": ended,
            "kalshi_result": _result(r.get("k_res")), "polymarket_result": _result(r.get("p_res")),
            "fees_usd": f"{num(r.get('fees'), 0):.2f}",
            "profit_loss_usd": f"{pl:.2f}" if pl is not None else "",
            "pl_type": "real" if settled else ("assumed" if is_crypto else "locked"), "status": status,
        })
    return out


def line(t):
    ka = f"{t['kalshi_action']} Kalshi {t['kalshi_contracts']}@{t['kalshi_price']}" if t["kalshi_action"] else "Kalshi: no fill"
    pa = f"{t['polymarket_action']} Polymarket {t['polymarket_contracts']}@{t['polymarket_price']}" if t["polymarket_action"] else "Polymarket: no fill"
    res = f"{t['kalshi_result']}/{t['polymarket_result']}" if t["kalshi_result"] else ("game result" if t["pl_type"] == "locked" else "unsettled")
    pl = float(t["profit_loss_usd"] or 0)
    where = f"{t['market']} ({t['outcome']})" if t["window_ends_utc"] == "" else f"{t['market']} {t['window_ends_utc']}Z"
    return (f"{t['time']}  {where:<34} {ka:<24} | {pa:<28} | gap {str(t['gap_cents']):>5}c | "
            f"{res:<9} | fees ${t['fees_usd']:>5} | P/L {'+' if pl >= 0 else '-'}${abs(pl):.2f} ({t['pl_type']})")


def main():
    path = sys.argv[1] if len(sys.argv) > 1 else None
    if path is None:
        files = [f for f in sorted(glob.glob(os.path.join("data", "paper_trades_*.csv"))) if not f.endswith("_tradelog.csv")]
        settled = [f for f in files if f.endswith("_settled.csv")]
        raw = [f for f in files if not f.endswith("_settled.csv")]
        pool = settled or raw
        if not pool:
            print("No paper_trades files in data/.")
            return
        path = pool[-1]
    dest = write(path)
    print(f"(all trades saved to {dest})")


def write(path, show_last=25):
    rows = build_rows(list(csv.DictReader(open(path, newline=""))))
    dest = path.replace(".csv", "_tradelog.csv")
    with open(dest, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=COLUMNS)
        w.writeheader()
        w.writerows(rows)
    total = sum(float(t["profit_loss_usd"] or 0) for t in rows)
    fees = sum(float(t["fees_usd"] or 0) for t in rows)
    real = sum(1 for t in rows if t["pl_type"] == "real")
    locked = sum(1 for t in rows if t["pl_type"] == "locked")
    wins = sum(1 for t in rows if float(t["profit_loss_usd"] or 0) > 0)
    note = f"{real} settled with real results, {len(rows) - real - locked} still assumed" if not locked else f"{locked} locked in at the fill"
    print(f"TRADES THE BOT MADE: {len(rows)}   (winners {wins}, {note})")
    shown = rows[-show_last:] if show_last > 0 else []
    if show_last > 0 and len(rows) > show_last:
        print(f"... showing the last {show_last}; the file has all of them")
    for t in shown:
        print(line(t))
    print(f"\nTOTAL P/L: {'+' if total >= 0 else '-'}${abs(total):,.2f}   (fees paid ${fees:,.2f}, already deducted)")
    return dest


if __name__ == "__main__":
    main()
