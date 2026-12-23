"""
Two CSV files per run, in data/:

ticks_*.csv   one row each time a market's best bid/ask (or the size sitting
              at them) changed:
    recv_ts, platform, label, bid, ask, exch_ts, bid_size, ask_size

trades_*.csv  one row per trade that actually executed:
    recv_ts, platform, label, side, price, size, exch_ts

recv_ts  = this computer's clock when the message arrived.
exch_ts  = the exchange's own timestamp (blank if it didn't give one).
bid_size/ask_size = contracts available at the best bid / best ask (blank when
           the source doesn't provide sizes).

The first five tick columns are unchanged from before, so older tools that
read them keep working. Unchanged quotes are skipped to save disk.
"""

import asyncio
import csv
import os
from datetime import datetime


def _fmt(x, nd=None):
    if x is None:
        return ""
    return f"{x:.{nd}f}" if nd is not None else repr(x)


class TickRecorder:
    def __init__(self, directory="data", flush_every_s=5, prefix=""):
        os.makedirs(directory, exist_ok=True)
        self.directory = directory
        # prefix marks which exchange pair a recording is from (e.g. "us_" for Polymarket US)
        stamp = prefix + datetime.now().strftime("%Y%m%d_%H%M%S")
        self.path = os.path.join(directory, f"ticks_{stamp}.csv")
        self.trades_path = os.path.join(directory, f"trades_{stamp}.csv")
        self._fh = open(self.path, "w", newline="")
        self._writer = csv.writer(self._fh)
        self._writer.writerow(["recv_ts", "platform", "label", "bid", "ask",
                               "exch_ts", "bid_size", "ask_size"])
        self._tfh = open(self.trades_path, "w", newline="")
        self._twriter = csv.writer(self._tfh)
        self._twriter.writerow(["recv_ts", "platform", "label", "side", "price",
                                "size", "exch_ts"])
        self._flush_every_s = flush_every_s
        self._last = {}
        self.rows = 0
        self.skipped = 0
        self.trade_rows = 0
        self.disabled = False    # set True when disk is nearly full

    def record(self, label, platform, bid, ask, ts, exch_ts=None,
               bid_size=None, ask_size=None):
        if self.disabled:
            return
        key = (label, platform)
        quote = (bid, ask, bid_size, ask_size)
        if self._last.get(key) == quote:
            self.skipped += 1
            return
        self._last[key] = quote
        self._writer.writerow([f"{ts:.6f}", platform, label, bid, ask,
                               _fmt(exch_ts, 3), _fmt(bid_size), _fmt(ask_size)])
        self.rows += 1

    def record_trade(self, label, platform, side, price, size, ts, exch_ts=None):
        if self.disabled:
            return
        self._twriter.writerow([f"{ts:.6f}", platform, label, side or "",
                                _fmt(price), _fmt(size), _fmt(exch_ts, 3)])
        self.trade_rows += 1

    async def run_flusher(self):
        while True:
            await asyncio.sleep(self._flush_every_s)
            self._fh.flush()
            self._tfh.flush()

    def close(self):
        for fh in (self._fh, self._tfh):
            try:
                fh.flush()
            finally:
                fh.close()
