"""
The signal: a SUDDEN MOVE of 5+ percentage points on one platform.

A "move" is detected per (match, platform) on the MID price (average of best
bid and best ask), because that is what the percentages on each site show.
It fires when the mid is at least MOVE_THRESHOLD away from where it was at any
point in the last MOVE_WINDOW_S seconds. After firing, that (match, platform)
goes quiet for REFRACTORY_S seconds so one big swing is counted once, not on
every tick along the way.

The same class is used live (main.py) and offline (report.py), so the report
always agrees with what the live alerts would have said.
"""

from collections import deque

MOVE_THRESHOLD = 0.05      # 5 percentage points
MOVE_WINDOW_S = 20.0       # ...within this many seconds
REFRACTORY_S = 30.0        # ignore further moves on the same market for this long
MAX_SPREAD = 0.10          # quotes wider than 10 points are too thin to trust


def valid_mid(bid, ask, max_spread=MAX_SPREAD):
    """Mid price, or None if the quote is junk. Thin books sometimes show an
    empty side as 0 or 1, which would give a fake mid like 0.75."""
    if bid is None or ask is None:
        return None
    if not (0.0 < bid <= 1.0 and 0.0 < ask <= 1.0):
        return None
    if ask < bid or (ask - bid) > max_spread:
        return None
    return (bid + ask) / 2.0


def match_key(label):
    """'A vs B | A' -> 'A vs B'. Both players of a match share a key."""
    return label.split(" | ")[0]


def canonical_labels(labels):
    """One label per match. The two players' prices mirror each other
    (Paul 67% = Vallejo 33%), so watching both would double-count every move."""
    groups = {}
    for lab in labels:
        groups.setdefault(match_key(lab), []).append(lab)
    return {min(g) for g in groups.values()}


class MoveDetector:
    def __init__(self, threshold=MOVE_THRESHOLD, window_s=MOVE_WINDOW_S,
                 refractory_s=REFRACTORY_S, max_spread=MAX_SPREAD):
        self.threshold = threshold
        self.window_s = window_s
        self.refractory_s = refractory_s
        self.max_spread = max_spread
        self._hist = {}        # (label, platform) -> deque[(ts, mid)]
        self._last_fire = {}   # (label, platform) -> ts

    def reset_platform(self, platform):
        """Forget history for a platform. Called on (re)connect: the first
        prices after a reconnect are a fresh snapshot, and comparing them with
        pre-disconnect prices would look like a fake sudden move."""
        for key in [k for k in self._hist if k[1] == platform]:
            del self._hist[key]
            self._last_fire.pop(key, None)

    def update(self, label, platform, bid, ask, ts):
        """Feed one quote. Returns an event dict if it completes a 5-point
        move, otherwise None."""
        mid = valid_mid(bid, ask, self.max_spread)
        if mid is None:
            return None

        key = (label, platform)
        hist = self._hist.setdefault(key, deque())
        # Drop quotes older than the window - but KEEP the newest one that is
        # older than the window as an anchor. A quote stays true until the next
        # one arrives, so after a quiet spell that anchor IS the price the
        # market was sitting at. Without it, a jump after silence (the most
        # "sudden" kind) would have nothing to be compared against.
        while len(hist) >= 2 and ts - hist[1][0] > self.window_s:
            hist.popleft()

        event = None
        if hist and ts - self._last_fire.get(key, float("-inf")) >= self.refractory_s:
            base_ts, base_mid = max(hist, key=lambda p: abs(mid - p[1]))
            move = mid - base_mid
            if abs(move) >= self.threshold - 1e-9:
                event = {
                    "label": label, "platform": platform, "ts": ts,
                    "from": base_mid, "to": mid, "move": move,
                    "secs": min(ts - base_ts, self.window_s),
                }
                self._last_fire[key] = ts

        hist.append((ts, mid))
        return event
