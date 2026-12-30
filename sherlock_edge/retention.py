"""Conservative age bounds for the writer. No comparison across boot IDs."""

from collections import deque
from datetime import datetime, timedelta

from .contract import identifier, integer, utc

SECOND = 1_000_000_000
HOUR = 3600 * SECOND
AGE = 7 * 24 * HOUR
MAX_SKEW = SECOND


class RetentionClock:
    """A UTC sample alone never authorizes expiry.

    Track the lowest UTC projected onto the current monotonic instant. This
    prevents repeated small forward adjustments accumulating into early expiry.
    After a break require a new pair. For rows without a comparable monotonic
    read, require an entire witnessed retention period in this epoch.
    """

    def __init__(self):
        self.reset("baseline")

    def reset(self, reason):
        self.reason = reason
        self.last = None
        self.windows = deque()
        self.witnessed = 0

    def _witness(self, now, high):
        # A watermark covers only rows already present when sampled. At most
        # 169 hourly marks survive. We discard all marks on reconnect or skew.
        while self.windows and now - self.windows[0][0] > AGE:
            _, self.witnessed = self.windows.popleft()
        if not self.windows or now - self.windows[-1][0] >= HOUR:
            self.windows.append((now, high))

    def bounds(self, boot, domain, stamp, now, high):
        if boot is None:
            self.reset("boot_unknown")
            return None
        try:
            identifier(boot)
            identifier(domain)
            utc(stamp)
            integer(now)
            wall = datetime.fromisoformat(stamp)
        except ValueError:
            self.reset("clock_unknown")
            return None
        reason = None
        if self.last is None:
            reason = "baseline"
        else:
            prior_boot, prior_domain, prior_wall, prior_mono = self.last
            if boot != prior_boot or domain != prior_domain:
                self.reset("boot_changed" if boot != prior_boot else "domain_changed")
                self.last = boot, domain, wall, now
                self.origin = wall, now
                self._witness(now, high)
                return None
            elapsed = now - prior_mono
            delta = wall - prior_wall
            wall_ns = (delta.days * 86400 + delta.seconds) * SECOND + delta.microseconds * 1000
            if elapsed < 0:
                reason = "monotonic_reversed"
            elif wall_ns < 0:
                reason = "utc_reversed"
            elif abs(wall_ns - elapsed) > MAX_SKEW:
                reason = "utc_jump"
            elif not wall_ns and elapsed < 1000:
                # UTC resolution is one microsecond. Keep the previous pair.
                return None
            elif not elapsed or not wall_ns:
                reason = "clock_stalled"
        if reason:
            self.reset(reason)
            self.origin = wall, now
        self.last = boot, domain, wall, now
        self._witness(now, high)
        if reason:
            return None
        base, tick = self.origin
        try:
            projected = base + timedelta(microseconds=(now - tick) // 1000)
            if wall < projected:
                self.origin = wall, now
            cutoff = min(projected, wall) - timedelta(days=7)
        except OverflowError:
            self.reset("clock_range")
            return None
        self.reason = None
        return (cutoff.isoformat(timespec="microseconds").replace("+00:00", "Z"),
                now - AGE, self.witnessed)
