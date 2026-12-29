"""Closed, independently labelled visits. No automatic pivot or entry inference."""
from dataclasses import dataclass


@dataclass(frozen=True)
class Visit:
    ts: int
    price: float
    upper: bool


@dataclass(frozen=True)
class RangeEvidence:
    first: Visit
    second: Visit
    third: Visit
    potential_ts: int
    formed_ts: int | None
    exit_ts: int | None


def range_evidence(
    visits: tuple[Visit, ...], *, cutoff: int, closed_exit: int | None = None
) -> RangeEvidence | None:
    """Caller supplies native-TF confirmed turns and independently certified exit."""
    if len(visits) < 4:
        return None
    first, second, third, fourth = visits[:4]
    if fourth.ts > cutoff or not first.ts < second.ts < third.ts < fourth.ts:
        return None
    if first.upper == second.upper or second.upper == third.upper or third.upper == fourth.upper:
        return None
    sign = 1 if first.upper else -1
    impulse = sign * (third.price - second.price)
    if impulse <= 0 or sign * (first.price - second.price) <= 0:
        return None
    if 2 * sign * (third.price - fourth.price) < impulse:
        return None
    exit_ts = closed_exit if closed_exit is not None and fourth.ts < closed_exit <= cutoff else None
    return RangeEvidence(first, second, third, fourth.ts, fourth.ts, exit_ts)


@dataclass(frozen=True)
class LevelEvidence:
    version: str
    cutoff: int
    bottom: float
    top: float
    passes: tuple[int, ...]
    traded_between: bool | None

    def double_trap(self) -> bool | None:
        """Passes must be certified alternating traversals on continuous history."""
        if len(self.passes) != 2 or not self.passes[0] < self.passes[1] <= self.cutoff:
            return None
        if self.traded_between is None:
            return None
        return not self.traded_between

    def contact(self, low: float, high: float, val: float, poc: float, vah: float) -> str:
        if not self.bottom <= val <= poc <= vah <= self.top or low > high:
            return "UNKNOWN"
        if low <= poc <= high:
            return "POC"
        if low <= vah and high >= val:
            return "VALUE_AREA"
        if low <= self.top and high >= self.bottom:
            return "BOX"
        return "OUTSIDE"
