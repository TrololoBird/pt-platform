"""Native candle evidence for moving an open position to breakeven."""

import logging
import math
from typing import NamedTuple

from pt_platform.core.json_codec import JSONDecodeError
from pt_platform.core.types import TF_MS, is_timeframe
from pt_platform.storage.db import DBWriter, ReadOnlyPool
from pt_platform.storage.outcome_context import plan_metadata

LOGGER = logging.getLogger(__name__)


class RecoveryTrigger(NamedTuple):
    close_ts: int
    close: float


def recovery_trigger(
    db: DBWriter | ReadOnlyPool, *, symbol: str, tf: str, meta_json: str,
    filled_at_ms: int, as_of_ms: int, is_long: bool, stop: float,
) -> RecoveryTrigger | None:
    """First CHOPPED transition or two adjacent full bodies beyond the far VA edge."""
    if not is_timeframe(tf) or filled_at_ms >= as_of_ms or not math.isfinite(stop) or stop <= 0:
        return None
    try:
        meta = plan_metadata(meta_json)
    except (JSONDecodeError, TypeError, ValueError):
        LOGGER.warning("Invalid recovery metadata for %s %s", symbol, tf)
        return None
    step = TF_MS[tf]
    chopped_at = None
    zone_id = meta.get("zone_id")
    if isinstance(zone_id, str) and zone_id:
        row = db.fetchone(
            """SELECT swept_ts FROM structural_zones WHERE symbol=? AND tf=? AND zone_id=?
               AND state='CHOPPED' AND swept_ts + ? - 1 BETWEEN ? AND ?""",
            (symbol, tf, zone_id, step, filled_at_ms + 1, as_of_ms),
        )
        if row is not None:
            chopped_at = int(row[0])
    val, vah = meta.get("zone_val"), meta.get("zone_vah")
    valid_va = (
        isinstance(val, (float, int)) and not isinstance(val, bool)
        and isinstance(vah, (float, int)) and not isinstance(vah, bool)
        and 0 < val <= vah < math.inf
    )
    if not valid_va and chopped_at is None:
        return None
    previous: int | None = None
    first_expected = filled_at_ms // step * step
    expected_ts: int = first_expected
    for bar in db.fetchall(
        """SELECT open_ts,close_ts,open,close,low,high FROM candles
           WHERE symbol=? AND tf=? AND open_ts>=? AND close_ts<=? ORDER BY open_ts""",
        (symbol, tf, first_expected, as_of_ms),
    ):
        ts, end, opening, close, low, high = bar
        if end != ts + step - 1 or ts % step or ts != expected_ts:
            # Missing candle after fill could have hit SL before trigger; fail closed.
            return None
        expected_ts = ts + step
        if end <= filled_at_ms:
            continue
        if ts > filled_at_ms and (low <= stop if is_long else high >= stop):
            return None
        if ts == chopped_at:
            return RecoveryTrigger(end, close)
        if ts <= filled_at_ms or not valid_va:
            continue
        beyond = max(opening, close) < val if is_long else min(opening, close) > vah
        if beyond and previous == ts - step:
            return RecoveryTrigger(end, close)
        previous = ts if beyond else None
    return None
