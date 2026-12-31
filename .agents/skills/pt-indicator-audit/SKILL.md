---
name: pt-indicator-audit
description: Verify causal indicator behavior, performance, source traceability, and visual rendering.
---

# PT Indicator Audit Checklist

1. **Causality.** Compare values and events from full data and closed prefixes at time `t`. Confirm right-shoulder pivots appear at confirmation, and closed higher-timeframe bars alone inform lower-timeframe decisions. Check rolling-window behavior with the same available history and persisted facts. Record warm-up or history loss explicitly.
2. **Author evidence.** Use the [methodology](../../../docs/PRIZRAK_YOUTUBE_SPEC.md) and [implementation register](../../../docs/audit/PRIZRAK_IMPLEMENTATION_REGISTER_2026-12-29.md). For RANGE, check initial points, third-point retracement from the preceding impulse, four structural visits, and exit before publishing a fixed POC. Assess edge test, volume-area reaction, POC touch, trading through the zone, and recovery of direction as separate events. The 2–3 full bodies from the written lesson apply to PP on its own timeframe. Keep examples and unresolved definitions labeled.
3. **Platform behavior.** Use the [profile](../../../docs/PROFILE_2026.md) to evaluate the implementation. One-sided Nadaraya–Watson, Heatmap sweep handling, Peak & Dump grades, volume bins/VA, ATR limits, and doji handling are platform choices. Exact formulas for closed author indicators remain unknown. Record divergences even when regression tests pass.
4. **Performance and visuals.** Measure one pass on 500 bars × 450 symbols against the platform resource budget when the indicator or its rendering changes. Compare web and Agg PNG output against approved [reference images](../../../docs/references/) for layout and geometry. For methodology acceptance, match the source market, timeframe and timestamp and compare positive and negative closed prefixes. A screenshot supports only what is visible.
