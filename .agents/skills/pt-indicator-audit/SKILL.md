---
name: pt-indicator-audit
description: Verify an indicator module for zero-repainting causality, performance on 450 symbols, and visual fidelity against docs/references screenshots.
---

# PT Indicator Audit Checklist

Before marking any indicator in `pt_platform/indicators/` complete:

1. **Zero-Repainting Causality Test (Mandatory):**
   - Run the indicator on full OHLCV array `data[:T]` and on truncated prefixes `data[:t+1]` for multiple bars `t`.
   - Assert exact equality of outputs/signals at bar `t` (`prefix_out[t] == full_out[t]`).
   - Confirm no `center=True`, no look-ahead slicing (`[i+1:]`), and pivots with right-shoulder `R` are emitted strictly at confirmation bar `t`, never back-dated to `t - R`.

2. **Methodology Compliance (`docs/PRIZRAK_YOUTUBE_SPEC.md`):**
   - `Liquidity Detector`: 4+ boundary points + full exit on same TF; 1st touch removes zone; Double Trap keeps zone fresh; `ПП` = full wick zone confirmed by 2–3 full bodies of same TF.
   - `Heatmap`: bar terminates strictly on the first candle intersecting `[L_t, H_t]` (`SWEPT`).
   - `Neon Channel`: strictly one-sided causal Nadaraya-Watson kernel (`k in [0, W-1]`).
   - `Peak & Dump`: signal locked on `k.x == True`; 3 grades (Diamond, Golden, Sniper).

3. **Performance & Visual Check:**
   - Benchmark 1 vectorized pass on 500 bars × 450 symbols (must stay well within 2-core budget).
   - Compare rendered browser chart and Matplotlib Agg PNG against the matching screenshot in `/opt/pt-platform/docs/references/`.
