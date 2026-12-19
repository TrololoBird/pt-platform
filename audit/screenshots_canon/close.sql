-- sqlite3 -readonly -header -column data/market.db < audit/screenshots_canon/close.sql
PRAGMA query_only=ON;
BEGIN;
SELECT symbol, tf, direction, entry_price, sl_price,
       round(abs(entry_price-sl_price)*100/entry_price,6) stop_pct,
       json_extract(meta_json,'$.tp1_price') tp1_price, tp_price,
       json_extract(meta_json,'$.net_rr') net_rr, reason
FROM trade_plans
WHERE strategy_bar_ts = strftime('%s','2026-12-19 22:15:00')*1000 AND tf='15m'
ORDER BY symbol;

WITH plans AS (
  SELECT *, json_extract(meta_json,'$.outer_low') lo, json_extract(meta_json,'$.outer_high') hi,
         json_extract(meta_json,'$.tp1_price') tp1, json_extract(meta_json,'$.tp1_zone_id') level_id,
         json_extract(meta_json,'$.decision_close') price, abs(entry_price-sl_price) risk,
         CASE direction WHEN 'LONG' THEN 1 ELSE -1 END sign
  FROM trade_plans WHERE tf='15m' AND strategy_bar_ts=strftime('%s','2026-12-19 22:15:00')*1000
)
SELECT count(*) AS plans,
       count(*) FILTER (WHERE lo IS NULL OR hi IS NULL OR hi<=lo OR
          abs(sl_price-(CASE sign WHEN 1 THEN lo ELSE hi END - sign*0.15*(hi-lo))) > 1e-10*entry_price) bad_sl,
       count(*) FILTER (WHERE risk/entry_price NOT BETWEEN 0.007 AND 0.05) outside_corridor,
       count(*) FILTER (WHERE abs(risk/entry_price-0.01)<1e-10) exact_1pct,
       count(tp1) with_tp1,
       count(*) FILTER (WHERE tp1 IS NOT NULL AND (level_id IS NULL OR price IS NULL OR
            sign*(tp1-entry_price)<risk OR sign*(tp1-price)<=0 OR sign*(tp_price-tp1)<=0)) bad_tp1,
       count(*) FILTER (WHERE abs(abs(tp1-entry_price)/risk-1)<1e-10) exact_1r,
       count(*) FILTER (WHERE json_extract(meta_json,'$.target_source')='HEATMAP') heatmap
FROM plans;

SELECT count(DISTINCT symbol) symbols, count(*) traces,
       count(*) FILTER (WHERE json_array_length(reasons_json)=0) empty_reasons,
       count(*) FILTER (WHERE json_type(metrics_json,'$.bb_percentile') IS NOT NULL) new_metrics,
       count(*) FILTER (WHERE EXISTS (
         SELECT 1 FROM json_each(metrics_json,'$.higher_timeframes.frames') f
         WHERE json_extract(f.value,'$.rsi.event') LIKE 'RSI_TRENDLINE_BREAK_%'
       )) rsi_break_symbols,
       datetime(max(evaluated_at_ms)/1000,'unixepoch') last_evaluation_utc
FROM decision_traces
WHERE market='futures' AND tf='15m' AND bar_open_ts=strftime('%s','2026-12-19 22:15:00')*1000;

SELECT json_extract(reasons_json,'$[0].code') reason, verdict, count(*) n,
       round(count(*)*100.0/sum(count(*)) OVER (),2) pct
FROM decision_traces
WHERE market='futures' AND tf='15m' AND bar_open_ts=strftime('%s','2026-12-19 22:15:00')*1000
GROUP BY 1,2 ORDER BY n DESC;

SELECT 'divergences 15m' scanner,count(*) rows FROM scanner_divergences WHERE tf='15m'
UNION ALL SELECT 'peak_dump 15m',count(*) FROM scanner_peak_dump WHERE tf='15m'
UNION ALL SELECT 'reversal Spot 1D',count(*) FROM scanner_reversal_1d;
COMMIT;
