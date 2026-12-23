import sqlite3
from contextlib import closing

from pt_platform.delivery.decision_trace import plan_row_to_dto


def test_plan_projects_native_event_timestamps_and_exact_persisted_target():
    meta = (
        '{"target_tf":"1h","tp_source":"HTF_POC","target_zone_id":"test-zone",'
        '"target_bottom":118,"target_top":122,"target_poc":120,'
        '"target_start_ts":360000,"target_confirmed_ts":720000}'
    )
    sql = """SELECT 'p1' plan_id,'BTC/USDT:USDT' symbol,'15m' tf, 'profile_strategy' strategy,
        900000 strategy_bar_ts, 'LONG' direction,'POST_ONLY' entry_mode, 100 entry_price,
        96 sl_price, 120 tp_price,1799999 created_at_ms,'test' reason,
        ? meta_json,
        'HIT_SL' outcome_status,-1 outcome_r,1 outcome_tp1_hit,
        1800000 filled_bar_ts,2099999 filled_at_ms,2399999 tp1_hit_at_ms,2699999 resolved_at_ms,
        96 resolved_price"""
    with closing(sqlite3.connect(":memory:")) as conn:
        conn.row_factory = sqlite3.Row
        row = conn.execute(sql, (meta,)).fetchone()
    dto, status = plan_row_to_dto(row)
    assert status == "HIT_SL"
    assert dto.filled_bar_ts == 1800000
    assert dto.filled_at_ms == 2099999
    assert dto.tp1_hit_at_ms == 2399999
    assert dto.resolved_at_ms == 2699999
    assert dto.resolved_price == 96
    assert dto.target_zone is not None
    assert dto.target_zone.model_dump() == dict(
        tf="1h",
        source="HTF_POC",
        zone_id="test-zone",
        bottom=118.0,
        top=122.0,
        poc=120.0,
        start_time=360,
        confirmed_time=720,
        reconstructed=False,
    )
