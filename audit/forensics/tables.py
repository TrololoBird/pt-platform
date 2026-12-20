"""Render the archived snapshot without reopening the live database."""

import csv
from collections import Counter
from pathlib import Path

from pt_platform.core.json_codec import loads

out = Path(__file__).parent


def read(name):
    with (out / f"{name}.csv").open() as f:
        return list(csv.DictReader(f))


def fmt(v):
    if not v:
        return "—"
    if "/" in v:
        return v.split("/")[0]
    try:
        return f"{float(v):.2f}" if "." in v else v
    except ValueError:
        return v


def table(title, columns, rows):
    names = columns.split()
    lines.extend(["", "## " + title, "", " | ".join(names), " | ".join(["---"] * len(names))])
    for r in rows:
        lines.append(" | ".join(r[k] if k == "poc" else fmt(r[k]) for k in names))


lines = [
    "# Результаты по опубликованным планам",
    "",
    "R учитывает комиссии. Объём в USDT. "
    "Прочерк означает отсутствие наблюдений или нулевой знаменатель.",
]
for group in ("all", "profile_2026", "legacy"):
    table(
        group + " · разбивки",
        "dimension key n filled closed wr total_r pf avg_mfe_r avg_mae_r",
        (r for r in read("stats") if r["cohort"] == group and "/" not in r["dimension"]),
    )
    table(
        group + " · до 15 монет каждого знака",
        "symbol filled closed wr total_r pf avg_mfe_r avg_mae_r long_r short_r "
        "median_daily_vol_usdt atr_pct_15m",
        (r for r in read("tops") if r["cohort"] == group),
    )
    table(
        group + " · выходы",
        "name scheme n tp1 native wr total pf avg drawdown",
        (r for r in read("exits") if r["cohort"] == group),
    )
(out / "results.md").write_text("\n".join(lines) + "\n")
lines = [
    "# Альты и реакция на Peak & Dump",
    "",
    "vol24 и median_daily_vol_usdt в USDT. "
    "pump и dump по 14 закрытым дням, от открытия до закрытия.",
]
table(
    "Отбор",
    "symbol vst pump dump vol24 median_daily_vol_usdt spike range_max range_med atr_pct_15m ticks1",
    read("alts"),
)
plans = read("plans")
zones = read("zones")
traces = read("traces")
lines.extend(
    [
        "",
        "## Планы, причины и зоны 15m",
        "",
        "Для каждой монеты указаны исходы по когортам и две частые причины Profile на 15m. "
        "В последнем столбце приведены все зоны по состояниям и последняя база с POC.",
        "",
        "Монета | Profile | Legacy | Решения | Зоны и последняя база",
        "--- | --- | --- | --- | ---",
    ]
)


def counts(a, n=None):
    return ", ".join(f"{k} ×{v}" for k, v in Counter(a).most_common(n)) or "—"


for alt in read("alts"):
    s = alt["symbol"]

    def outcomes(c, s=s):
        return counts(r["status"] for r in plans if r["symbol"] == s and r["cohort"] == c)

    codes = [
        reason.get("code")
        for r in traces
        if r["symbol"] == s and r["tf"] == "15m"
        for reason in loads(r["reasons_json"])
        if reason.get("strategy") == "profile_strategy"
    ]
    selected = [z for z in zones if z["symbol"] == s and z["tf"] == "15m"]
    bases = [z for z in selected if z["kind"] in ("BASE", "MICRO_BASE")]
    desc = counts(z["state"] for z in selected)
    if bases:
        z = max(bases, key=lambda z: int(z["ts"]))
        desc += f" · {z['construct']} {z['state']} {z['length']} бар., POC {z['poc']}"
    lines.append(
        " | ".join([fmt(s), outcomes("profile_2026"), outcomes("legacy"), counts(codes, 2), desc])
    )
table(
    "Базы до 7 баров при росте за 24 бара от 20%",
    "symbol tf construct state length poc move24bars",
    (
        z
        for z in zones
        if int(z["length"]) <= 7
        and float(z["move24bars"]) >= 20
        and z["kind"] in ("BASE", "MICRO_BASE")
    ),
)
lines.extend(
    [
        "",
        "Доля сигналов в процентах обозначена hit, доля монет с хотя бы одним касанием — coins. "
        "Все амплитуды в процентах от закрытия сигнальной свечи. "
        "В таблицах отсутствуют комбинации без полных окон.",
    ]
)
for tf in ("15m", "1h"):
    for n in ("6", "12", "24"):
        table(
            f"{tf} · {n} баров",
            "group grade side count coins hit1 hit2 hit3 hit5 coins1 coins2 "
            "coins3 coins5 mfe med_mfe mae med_mae before1 max_before1",
            sorted(
                [
                    r
                    for r in read("peak")
                    if r["tf"] == tf
                    and r["n"] == n
                    and ("/" not in r["group"] or r["group"].startswith("SKYAI/"))
                ],
                key=lambda r: (r["group"], r["side"], r["grade"]),
            ),
        )
(out / "alt_review.md").write_text("\n".join(lines) + "\n")
