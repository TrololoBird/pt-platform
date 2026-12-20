window.PTSignalStats = (() => {
  const pct = n => Number.isFinite(n) ? n.toFixed(1) + "%" : "—";
  const signed = (n, digits = 2) => Number.isFinite(n)
    ? (n > 0 ? "+" : "") + n.toFixed(digits) + "R" : "—";
  const escape = s => String(s).replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;");

  function badge(status, result, tp1, conflict) {
    const labels = {
      PENDING: "Ожидает", EXPIRED_NO_FILL: "Не забран", ACTIVE: "В работе",
      HIT_TP: "TP ✓", HIT_SL: "SL ✗", EXPIRED_OPEN: "По сроку",
    };
    const value = Number.isFinite(result) ? " " + signed(result, 1) : "";
    const tone = result > 0 ? "tag-bull" : result < 0 ? "tag-bear" : "";
    return `<span class="outcome ${tone}">${labels[status] || "—"}${value}</span>` +
      (tp1 ? ' <span class="tag-bull">TP1 ✓</span>' : "") +
      (conflict ? ' <span class="tag-warn">спорная свеча</span>' : "");
  }

  function summary(s) {
    const kpis = [
      ["Всего сигналов", s.total_signals],
      ["Взято в работу (Fill %)", s.filled_count + " · " + pct(s.fill_rate_pct)],
      ["В работе", s.active_count],
      ["Winrate (TP/SL)", pct(s.winrate_pct)],
      ["Итого R", signed(s.total_net_r)],
      ["Ср. R / сд.", signed(s.avg_net_r)],
      ["Дошли до TP1", s.tp1_hit_count + " · " + pct(s.tp1_rate_pct)],
      ["Ср. MFE / MAE", signed(s.avg_mfe_r) + " / " + signed(s.avg_mae_r)],
    ];
    return '<div class="stats-kpis">' + kpis.map(([title, value]) =>
      `<div><span>${title}</span><strong>${value}</strong></div>`).join("") + '</div>' +
      `<div class="stats-detail">Ожидают ${s.pending_count} · Не забраны ${s.expired_no_fill_count} · ` +
      `Закрыты ${s.closed_count} (TP ${s.tp_count} / SL ${s.sl_count} / по сроку ${s.expired_open_count}) · ` +
      `Проверка закрытых · 5m ${s.five_minute_count} / родной ТФ ${s.native_count} · ` +
      (s.closed_count < 30 ? '<span class="tag-warn">Малая выборка · менее 30 закрытых</span> · ' : "") +
      `Спорные свечи ${s.same_bar_conflict_count} · PF ${s.profit_factor_r?.toFixed(2) ?? "—"}</div>`;
  }

  function groups(rows, title, trEnum, pf = false) {
    const body = rows.map(r => `<tr><td>${escape(trEnum(r.key))}</td>
      <td>${r.filled}</td><td>${r.closed}</td><td>${pct(r.winrate_pct)}</td>
      <td>${signed(r.total_net_r)}</td>${pf ? `<td>${r.profit_factor_r?.toFixed(2) ?? "—"}</td>` : ""}<td>${signed(r.avg_mfe_r)}</td></tr>`).join("");
    return `<table><thead><tr><th>${title}</th><th>Взято</th><th>Закр.</th><th>WR</th>
      <th>Итог R</th>${pf ? "<th>PF</th>" : ""}<th>MFE</th></tr></thead><tbody>${body ||
      '<tr><td colspan="6" class="empty-muted">Нет входов</td></tr>'}</tbody></table>`;
  }

  function recent(items, { shortTicker, fmtTs, trEnum, signalPrice }) {
    const body = items.map((s, i) => `<tr class="clickable" tabindex="0" data-item="${i}">
      <td><strong>${escape(shortTicker(s.symbol))}</strong> · ${escape(s.tf)}</td>
      <td class="${s.direction === "LONG" ? "tag-bull" : "tag-bear"}">${escape(s.direction)}</td>
      <td>${escape(trEnum(s.entry_mode))} · ${escape(trEnum(s.structure_type))}</td>
      <td>${badge(s.status, s.result_r, s.tp1_hit, s.same_bar_conflict)}</td>
      <td>${[s.entry_price, s.sl_price, s.tp_price].map(v => signalPrice(s.symbol, v)).join(" / ")}</td>
      <td>${signed(s.mfe_r)} / ${signed(s.mae_r)}</td>
      <td>${fmtTs(s.created_at_ms / 1000)}</td></tr>`).join("");
    return `<table class="stats-items"><caption>Последние сигналы · в работе и закрытые</caption>
      <thead><tr><th>Монета · ТФ</th><th>Сторона</th><th>Вход · Структура</th><th>Отработка</th>
      <th>Вход / SL / TP</th><th>MFE / MAE</th><th>Публикация (UTC)</th></tr></thead>
      <tbody>${body || '<tr><td colspan="7" class="empty-muted">Нет сигналов с входом</td></tr>'}</tbody></table>`;
  }

  function mount({ apiJson, openSignal, ...format }) {
    const root = document.getElementById("stats-content");
    const controls = document.getElementById("stats-controls");
    let items = [];
    let request;
    async function load(refresh = false) {
      request?.abort();
      const ac = request = new AbortController();
      if (!refresh) root.textContent = "Загрузка статистики…";
      const params = new URLSearchParams({
        cohort: controls.elements.cohort.value,
        period: controls.elements.period.value, tf: controls.elements.tf.value,
        vst_only: controls.elements.vst_only.checked, limit: 100,
      });
      try {
        const data = await apiJson("/api/signal-stats?" + params, { signal: ac.signal });
        if (ac.signal.aborted) return;
        items = data.items;
        const liquidity = { major: "BTC / ETH / SOL / BNB", "100M+": "≥ $100 млн",
          "25-100M": "$25–100 млн", "<25M": "< $25 млн", unknown: "Мало данных" };
        root.innerHTML = summary(data.summary) + '<div class="stats-groups">' +
          groups(data.by_entry_mode.filter(r => r.key !== "MARKET_REACTION" || r.filled > 0), "По типу входа", format.trEnum, true) +
          groups(data.by_tf, "ТФ", format.trEnum) + groups(data.by_direction, "Сторона", format.trEnum) +
          groups(data.by_stop, "Стоп", k => k) +
          groups(data.by_liquidity, "Объём · 14д", k => liquidity[k]) +
          groups(data.top_losers, "Топ убытков", format.shortTicker) +
          groups(data.top_winners, "Топ прибыли", format.shortTicker) +
          groups(data.by_structure, "Структура", format.trEnum) + "</div>" + recent(items, format);
      } catch (err) {
        if (ac.signal.aborted) return;
        root.textContent = "Статистика недоступна · " + err.message;
      }
    }
    controls.addEventListener("change", () => load());
    function open(event) {
      const row = event.target.closest("[data-item]");
      if (row) openSignal(items[row.dataset.item]);
    }
    root.addEventListener("click", open);
    root.addEventListener("keydown", e => { if (e.key === "Enter") open(e); });
    return load;
  }
  return { badge, mount };
})();
