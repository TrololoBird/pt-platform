window.PTSignalStats = (() => {
  const pct = n => Number.isFinite(n) ? n.toFixed(1) + "%" : "—";
  const adverse = n => Number.isFinite(n) ? n.toFixed(2) + "R" : "—";
  const signed = (n, digits = 2) => Number.isFinite(n)
    ? (n > 0 ? "+" : "") + n.toFixed(digits) + "R" : "—";
  const escapeHtml = s => String(s ?? "—").replaceAll("&", "&amp;").replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;").replaceAll('"', "&quot;").replaceAll("'", "&#39;");
  const count = n => Number.isSafeInteger(n) && n >= 0 ? String(n) : "—";
  const decimal = n => Number.isFinite(n) ? n.toFixed(2) : "—";

  function badge(status, result, tp1, conflict, omsResult, omsBeHit) {
    const labels = {
      PENDING: "Ожидает входа", CANCELLED_BEFORE_FILL: "Отменён до входа", EXPIRED_NO_FILL: "Не забран", ACTIVE: "В работе",
      HIT_TP: "TP ✓", HIT_SL: "SL ✗", EXPIRED_OPEN: "По сроку", INCOMPLETE: "Неполные данные",
    };
    const value = Number.isFinite(result) ? " " + signed(result, 1) : "";
    const tone = result > 0 ? "tag-bull" : result < 0 ? "tag-bear" : "";
    const omsDiff = Number.isFinite(omsResult) && (!Number.isFinite(result) || Math.abs(omsResult - result) > 1e-6);
    return `<span class="outcome ${tone}">${(Object.hasOwn(labels, status) ? labels[status] : null) || "—"}${value}</span>` +
      (omsDiff ? ` <span class="tag-bull">OMS ${escapeHtml(signed(omsResult, 1))}</span>` : "") +
      (omsBeHit ? ' <span class="tag-bull">БУ ✓</span>' : tp1 ? ' <span class="tag-bull">TP1 ✓</span>' : "") +
      (conflict ? ' <span class="tag-warn">спорная свеча</span>' : "");
  }

  function summary(s) {
    const kpis = [
      ["Всего сигналов", count(s.total_signals)],
      ["Взято в работу (Fill %)", count(s.filled_count) + " · " + pct(s.fill_rate_pct)],
      ["В работе", count(s.active_count)],
      ["Winrate (TP/SL)", pct(s.winrate_pct)],
      ["Итого R (Static Full)", signed(s.total_net_r)],
      ["Итого R (OMS 50% TP1 + БУ)", signed(s.oms_total_net_r)],
      ["Ср. R / сд.", signed(s.avg_net_r) + " / " + signed(s.oms_avg_net_r)],
      ["Дошли до TP1 / БУ", count(s.tp1_hit_count) + " · " + pct(s.tp1_rate_pct) + " (БУ " + count(s.oms_be_saved_count) + ")"],
      ["Ср. MFE / MAE", signed(s.avg_mfe_r) + " / " + adverse(s.avg_mae_r)],
    ];
    return '<div class="stats-kpis">' + kpis.map(([title, value]) =>
      `<div><span>${title}</span><strong>${escapeHtml(value)}</strong></div>`).join("") + '</div>' +
      `<div class="stats-detail">Ожидают ${count(s.pending_count)} · Отменены до входа ${count(s.cancelled_before_fill_count)} · ` +
      `Не забраны ${count(s.expired_no_fill_count)} · Неполные данные ${count(s.incomplete_count)} · ` +
      `Закрыты ${count(s.closed_count)} (TP ${count(s.tp_count)} / SL ${count(s.sl_count)}) · ` +
      `Охват OMS ${count(s.oms_covered_count)}` +
      (Number.isSafeInteger(s.oms_covered_count) && s.oms_covered_count < s.closed_count
        ? ` (парный Static: ${escapeHtml(signed(s.oms_paired_static_net_r))}, ` +
          `PF ${decimal(s.oms_paired_static_profit_factor_r)})`
        : "") + " · " +
      `Проверка закрытых · 5m ${count(s.five_minute_count)} / родной ТФ ${count(s.native_count)} · ` +
      (Number.isSafeInteger(s.closed_count) && s.closed_count < 30 ? '<span class="tag-warn">Малая выборка · менее 30 закрытых</span> · ' : "") +
      (!Number.isSafeInteger(s.excursion_count)
        ? '<span class="tag-warn">Старый API: единицы MFE/MAE могут быть смешаны; значения не подтверждены</span> · '
        : s.closed_count > s.excursion_count
          ? `<span class="tag-warn">MFE/MAE: ${count(s.excursion_count)} закрытых в ценовых единицах; ${count(s.closed_count - s.excursion_count)} неподтверждённых исключено из среднего</span> · ` : "") +
      `Спорные свечи ${count(s.same_bar_conflict_count)} · PF Static ${decimal(s.profit_factor_r)} · PF OMS ${decimal(s.oms_profit_factor_r)} · Модели: Static Full и OMS (50% TP1 + БУ)</div>`;
  }

  function groups(rows, title, trEnum, pf = true) {
    const body = rows.map(r => {
      const omsCell = r.oms_covered === 0 ? "—" : signed(r.oms_total_net_r);
      return `<tr><td>${escapeHtml(trEnum(r.key))}</td>
      <td>${count(r.filled)}</td><td>${count(r.closed)}</td><td>${pct(r.winrate_pct)}</td>
      <td>${escapeHtml(signed(r.total_net_r))}</td><td>${escapeHtml(omsCell)}</td>${pf ? `<td>${decimal(r.profit_factor_r)}</td>` : ""}<td>${signed(r.avg_mfe_r)}</td></tr>`;
    }).join("");
    return `<table><thead><tr><th>${escapeHtml(title)}</th><th>Взято</th><th>Закр.</th><th>WR</th>
      <th>Static R</th><th>OMS R</th>${pf ? "<th>PF</th>" : ""}<th>MFE</th></tr></thead><tbody>${body ||
      `<tr><td colspan="${pf ? 8 : 7}" class="empty-muted">Нет входов</td></tr>`}</tbody></table>`;
  }

  function recent(items, { shortTicker, fmtTs, trEnum, signalPrice }) {
    const body = items.map((s, i) => `<tr class="clickable" tabindex="0" data-item="${i}">
      <td><strong>${escapeHtml(shortTicker(s.symbol))}</strong> · ${escapeHtml(s.tf)}</td>
      <td class="${s.direction === "LONG" ? "tag-bull" : "tag-bear"}">${escapeHtml(s.direction)}</td>
      <td>${escapeHtml(trEnum(s.entry_mode))} · ${escapeHtml(trEnum(s.structure_type))}</td>
      <td>${badge(s.status, s.result_r, s.tp1_hit, s.same_bar_conflict, s.oms_result_r, s.oms_be_hit)}</td>
      <td>${[s.entry_price, s.sl_price, s.tp_price].map(v => escapeHtml(signalPrice(s.symbol, v))).join(" / ")}</td>
      <td>${s.excursion_formula === "fee_denom"
        ? '<span class="tag-warn" title="История свечей неполна: пересчёт в ценовые единицы не подтверждён">Старые единицы</span>'
        : s.excursion_formula === "price_risk"
          ? signed(s.mfe_r) + " / " + adverse(s.mae_r)
          : '<span class="tag-warn">Формула не подтверждена</span>'}</td>
      <td>${escapeHtml(fmtTs(s.created_at_ms / 1000))}</td></tr>`).join("");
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
        period: controls.elements.period.value, tf: controls.elements.tf.value,
        bingx_only: controls.elements.bingx_only.checked, limit: 100,
      });
      try {
        const data = await apiJson("/api/signal-stats?" + params, { signal: ac.signal });
        if (ac.signal.aborted) return;
        items = data.items;
        const liquidity = { major: "BTC / ETH / SOL / BNB", "100M+": "≥ $100 млн",
          "25-100M": "$25–100 млн", "<25M": "< $25 млн", unknown: "Нет данных" };
        const targetSource = { SAME_TF_POC: "POC своего ТФ", HTF_POC: "POC старшего ТФ",
          PP: "ПП", UNKNOWN: "Нет данных" };
        const exchangeLabels = { BINGX: "BingX LIVE", BINANCE_ONLY: "Только Binance" };
        const squeezeLabels = { SQUEEZE: "Сжатие BB", NO_SQUEEZE: "Без сжатия", UNKNOWN: "Нет данных" };
        const trSafe = k => (format.trEnum ? format.trEnum(k) : String(k ?? "—"));
        const tfStructLabel = k => {
          const [tf, st] = String(k ?? "").split("|");
          return (tf === "1d" ? "1D" : tf) + " · " + trSafe(st);
        };
        root.innerHTML = summary(data.summary) + '<div class="stats-groups">' +
          groups(data.by_tf, "ТФ", k => k === "1d" ? "1D" : k) + groups(data.by_direction, "Сторона", trSafe) +
          groups(data.by_stop, "Стоп", k => k) +
          groups(data.by_liquidity, "Объём · 24ч", k => Object.hasOwn(liquidity, k) ? liquidity[k] : k) +
          groups(data.top_losers, "Топ убытков", format.shortTicker) +
          groups(data.top_winners, "Топ прибыли", format.shortTicker) +
          groups(data.by_structure, "Структура", trSafe) +
          groups(data.by_tf_structure || [], "ТФ × Структура", tfStructLabel) +
          groups(data.by_target_source || [], "Источник цели", k => Object.hasOwn(targetSource, k) ? targetSource[k] : k) +
          groups(data.by_exchange || [], "Биржа", k => Object.hasOwn(exchangeLabels, k) ? exchangeLabels[k] : k) +
          groups(data.by_bb_squeeze || [], "Сжатие BB (ТФ)", k => Object.hasOwn(squeezeLabels, k) ? squeezeLabels[k] : k) +
          groups(data.by_htf_1d_bb_squeeze || [], "Сжатие BB (1D)", k => Object.hasOwn(squeezeLabels, k) ? squeezeLabels[k] : k) +
          "</div>" + recent(items, format);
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
  return { badge, summary, mount };
})();
