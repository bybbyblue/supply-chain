/* ==========================================================================
   public/app.js
   SAP S/4HANA Supply Chain Lakehouse — Executive Control Tower Frontend
   ========================================================================== */

const VIEW_META = {
  "view-overview": {
    title: "Executive Supply Chain Overview",
    subtitle: "End-to-End SAP MM/SD Inventory Health, ML Forecast Accuracy & Automated Replenishment"
  },
  "view-mrp": {
    title: "MRP Stock Position & Auto-PR Workbench (MD04 / ME54N / ME59N)",
    subtitle: "Stochastic Safety Stock Simulation & Live Purchase Requisition to Purchase Order Workflow"
  },
  "view-forecast": {
    title: "Demand Forecasting & Temporal Backtesting Lab",
    subtitle: "30-Day Production Forecast comparing Baseline 7D Moving Average vs Holt-Winters + Payday Feature Model"
  },
  "view-governance": {
    title: "Medallion Lakehouse & Data Governance Center",
    subtitle: "Bronze-to-Gold Row Lineage, Vendor OTIF Analytics, MARD/MSEG Reconciliation & Quarantine Audit Trail"
  },
  "view-explorer": {
    title: "SAP ERP Table & Gold Analytical View Explorer (SE16N)",
    subtitle: "Inspect live conformed SAP tables (MARA, MARC, MARD, VBAK/VBAP, EKKO/EKPO, MSEG, EBAN)"
  }
};

const appState = {
  activeView: "view-overview",
  selectedForecastKey: "MAT-1001|1000",
  selectedExplorerTable: "silver_mara"
};

function fmtNum(val, decimals = 0) {
  const n = Number(val);
  if (!Number.isFinite(n)) return "-";
  return n.toLocaleString("en-US", { minimumFractionDigits: decimals, maximumFractionDigits: decimals });
}

function fmtThb(val) {
  const n = Number(val);
  if (!Number.isFinite(n)) return "-";
  return `THB ${n.toLocaleString("en-US", { minimumFractionDigits: 0, maximumFractionDigits: 0 })}`;
}

function escapeHtml(str) {
  return String(str ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

// Safe JS string argument inside an inline HTML event handler (onclick="fn(...)").
// HTML entities are decoded BEFORE the JS runs, so escapeHtml alone cannot protect a JS string literal;
// JSON.stringify produces a properly escaped JS literal, then escapeHtml protects the attribute boundary.
function jsArg(value) {
  return escapeHtml(JSON.stringify(String(value ?? "")));
}

function showToast(msg) {
  const el = document.getElementById("toast");
  el.textContent = msg;
  el.classList.remove("hidden");
  clearTimeout(window.__toastTimer);
  window.__toastTimer = setTimeout(() => el.classList.add("hidden"), 4000);
}

function renderStatusBadge(status) {
  switch (status) {
    case "CRITICAL_STOCKOUT_RISK":
      return `<span class="badge badge-critical">Critical Stockout Risk</span>`;
    case "BELOW_ROP":
      return `<span class="badge badge-warn">Below Reorder Point</span>`;
    case "EXCESS_OVERSTOCK":
      return `<span class="badge badge-info">Excess Overstock</span>`;
    default:
      return `<span class="badge badge-ok">Healthy Stock</span>`;
  }
}

function renderFrgkzBadge(frgkz, convertedEbeln) {
  if (frgkz === "N") return `<span class="badge badge-warn">Pending Release (N)</span>`;
  if (frgkz === "R") return `<span class="badge badge-rose">Released (R)</span>`;
  return `<span class="badge badge-ok">Converted to ${escapeHtml(convertedEbeln || "PO")}</span>`;
}

// ==========================================================================
// Navigation
// ==========================================================================

window.switchView = async function (viewId) {
  appState.activeView = viewId;
  document.querySelectorAll(".view-section").forEach(s => s.classList.toggle("active", s.id === viewId));
  document.querySelectorAll(".nav-item").forEach(b => b.classList.toggle("active", b.dataset.view === viewId));

  const meta = VIEW_META[viewId];
  if (meta) {
    document.getElementById("topbarTitle").textContent = meta.title;
    document.getElementById("topbarSubtitle").textContent = meta.subtitle;
  }

  if (viewId === "view-overview") await loadOverview();
  if (viewId === "view-mrp") await Promise.all([loadMrpInventory(), loadPrTable()]);
  if (viewId === "view-forecast") await loadForecastView();
  if (viewId === "view-governance") await loadGovernanceView();
  if (viewId === "view-explorer") await loadExplorerView();
};

document.querySelectorAll(".nav-item").forEach(btn => {
  btn.addEventListener("click", () => switchView(btn.dataset.view));
});

// ==========================================================================
// VIEW 1: Executive Overview
// ==========================================================================

async function loadOverview() {
  const res = await fetch("/api/overview");
  const data = await res.json();
  const { latestRun, runHistory, kpis, abcXyzCells, plantBreakdown, topRiskItems } = data;

  if (latestRun) {
    document.getElementById("sidebarBatchId").textContent = latestRun.batch_id.slice(-11);
    document.getElementById("topDqPill").textContent = `DQ Pass Rate: ${latestRun.dq_pass_rate_pct}%`;
  }
  if (kpis.end_date) {
    document.getElementById("sidebarAsOfDate").textContent = kpis.end_date;
  }

  document.getElementById("kpiInvValue").textContent = fmtThb(kpis.total_inventory_value_thb);
  document.getElementById("kpiInvSub").textContent = `${kpis.total_sku_plants} active SKU-Plants | Avg DoS: ${kpis.avg_days_of_supply}d`;

  const actionTotal = (kpis.critical_count || 0) + (kpis.below_rop_count || 0);
  document.getElementById("kpiRiskCount").textContent = `${actionTotal} SKUs`;
  document.getElementById("kpiRiskSub").textContent = `${kpis.critical_count} Critical, ${kpis.below_rop_count} Below ROP | ${kpis.auto_mrp_prs} Auto-PRs in EBAN`;

  document.getElementById("kpiMlWape").textContent = `${kpis.avg_ml_wape}%`;
  document.getElementById("kpiMlImprove").textContent = `+${kpis.avg_improvement_pct}% vs Baseline (${kpis.avg_baseline_wape}% WAPE) | Won ${kpis.ml_wins}/${kpis.models_evaluated}`;

  document.getElementById("kpiRevenue").textContent = fmtThb(kpis.total_180d_revenue_thb);
  document.getElementById("kpiOrdersSub").textContent = `${fmtNum(kpis.total_sales_orders)} Sales Orders (${kpis.start_date} to ${kpis.end_date})`;

  // Priority Risk Table
  document.getElementById("overviewRiskBody").innerHTML = topRiskItems
    .map(
      r => `
      <tr>
        <td>
          <div class="mono" style="font-weight:600;color:var(--brand-primary)">${escapeHtml(r.matnr)}</div>
          <div style="font-size:0.76rem;color:var(--text-secondary)">${escapeHtml(r.maktx)}</div>
        </td>
        <td class="mono">${escapeHtml(r.werks)}</td>
        <td><span class="badge badge-neutral mono">${r.abc_class}${r.xyz_class}</span></td>
        <td class="num mono">${fmtNum(r.labst_unrestricted)} ${escapeHtml(r.meins)}</td>
        <td class="num mono">${fmtNum(r.dynamic_minbe)}</td>
        <td class="num mono">${fmtNum(r.days_of_supply, 1)}d</td>
        <td>${renderStatusBadge(r.stock_status)}</td>
      </tr>
    `
    )
    .join("");

  // ABC-XYZ 3x3 Matrix
  const cellMap = new Map(abcXyzCells.map(c => [`${c.abc_class}${c.xyz_class}`, c]));
  const abcLabels = [
    { key: "A", sub: "Top 70% Rev" },
    { key: "B", sub: "Next 20% Rev" },
    { key: "C", sub: "Bottom 10%" }
  ];
  const xyzCols = ["X", "Y", "Z"];

  let matrixHtml = `
    <div class="matrix-head">Pareto / CV</div>
    <div class="matrix-head">X &bull; Stable</div>
    <div class="matrix-head">Y &bull; Moderate</div>
    <div class="matrix-head">Z &bull; Volatile</div>
  `;

  for (const row of abcLabels) {
    matrixHtml += `<div class="matrix-row-label">Class ${row.key}<span>${row.sub}</span></div>`;
    for (const col of xyzCols) {
      const code = `${row.key}${col}`;
      const info = cellMap.get(code) || { sku_count: 0, inv_value_thb: 0 };
      const tierClass = row.key === "A" ? "tier-high" : row.key === "B" ? "tier-mid" : "";
      matrixHtml += `
        <div class="matrix-cell ${tierClass}">
          <div class="matrix-cell-code mono">${code}</div>
          <div class="matrix-cell-count mono">${info.sku_count}</div>
          <div class="matrix-cell-val">${fmtThb(info.inv_value_thb)}</div>
        </div>
      `;
    }
  }
  document.getElementById("abcXyzMatrix").innerHTML = matrixHtml;

  // Plant Breakdown
  document.getElementById("overviewPlantBody").innerHTML = plantBreakdown
    .map(
      p => `
      <tr>
        <td>
          <div class="mono" style="font-weight:600">${escapeHtml(p.werks)}</div>
          <div style="font-size:0.76rem;color:var(--text-secondary)">${escapeHtml(p.plant_name)}</div>
        </td>
        <td class="num mono">${p.sku_count}</td>
        <td class="num mono">${fmtThb(p.inv_value_thb)}</td>
        <td class="num mono">${fmtNum(p.avg_dos, 1)} days</td>
        <td class="num">
          ${p.action_required_count > 0 ? `<span class="badge badge-critical">${p.action_required_count} Alert</span>` : `<span class="badge badge-ok">0</span>`}
        </td>
      </tr>
    `
    )
    .join("");

  // Pipeline Run History
  document.getElementById("overviewRunsBody").innerHTML = runHistory
    .map(
      run => `
      <tr>
        <td class="mono" style="font-size:0.76rem">${escapeHtml(run.batch_id)}</td>
        <td class="num mono">${fmtNum(run.bronze_rows)}</td>
        <td class="num mono">${run.quarantined_rows}</td>
        <td class="num mono">${run.auto_pr_generated}</td>
        <td><span class="badge badge-ok mono">${run.dq_pass_rate_pct}%</span></td>
      </tr>
    `
    )
    .join("");
}

// ==========================================================================
// VIEW 2: MRP Stock Position & Auto-PR Workbench
// ==========================================================================

async function loadMrpInventory() {
  const werks = document.getElementById("filterPlant").value;
  const status = document.getElementById("filterStatus").value;
  const serviceLevel = document.getElementById("simServiceLevel").value;
  const leadTimeShock = document.getElementById("simLeadShock").value;

  const url = `/api/mrp/inventory?werks=${encodeURIComponent(werks)}&status=${encodeURIComponent(status)}&serviceLevel=${encodeURIComponent(serviceLevel)}&leadTimeShock=${encodeURIComponent(leadTimeShock)}`;
  const res = await fetch(url);
  const data = await res.json();

  const simBadge = document.getElementById("simBadge");
  if (data.simulation.isSimulated) {
    simBadge.className = "badge badge-rose";
    simBadge.textContent = `Simulated: SL ${(data.simulation.serviceLevel * 100).toFixed(0)}% | LT +${data.simulation.leadTimeShock}d`;
  } else {
    simBadge.className = "badge badge-neutral";
    simBadge.textContent = "Live MRP Snapshot (SL 95%)";
  }

  document.getElementById("mrpInventoryBody").innerHTML = data.items
    .map(
      r => `
      <tr>
        <td>
          <div class="mono" style="font-weight:600;color:var(--brand-primary)">${escapeHtml(r.matnr)}</div>
          <div style="font-size:0.76rem;color:var(--text-secondary)">${escapeHtml(r.maktx)}</div>
        </td>
        <td class="mono">${escapeHtml(r.werks)}</td>
        <td><span class="badge badge-neutral mono">${r.abc_class}${r.xyz_class}</span></td>
        <td class="num mono" style="font-weight:600">${fmtNum(r.labst_unrestricted)}</td>
        <td class="num mono">${fmtNum(r.open_po_qty)}</td>
        <td class="num mono">${fmtNum(r.open_pr_qty)}</td>
        <td class="num mono" style="font-weight:700">${fmtNum(r.net_available_qty)}</td>
        <td class="num mono">${fmtNum(r.static_eisbe)} / <strong style="color:var(--brand-primary)">${fmtNum(r.dynamic_eisbe)}</strong></td>
        <td class="num mono" style="font-weight:700">${fmtNum(r.dynamic_minbe)}</td>
        <td class="num mono">${fmtNum(r.days_of_supply, 1)}d</td>
        <td>${renderStatusBadge(r.stock_status)}</td>
      </tr>
    `
    )
    .join("");
}

async function loadPrTable() {
  const res = await fetch("/api/pr");
  const data = await res.json();

  document.getElementById("prTableBody").innerHTML = data.requisitions
    .map(pr => {
      const sourceBadge =
        pr.estkz === "B"
          ? `<span class="badge badge-rose mono">Auto-MRP (B)</span>`
          : `<span class="badge badge-neutral mono">Manual (R)</span>`;

      let actionBtn = `<span style="color:var(--text-muted);font-size:0.76rem;">Completed</span>`;
      if (pr.frgkz === "N") {
        actionBtn = `<button type="button" class="btn btn-outline-rose btn-sm" onclick="releasePr(${jsArg(pr.banfn)})">Release (ME54N)</button>`;
      } else if (pr.frgkz === "R") {
        actionBtn = `<button type="button" class="btn btn-primary btn-sm" onclick="convertPrToPo(${jsArg(pr.banfn)})">Convert PO (ME59N)</button>`;
      }

      return `
        <tr>
          <td class="mono" style="font-weight:600">${escapeHtml(pr.banfn)}</td>
          <td>${sourceBadge}</td>
          <td>
            <div class="mono" style="font-weight:600">${escapeHtml(pr.matnr)}</div>
            <div style="font-size:0.74rem;color:var(--text-secondary)">${escapeHtml(pr.maktx)}</div>
          </td>
          <td class="mono">${escapeHtml(pr.werks)}</td>
          <td>
            <div class="mono" style="font-size:0.76rem">${escapeHtml(pr.lifnr)}</div>
            <div style="font-size:0.74rem;color:var(--text-secondary)">${escapeHtml(pr.vendor_name)}</div>
          </td>
          <td class="num mono" style="font-weight:700">${fmtNum(pr.menge)} ${escapeHtml(pr.meins)}</td>
          <td class="num mono">${fmtThb(pr.est_netwr)}</td>
          <td class="mono">${escapeHtml(pr.lfdat)}</td>
          <td>${renderFrgkzBadge(pr.frgkz, pr.converted_ebeln)}</td>
          <td>${actionBtn}</td>
        </tr>
      `;
    })
    .join("");
}

window.releasePr = async function (banfn) {
  const res = await fetch(`/api/pr/${encodeURIComponent(banfn)}/release`, { method: "POST" });
  const data = await res.json();
  if (!res.ok) return showToast(data.error || "Failed to release PR");
  showToast(data.message);
  await Promise.all([loadPrTable(), loadMrpInventory()]);
};

window.convertPrToPo = async function (banfn) {
  const res = await fetch(`/api/pr/${encodeURIComponent(banfn)}/convert-po`, { method: "POST" });
  const data = await res.json();
  if (!res.ok) return showToast(data.error || "Failed to convert PR to PO");
  showToast(data.message);
  await Promise.all([loadPrTable(), loadMrpInventory(), loadOverview()]);
};

["filterPlant", "filterStatus", "simServiceLevel", "simLeadShock"].forEach(id => {
  document.getElementById(id).addEventListener("change", loadMrpInventory);
});

// ==========================================================================
// VIEW 3: Demand Forecasting Lab (SVG Dual-Line + 95% CI Chart)
// ==========================================================================

async function loadForecastView() {
  const [matnr, werks] = appState.selectedForecastKey.split("|");
  const res = await fetch(`/api/forecast?matnr=${encodeURIComponent(matnr)}&werks=${encodeURIComponent(werks)}`);
  const data = await res.json();

  const selectEl = document.getElementById("forecastSkuSelect");
  if (selectEl.options.length === 0) {
    selectEl.innerHTML = data.catalog
      .map(
        c => `<option value="${escapeHtml(`${c.matnr}|${c.werks}`)}">${escapeHtml(c.matnr)} [Plant ${escapeHtml(c.werks)}] — ${escapeHtml(c.maktx)} (${c.abc_class}${c.xyz_class})</option>`
      )
      .join("");
  }
  selectEl.value = `${data.selected.matnr}|${data.selected.werks}`;

  const bt = data.backtest;
  if (bt) {
    document.getElementById("fcWinnerBadge").textContent = `Selected: ${bt.winning_model}`;
    document.getElementById("fcMlWape").textContent = `${bt.ml_wape}%`;
    document.getElementById("fcBaselineWapeSub").textContent = `Baseline 7D MA WAPE: ${bt.baseline_wape}%`;
    document.getElementById("fcImprovePct").textContent = `${bt.improvement_pct >= 0 ? "+" : ""}${bt.improvement_pct}%`;
    document.getElementById("fcRmseSub").textContent = `ML RMSE ${bt.ml_rmse} vs Baseline ${bt.baseline_rmse}`;
    document.getElementById("fcPaydayLift").textContent = `+${bt.payday_lift} units/day`;
    document.getElementById("fcParams").textContent = `${bt.alpha_param} / ${bt.beta_param} / ${bt.gamma_param}`;
  }

  document.getElementById("fcChartTitle").textContent =
    `${data.selected.matnr} (Plant ${data.selected.werks}) — ${data.selected.maktx}`;

  renderForecastSvgChart(data.history, data.forecasts);

  document.getElementById("backtestLeaderboardBody").innerHTML = data.allBacktests
    .map(
      b => `
      <tr style="cursor:pointer" onclick="selectForecastSku(${jsArg(b.matnr)},${jsArg(b.werks)})">
        <td>
          <div class="mono" style="font-weight:600;color:var(--brand-primary)">${escapeHtml(b.matnr)}</div>
          <div style="font-size:0.74rem;color:var(--text-secondary)">${escapeHtml(b.maktx)}</div>
        </td>
        <td class="mono">${escapeHtml(b.werks)}</td>
        <td><span class="badge badge-neutral mono">${b.abc_class}${b.xyz_class}</span></td>
        <td class="num mono">${b.baseline_wape}%</td>
        <td class="num mono" style="font-weight:700;color:var(--status-ok-text)">${b.ml_wape}%</td>
        <td class="num mono">${b.baseline_rmse}</td>
        <td class="num mono">${b.ml_rmse}</td>
        <td class="num"><span class="badge ${b.improvement_pct >= 0 ? "badge-ok" : "badge-warn"} mono">${b.improvement_pct >= 0 ? "+" : ""}${b.improvement_pct}%</span></td>
        <td style="font-size:0.78rem">${escapeHtml(b.winning_model)}</td>
      </tr>
    `
    )
    .join("");
}

window.selectForecastSku = async function (matnr, werks) {
  appState.selectedForecastKey = `${matnr}|${werks}`;
  await loadForecastView();
  window.scrollTo({ top: 0, behavior: "smooth" });
};

document.getElementById("forecastSkuSelect").addEventListener("change", e => {
  appState.selectedForecastKey = e.target.value;
  loadForecastView();
});

function renderForecastSvgChart(history, forecasts) {
  const container = document.getElementById("forecastChartContainer");
  const totalPts = history.length + forecasts.length;
  if (totalPts === 0) {
    container.innerHTML = "<p>No forecast points available.</p>";
    return;
  }

  const width = 980;
  const height = 320;
  const pad = { top: 20, right: 24, bottom: 38, left: 48 };
  const plotW = width - pad.left - pad.right;
  const plotH = height - pad.top - pad.bottom;

  const allY = [
    ...history.map(h => h.order_qty),
    ...forecasts.map(f => f.upper_ci_95),
    ...forecasts.map(f => f.baseline_ma_qty)
  ];
  const yMax = Math.ceil(Math.max(...allY, 10) * 1.12);
  const yMin = 0;

  const xPos = idx => pad.left + (idx / Math.max(1, totalPts - 1)) * plotW;
  const yPos = val => pad.top + plotH - ((val - yMin) / Math.max(1, yMax - yMin)) * plotH;

  // Grid lines (5 horizontal ticks)
  let gridSvg = "";
  for (let i = 0; i <= 4; i++) {
    const val = Math.round((yMax / 4) * i);
    const y = yPos(val);
    gridSvg += `
      <line x1="${pad.left}" y1="${y}" x2="${width - pad.right}" y2="${y}" stroke="#EFE4E7" stroke-width="1" />
      <text x="${pad.left - 8}" y="${y + 4}" text-anchor="end" font-size="11" fill="#8C777D" font-family="JetBrains Mono, monospace">${val}</text>
    `;
  }

  // Forecast Split Divider Line
  const splitX = xPos(history.length - 1);
  const dividerSvg = `
    <rect x="${splitX}" y="${pad.top}" width="${width - pad.right - splitX}" height="${plotH}" fill="#FCF7EE" opacity="0.65" />
    <line x1="${splitX}" y1="${pad.top}" x2="${splitX}" y2="${pad.top + plotH}" stroke="#C86B81" stroke-dasharray="4 4" stroke-width="1.5" />
    <text x="${splitX + 8}" y="${pad.top + 14}" font-size="11" font-weight="600" fill="#9E3B53">30-Day Forecast Horizon &rarr;</text>
  `;

  // 95% Confidence Interval Band Polygon
  const upperPts = forecasts.map((f, i) => `${xPos(history.length + i).toFixed(1)},${yPos(f.upper_ci_95).toFixed(1)}`);
  const lowerPts = [...forecasts].reverse().map((f, i) => `${xPos(history.length + (forecasts.length - 1 - i)).toFixed(1)},${yPos(f.lower_ci_95).toFixed(1)}`);
  const ciPolygon = `<polygon points="${[...upperPts, ...lowerPts].join(" ")}" fill="rgba(158, 59, 83, 0.14)" />`;

  // Actual Demand Polyline
  const actualPath = history.map((h, i) => `${i === 0 ? "M" : "L"}${xPos(i).toFixed(1)},${yPos(h.order_qty).toFixed(1)}`).join(" ");

  // Baseline Moving Average Polyline (Rolling 7D on history + Baseline MA7 on horizon)
  const maPts = [
    ...history.map((h, i) => `${i === 0 ? "M" : "L"}${xPos(i).toFixed(1)},${yPos(h.rolling_7d_avg_qty).toFixed(1)}`),
    ...forecasts.map((f, i) => `L${xPos(history.length + i).toFixed(1)},${yPos(f.baseline_ma_qty).toFixed(1)}`)
  ].join(" ");

  // ML Forecast Polyline (anchored to last actual)
  const lastActual = history[history.length - 1];
  const mlPath = [
    `M${xPos(history.length - 1).toFixed(1)},${yPos(lastActual.order_qty).toFixed(1)}`,
    ...forecasts.map((f, i) => `L${xPos(history.length + i).toFixed(1)},${yPos(f.ml_forecast_qty).toFixed(1)}`)
  ].join(" ");

  // X-axis date labels (6 evenly spaced)
  const allDates = [...history.map(h => h.demand_date), ...forecasts.map(f => f.forecast_date)];
  let xLabelsSvg = "";
  const labelSteps = 6;
  for (let s = 0; s <= labelSteps; s++) {
    const idx = Math.round((s / labelSteps) * (totalPts - 1));
    xLabelsSvg += `<text x="${xPos(idx).toFixed(1)}" y="${height - 10}" text-anchor="middle" font-size="11" fill="#8C777D" font-family="JetBrains Mono, monospace">${allDates[idx].slice(5)}</text>`;
  }

  container.innerHTML = `
    <svg viewBox="0 0 ${width} ${height}" style="width:100%;height:auto;display:block;">
      ${gridSvg}
      ${dividerSvg}
      ${ciPolygon}
      <path d="${maPts}" fill="none" stroke="#D9A464" stroke-width="2" stroke-dasharray="5 3" />
      <path d="${actualPath}" fill="none" stroke="#4A353B" stroke-width="2" />
      <path d="${mlPath}" fill="none" stroke="#9E3B53" stroke-width="2.6" />
      ${xLabelsSvg}
    </svg>
  `;
}

// ==========================================================================
// VIEW 4: Lakehouse & Data Governance
// ==========================================================================

async function loadGovernanceView() {
  const res = await fetch("/api/governance");
  const data = await res.json();
  const { layerCounts, vendors, reconciliation, quarantineLogs } = data;

  document.getElementById("medallionFlowCards").innerHTML = `
    <div class="medallion-stage bronze">
      <h4>Bronze Layer (Raw SAP Staging)</h4>
      <div class="stage-metric-row"><span>Master Staging (MARA/MARC/MARD)</span><strong class="mono">${fmtNum(layerCounts.bronze.master_rows)}</strong></div>
      <div class="stage-metric-row"><span>Sales Order Items (VBAP)</span><strong class="mono">${fmtNum(layerCounts.bronze.vbak_vbap)}</strong></div>
      <div class="stage-metric-row"><span>Purchase Order Items (EKPO)</span><strong class="mono">${fmtNum(layerCounts.bronze.ekko_ekpo)}</strong></div>
      <div class="stage-metric-row"><span>Material Movements (MSEG)</span><strong class="mono">${fmtNum(layerCounts.bronze.mseg)}</strong></div>
    </div>
    <div class="medallion-stage silver">
      <h4>Silver Layer (Validated ERP Conformed)</h4>
      <div class="stage-metric-row"><span>Clean Sales Orders (O2C)</span><strong class="mono">${fmtNum(layerCounts.silver.sales_orders)}</strong></div>
      <div class="stage-metric-row"><span>Clean Purchase Orders (P2P)</span><strong class="mono">${fmtNum(layerCounts.silver.purchase_orders)}</strong></div>
      <div class="stage-metric-row"><span>Reconciled Movements (101/601)</span><strong class="mono">${fmtNum(layerCounts.silver.movements)}</strong></div>
      <div class="stage-metric-row"><span>Purchase Requisitions (EBAN)</span><strong class="mono">${fmtNum(layerCounts.silver.purchase_requisitions)}</strong></div>
    </div>
    <div class="medallion-stage gold">
      <h4>Gold Layer (Star Schema &amp; ML Marts)</h4>
      <div class="stage-metric-row"><span>Conformed dim_material</span><strong class="mono">${fmtNum(layerCounts.gold.dim_material)}</strong></div>
      <div class="stage-metric-row"><span>Daily Demand Fact Rows</span><strong class="mono">${fmtNum(layerCounts.gold.fact_daily_demand)}</strong></div>
      <div class="stage-metric-row"><span>30-Day Forecast Points</span><strong class="mono">${fmtNum(layerCounts.gold.forecasts_30d)}</strong></div>
      <div class="stage-metric-row"><span>MRP Inventory Positions</span><strong class="mono">${fmtNum(layerCounts.gold.inventory_snapshots)}</strong></div>
    </div>
  `;

  document.getElementById("govVendorBody").innerHTML = vendors
    .map(
      v => `
      <tr>
        <td>
          <div class="mono" style="font-weight:600">${escapeHtml(v.lifnr)}</div>
          <div style="font-size:0.75rem;color:var(--text-secondary)">${escapeHtml(v.name1)}</div>
        </td>
        <td class="num mono">${v.total_deliveries}</td>
        <td class="num mono">${v.avg_planned_lead_days}d</td>
        <td class="num mono" style="font-weight:600">${v.avg_actual_lead_days}d</td>
        <td class="num mono">&plusmn;${v.lead_time_std_days}d</td>
        <td class="num"><span class="badge ${v.otif_pct >= 75 ? "badge-ok" : v.otif_pct >= 50 ? "badge-warn" : "badge-critical"} mono">${v.otif_pct}%</span></td>
      </tr>
    `
    )
    .join("");

  document.getElementById("govReconBody").innerHTML = reconciliation
    .map(
      r => `
      <tr>
        <td>
          <div class="mono" style="font-weight:600">${escapeHtml(r.matnr)} / ${escapeHtml(r.werks)}</div>
          <div style="font-size:0.74rem;color:var(--text-secondary)">${escapeHtml(r.maktx)}</div>
        </td>
        <td class="num mono">${fmtNum(r.ledger_calculated_stock)}</td>
        <td class="num mono">${fmtNum(r.mard_labst_stock)}</td>
        <td class="num mono" style="font-weight:700;color:${r.variance_qty !== 0 ? "var(--status-critical-text)" : "var(--status-ok-text)"}">
          ${r.variance_qty > 0 ? "+" : ""}${fmtNum(r.variance_qty)}
        </td>
        <td><span class="badge ${r.reconciliation_status === "MATCHED" ? "badge-ok" : "badge-critical"}">${r.reconciliation_status}</span></td>
      </tr>
    `
    )
    .join("");

  document.getElementById("govQuarantineBody").innerHTML = quarantineLogs
    .map(
      q => `
      <tr>
        <td class="mono" style="font-size:0.75rem">${escapeHtml(q.batch_id)}</td>
        <td><span class="badge badge-neutral mono">${escapeHtml(q.source_table)}</span></td>
        <td class="mono">${escapeHtml(q.record_key)}</td>
        <td><span class="badge badge-critical mono">${escapeHtml(q.rule_code)}</span></td>
        <td style="font-size:0.79rem">${escapeHtml(q.reason)}</td>
      </tr>
    `
    )
    .join("");
}

// ==========================================================================
// VIEW 5: SAP ERP Table Explorer (SE16N)
// ==========================================================================

async function loadExplorerView() {
  const res = await fetch(`/api/sap-explorer?table=${encodeURIComponent(appState.selectedExplorerTable)}&limit=50`);
  const data = await res.json();

  const selectEl = document.getElementById("explorerTableSelect");
  if (selectEl.options.length === 0) {
    selectEl.innerHTML = data.availableTables
      .map(t => `<option value="${escapeHtml(t.name)}">[${escapeHtml(t.layer)}] ${escapeHtml(t.label)}</option>`)
      .join("");
  }
  selectEl.value = data.table;

  document.getElementById("explorerTableTitle").textContent = `${data.meta.label} — Showing top ${data.rows.length} of ${fmtNum(data.totalCount)} rows`;
  document.getElementById("explorerCountBadge").textContent = `${fmtNum(data.totalCount)} total rows`;

  document.getElementById("explorerThead").innerHTML = `<tr>${data.columns.map(c => `<th class="mono">${escapeHtml(c)}</th>`).join("")}</tr>`;
  document.getElementById("explorerTbody").innerHTML = data.rows
    .map(row => `<tr>${data.columns.map(c => `<td class="mono" style="font-size:0.76rem">${escapeHtml(row[c])}</td>`).join("")}</tr>`)
    .join("");
}

document.getElementById("explorerTableSelect").addEventListener("change", e => {
  appState.selectedExplorerTable = e.target.value;
  loadExplorerView();
});

// ==========================================================================
// Live Pipeline Trigger Button (MD01 + Medallion ETL)
// ==========================================================================

document.getElementById("runPipelineBtn").addEventListener("click", async () => {
  const btn = document.getElementById("runPipelineBtn");
  btn.disabled = true;
  btn.textContent = "Running Medallion ETL & MRP...";
  try {
    const res = await fetch("/api/pipeline/run", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ serviceLevel: Number(document.getElementById("simServiceLevel").value) || 0.95 })
    });
    const data = await res.json();
    if (!res.ok) throw new Error(data.error || "Pipeline execution failed");
    const r = data.report;
    showToast(`Pipeline ${r.batchId} complete: ${fmtNum(r.bronzeRows)} Bronze rows, ${r.quarantinedRows} DQ quarantined, ${r.autoPrGenerated} Auto-PRs created.`);
    await switchView(appState.activeView);
  } catch (err) {
    showToast(`Error: ${err.message}`);
  } finally {
    btn.disabled = false;
    btn.textContent = "Run Lakehouse Pipeline & MRP (MD01)";
  }
});

// Initial Bootstrap
loadOverview();
