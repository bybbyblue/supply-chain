// src/pipeline/runLakehousePipeline.js
// End-to-End Medallion Lakehouse Orchestrator:
// Bronze Ingest -> Data Quality Gate (Append-Only Audit Trail) -> Silver Conformance & Reconciliation
// -> Gold Star Schema -> ML Demand Forecasting & Backtesting -> SAP Stochastic MRP Auto-PR (EBAN)

const fs = require("node:fs");
const crypto = require("node:crypto");
const { initDatabase, DEFAULT_DB_PATH } = require("../db/database");
const {
  generateSapDataset,
  writeRawSapFiles,
  readRawSapFiles,
  DEFAULT_RAW_DIR,
  addDays
} = require("../generator/generateSapData");
const { backtestAndForecastSKU } = require("../ml/forecastEngine");
const { calculateStochasticMRP } = require("../ml/mrpEngine");

const PLANT_NAMES = {
  "1000": "Plant 1000 — Bangkok Distribution Hub",
  "2000": "Plant 2000 — Chonburi Regional DC"
};

function daysBetween(dateA, dateB) {
  const [ya, ma, da] = dateA.split("-").map(Number);
  const [yb, mb, db] = dateB.split("-").map(Number);
  const msA = Date.UTC(ya, ma - 1, da);
  const msB = Date.UTC(yb, mb - 1, db);
  return Math.round((msB - msA) / (1000 * 60 * 60 * 24));
}

function getDayOfWeek(dateStr) {
  const [y, m, d] = dateStr.split("-").map(Number);
  return new Date(Date.UTC(y, m - 1, d)).getUTCDay();
}

function makeBatchId() {
  const ts = new Date().toISOString().replace(/[-:T.Z]/g, "").slice(0, 14);
  return `batch_${ts}_${crypto.randomBytes(2).toString("hex")}`;
}

/**
 * Recompute Gold fact_inventory_position from current Silver MARD + Open POs + Open PRs + Forecasts
 * Called both at end of full pipeline and immediately after PR->PO conversion (ME59N)
 */
function refreshInventoryPosition(db, { asOfDate, serviceLevel = 0.95, leadTimeShock = 0 } = {}) {
  const effectiveDate =
    asOfDate ||
    (db.prepare("SELECT MAX(demand_date) AS d FROM fact_daily_demand").get()?.d) ||
    new Date().toISOString().slice(0, 10);

  const materials = db.prepare(`
    SELECT
      dm.matnr, dm.werks, dm.std_price, dm.plifz, dm.bstmi, dm.primary_lifnr,
      mc.eisbe AS static_eisbe, mc.minbe AS static_minbe,
      dv.avg_actual_lead_days, dv.lead_time_std_days
    FROM dim_material dm
    JOIN silver_marc mc ON dm.matnr = mc.matnr AND dm.werks = mc.werks
    LEFT JOIN dim_vendor dv ON dm.primary_lifnr = dv.lifnr
    ORDER BY dm.werks ASC, dm.matnr ASC
  `).all();

  const stockStmt = db.prepare(`
    SELECT
      COALESCE(SUM(labst), 0) AS labst,
      COALESCE(SUM(insme), 0) AS insme,
      COALESCE(SUM(speme), 0) AS speme
    FROM silver_mard
    WHERE matnr = ? AND werks = ?
  `);

  const openPoStmt = db.prepare(`
    SELECT COALESCE(SUM(menge), 0) AS open_po
    FROM silver_purchase_orders
    WHERE matnr = ? AND werks = ? AND (elikz IS NULL OR elikz = '')
  `);

  const openPrStmt = db.prepare(`
    SELECT COALESCE(SUM(menge), 0) AS open_pr
    FROM silver_purchase_requisitions
    WHERE matnr = ? AND werks = ? AND frgkz IN ('N', 'R')
  `);

  const forecastAvgStmt = db.prepare(`
    SELECT AVG(ml_forecast_qty) AS avg_fc
    FROM gold_demand_forecasts
    WHERE matnr = ? AND werks = ?
  `);

  const trailingDemandStmt = db.prepare(`
    SELECT order_qty
    FROM fact_daily_demand
    WHERE matnr = ? AND werks = ?
    ORDER BY demand_date DESC
    LIMIT 30
  `);

  // Out-of-sample forecast error of the champion model (selected on validation, scored on holdout)
  const forecastErrorStmt = db.prepare(`
    SELECT
      CASE WHEN winning_model LIKE 'Baseline%' THEN baseline_rmse ELSE ml_rmse END AS forecast_rmse
    FROM gold_model_backtest
    WHERE matnr = ? AND werks = ?
  `);

  const upsertPosStmt = db.prepare(`
    INSERT INTO fact_inventory_position (
      matnr, werks, as_of_date, labst_unrestricted, insme_quality, speme_blocked,
      open_po_qty, open_pr_qty, net_available_qty, avg_daily_forecast, demand_std_dev,
      planned_lead_days, actual_lead_mean, actual_lead_std,
      static_eisbe, dynamic_eisbe, static_minbe, dynamic_minbe,
      days_of_supply, inventory_value_thb, stock_status, recommended_pr_qty
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(matnr, werks) DO UPDATE SET
      as_of_date = excluded.as_of_date,
      labst_unrestricted = excluded.labst_unrestricted,
      insme_quality = excluded.insme_quality,
      speme_blocked = excluded.speme_blocked,
      open_po_qty = excluded.open_po_qty,
      open_pr_qty = excluded.open_pr_qty,
      net_available_qty = excluded.net_available_qty,
      avg_daily_forecast = excluded.avg_daily_forecast,
      demand_std_dev = excluded.demand_std_dev,
      planned_lead_days = excluded.planned_lead_days,
      actual_lead_mean = excluded.actual_lead_mean,
      actual_lead_std = excluded.actual_lead_std,
      static_eisbe = excluded.static_eisbe,
      dynamic_eisbe = excluded.dynamic_eisbe,
      static_minbe = excluded.static_minbe,
      dynamic_minbe = excluded.dynamic_minbe,
      days_of_supply = excluded.days_of_supply,
      inventory_value_thb = excluded.inventory_value_thb,
      stock_status = excluded.stock_status,
      recommended_pr_qty = excluded.recommended_pr_qty
  `);

  const results = [];

  for (const m of materials) {
    const stock = stockStmt.get(m.matnr, m.werks);
    const openPo = openPoStmt.get(m.matnr, m.werks).open_po;
    const openPr = openPrStmt.get(m.matnr, m.werks).open_pr;
    const fcAvg = forecastAvgStmt.get(m.matnr, m.werks)?.avg_fc || 10;

    // sigma_D for safety stock = std dev of FORECAST ERROR (holdout RMSE), not raw demand volatility.
    // Raw demand std includes predictable weekly/payday seasonality the forecast already explains,
    // so it would overstate safety stock. Falls back to trailing 30-day demand std if no backtest exists.
    const trailing = trailingDemandStmt.all(m.matnr, m.werks).map(r => Number(r.order_qty));
    const tMean = trailing.length ? trailing.reduce((s, x) => s + x, 0) / trailing.length : fcAvg;
    const tVar = trailing.length > 1
      ? trailing.reduce((s, x) => s + (x - tMean) ** 2, 0) / (trailing.length - 1)
      : 0;
    const forecastRmse = forecastErrorStmt.get(m.matnr, m.werks)?.forecast_rmse;
    const demandStd = Number((forecastRmse != null ? forecastRmse : Math.sqrt(tVar)).toFixed(2));

    const actualLeadMean = Number(Math.max(1, (m.avg_actual_lead_days || m.plifz) + leadTimeShock).toFixed(2));
    const actualLeadStd = Number((m.lead_time_std_days || 0.5).toFixed(2));

    const mrp = calculateStochasticMRP({
      labstUnrestricted: stock.labst,
      insmeQuality: stock.insme,
      spemeBlocked: stock.speme,
      openPoQty: openPo,
      openPrQty: openPr,
      avgDailyForecast: Number(fcAvg.toFixed(2)),
      demandStdDev: demandStd,
      actualLeadMean,
      actualLeadStd,
      minLotSize: m.bstmi,
      serviceLevel
    });

    const invValue = Number((stock.labst * m.std_price).toFixed(2));

    upsertPosStmt.run(
      m.matnr,
      m.werks,
      effectiveDate,
      mrp.labstUnrestricted,
      mrp.insmeQuality,
      mrp.spemeBlocked,
      mrp.openPoQty,
      mrp.openPrQty,
      mrp.netAvailableQty,
      Number(fcAvg.toFixed(2)),
      demandStd,
      m.plifz,
      actualLeadMean,
      actualLeadStd,
      m.static_eisbe,
      mrp.dynamicEisbe,
      m.static_minbe,
      mrp.dynamicMinbe,
      mrp.daysOfSupply,
      invValue,
      mrp.stockStatus,
      mrp.recommendedPrQty
    );

    results.push({ ...m, ...mrp, invValue, actualLeadMean, actualLeadStd, avgDailyForecast: Number(fcAvg.toFixed(2)) });
  }

  return results;
}

/**
 * Execute Full Medallion Lakehouse Pipeline (Bronze -> Silver -> Gold -> ML -> SAP MRP Auto-PR)
 */
function runLakehousePipeline(db, dataset, { batchId, serviceLevel = 0.95 } = {}) {
  const startedAt = new Date().toISOString();
  const currentBatchId = batchId || makeBatchId();
  const { meta, tables } = dataset;

  // Idempotency guard: if this exact batch_id already succeeded, skip cleanly instead of crashing on UNIQUE constraint
  const existingRun = db.prepare("SELECT * FROM pipeline_run_log WHERE batch_id = ?").get(currentBatchId);
  if (existingRun) {
    return {
      batchId: currentBatchId,
      skipped: true,
      status: "ALREADY_COMPLETED",
      asOfDate: meta.endDate,
      bronzeRows: existingRun.bronze_rows,
      quarantinedRows: existingRun.quarantined_rows,
      dqPassRatePct: existingRun.dq_pass_rate_pct,
      silverRows: existingRun.silver_rows,
      forecastRows: existingRun.forecast_rows,
      autoPrGenerated: existingRun.auto_pr_generated
    };
  }

  const sourceHash = crypto.createHash("sha256").update(JSON.stringify(tables)).digest("hex");

  let bronzeRows = 0;
  let quarantinedRows = 0;
  let silverRows = 0;

  const insertQuarantine = db.prepare(`
    INSERT INTO dq_quarantine_log (batch_id, source_table, record_key, rule_code, severity, reason, raw_payload_json)
    VALUES (?, ?, ?, ?, ?, ?, ?)
  `);

  function quarantine(sourceTable, key, ruleCode, reason, payload, severity = "ERROR") {
    insertQuarantine.run(currentBatchId, sourceTable, String(key), ruleCode, severity, reason, JSON.stringify(payload));
    quarantinedRows++;
  }

  db.exec("BEGIN TRANSACTION;");
  try {
    // ------------------------------------------------------------------------
    // STAGE 1: BRONZE INGESTION (Idempotent via bronze_ingest_manifest SHA-256)
    // ------------------------------------------------------------------------
    const existingManifest = db.prepare("SELECT * FROM bronze_ingest_manifest WHERE source_hash = ?").get(sourceHash);

    if (!existingManifest) {
      const bMara = db.prepare("INSERT INTO bronze_mara (batch_id, matnr, mtart, matkl, meins, brgew, std_price) VALUES (?, ?, ?, ?, ?, ?, ?)");
      for (const r of tables.mara) { bMara.run(currentBatchId, r.matnr, r.mtart, r.matkl, r.meins, r.brgew, r.std_price); bronzeRows++; }

      const bMakt = db.prepare("INSERT INTO bronze_makt (batch_id, matnr, spras, maktx) VALUES (?, ?, ?, ?)");
      for (const r of tables.makt) { bMakt.run(currentBatchId, r.matnr, r.spras, r.maktx); bronzeRows++; }

      const bMarc = db.prepare("INSERT INTO bronze_marc (batch_id, matnr, werks, dismm, eisbe, minbe, plifz, bstmi, primary_lifnr) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)");
      for (const r of tables.marc) { bMarc.run(currentBatchId, r.matnr, r.werks, r.dismm, r.eisbe, r.minbe, r.plifz, r.bstmi, r.primary_lifnr); bronzeRows++; }

      const bMard = db.prepare("INSERT INTO bronze_mard (batch_id, matnr, werks, lgort, labst, insme, speme, opening_stock) VALUES (?, ?, ?, ?, ?, ?, ?, ?)");
      for (const r of tables.mard) { bMard.run(currentBatchId, r.matnr, r.werks, r.lgort, r.labst, r.insme, r.speme, r.opening_stock); bronzeRows++; }

      const bLfa1 = db.prepare("INSERT INTO bronze_lfa1 (batch_id, lifnr, name1, land1, ort01) VALUES (?, ?, ?, ?, ?)");
      for (const r of tables.lfa1) { bLfa1.run(currentBatchId, r.lifnr, r.name1, r.land1, r.ort01); bronzeRows++; }

      const bKna1 = db.prepare("INSERT INTO bronze_kna1 (batch_id, kunnr, name1, land1, ort01, kukla) VALUES (?, ?, ?, ?, ?, ?)");
      for (const r of tables.kna1) { bKna1.run(currentBatchId, r.kunnr, r.name1, r.land1, r.ort01, r.kukla); bronzeRows++; }

      const bVbak = db.prepare("INSERT INTO bronze_vbak (batch_id, vbeln, erdat, kunnr, vkorg, auart, waerk) VALUES (?, ?, ?, ?, ?, ?, ?)");
      for (const r of tables.vbak) { bVbak.run(currentBatchId, r.vbeln, r.erdat, r.kunnr, r.vkorg, r.auart, r.waerk); bronzeRows++; }

      const bVbap = db.prepare("INSERT INTO bronze_vbap (batch_id, vbeln, posnr, matnr, werks, kwmeng, vrkme, netwr) VALUES (?, ?, ?, ?, ?, ?, ?, ?)");
      for (const r of tables.vbap) { bVbap.run(currentBatchId, r.vbeln, r.posnr, r.matnr, r.werks, r.kwmeng, r.vrkme, r.netwr); bronzeRows++; }

      const bEkko = db.prepare("INSERT INTO bronze_ekko (batch_id, ebeln, bedat, lifnr, ekorg, bsart) VALUES (?, ?, ?, ?, ?, ?)");
      for (const r of tables.ekko) { bEkko.run(currentBatchId, r.ebeln, r.bedat, r.lifnr, r.ekorg, r.bsart); bronzeRows++; }

      const bEkpo = db.prepare("INSERT INTO bronze_ekpo (batch_id, ebeln, ebelp, banfn, matnr, werks, menge, netpr, elikz) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)");
      for (const r of tables.ekpo) { bEkpo.run(currentBatchId, r.ebeln, r.ebelp, r.banfn, r.matnr, r.werks, r.menge, r.netpr, r.elikz); bronzeRows++; }

      const bEban = db.prepare("INSERT INTO bronze_eban (batch_id, banfn, bnfpo, matnr, werks, menge, meins, badat, lfdat, estkz, frgkz, lifnr) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)");
      for (const r of tables.eban) { bEban.run(currentBatchId, r.banfn, r.bnfpo, r.matnr, r.werks, r.menge, r.meins, r.badat, r.lfdat, r.estkz, r.frgkz, r.lifnr); bronzeRows++; }

      const bMseg = db.prepare("INSERT INTO bronze_mseg (batch_id, mblnr, mjahr, zeile, budat, bwart, matnr, werks, lgort, menge, shkzg, ebeln, vbeln) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)");
      for (const r of tables.mseg) { bMseg.run(currentBatchId, r.mblnr, r.mjahr, r.zeile, r.budat, r.bwart, r.matnr, r.werks, r.lgort, r.menge, r.shkzg, r.ebeln, r.vbeln); bronzeRows++; }

      db.prepare("INSERT INTO bronze_ingest_manifest (source_hash, first_batch_id, row_count) VALUES (?, ?, ?)").run(
        sourceHash, currentBatchId, bronzeRows
      );
    }

    // ------------------------------------------------------------------------
    // STAGE 2: BRONZE -> SILVER DATA QUALITY GATE & CONFORMANCE
    // ------------------------------------------------------------------------
    // Reset current Silver tables cleanly before reloading conformed snapshot (Quarantine & Pipeline Logs remain append-only!)
    db.exec(`
      DELETE FROM silver_inventory_reconciliation;
      DELETE FROM silver_vendor_lead_times;
      DELETE FROM silver_purchase_requisitions;
      DELETE FROM silver_material_movements;
      DELETE FROM silver_purchase_orders;
      DELETE FROM silver_sales_orders;
      DELETE FROM silver_mard;
      DELETE FROM silver_marc;
      DELETE FROM silver_makt;
      DELETE FROM silver_mara;
      DELETE FROM silver_kna1;
      DELETE FROM silver_lfa1;
    `);

    const validVendors = new Set();
    const insLfa1 = db.prepare("INSERT INTO silver_lfa1 (lifnr, name1, land1, ort01) VALUES (?, ?, ?, ?)");
    for (const r of tables.lfa1) {
      if (!r.lifnr || !r.name1) { quarantine("LFA1", r.lifnr || "NULL", "DQ_LFA1_MISSING_KEY", "Missing Vendor ID or Name", r); continue; }
      insLfa1.run(r.lifnr, r.name1, r.land1 || "TH", r.ort01 || "Bangkok");
      validVendors.add(r.lifnr);
      silverRows++;
    }

    const validCustomers = new Set();
    const insKna1 = db.prepare("INSERT INTO silver_kna1 (kunnr, name1, land1, ort01, kukla) VALUES (?, ?, ?, ?, ?)");
    for (const r of tables.kna1) {
      if (!r.kunnr || !r.name1) { quarantine("KNA1", r.kunnr || "NULL", "DQ_KNA1_MISSING_KEY", "Missing Customer ID or Name", r); continue; }
      insKna1.run(r.kunnr, r.name1, r.land1 || "TH", r.ort01 || "Bangkok", r.kukla || "B");
      validCustomers.add(r.kunnr);
      silverRows++;
    }

    const validMaterials = new Map();
    const insMara = db.prepare("INSERT INTO silver_mara (matnr, mtart, matkl, meins, brgew, std_price) VALUES (?, ?, ?, ?, ?, ?)");
    for (const r of tables.mara) {
      if (!r.matnr || !(Number(r.std_price) > 0)) {
        quarantine("MARA", r.matnr || "NULL", "DQ_MARA_INVALID_PRICE", "Material missing MATNR or standard price <= 0", r);
        continue;
      }
      insMara.run(r.matnr, r.mtart || "FERT", r.matkl || "GEN", r.meins || "EA", Number(r.brgew) || 1, Number(r.std_price));
      validMaterials.set(r.matnr, r);
      silverRows++;
    }

    const insMakt = db.prepare("INSERT INTO silver_makt (matnr, spras, maktx) VALUES (?, ?, ?)");
    for (const r of tables.makt) {
      if (!validMaterials.has(r.matnr)) { quarantine("MAKT", r.matnr, "DQ_MAKT_UNKNOWN_MATNR", "Description references unknown MATNR", r); continue; }
      insMakt.run(r.matnr, r.spras || "TH", r.maktx);
      silverRows++;
    }

    const insMarc = db.prepare("INSERT INTO silver_marc (matnr, werks, dismm, eisbe, minbe, plifz, bstmi, primary_lifnr) VALUES (?, ?, ?, ?, ?, ?, ?, ?)");
    for (const r of tables.marc) {
      if (!validMaterials.has(r.matnr)) {
        quarantine("MARC", `${r.matnr}/${r.werks}`, "DQ_MARC_UNKNOWN_MATNR", "Plant MRP record references unknown MATNR", r);
        continue;
      }
      if (!validVendors.has(r.primary_lifnr)) {
        quarantine("MARC", `${r.matnr}/${r.werks}`, "DQ_MARC_UNKNOWN_VENDOR", "Primary vendor LIFNR not found in LFA1", r);
        continue;
      }
      if (!(Number(r.plifz) > 0) || !(Number(r.bstmi) > 0)) {
        quarantine("MARC", `${r.matnr}/${r.werks}`, "DQ_MARC_INVALID_MRP_PARAM", `Invalid MRP parameters: Planned Lead Time (PLIFZ=${r.plifz}) or Min Lot Size (BSTMI=${r.bstmi}) must be > 0`, r);
        continue;
      }
      insMarc.run(r.matnr, r.werks, r.dismm || "PD", Number(r.eisbe) || 0, Number(r.minbe) || 0, Number(r.plifz), Number(r.bstmi), r.primary_lifnr);
      silverRows++;
    }

    const insMard = db.prepare("INSERT INTO silver_mard (matnr, werks, lgort, labst, insme, speme, opening_stock) VALUES (?, ?, ?, ?, ?, ?, ?)");
    for (const r of tables.mard) {
      if (!validMaterials.has(r.matnr)) {
        quarantine("MARD", `${r.matnr}/${r.werks}/${r.lgort}`, "DQ_MARD_UNKNOWN_MATNR", "Stock record references unknown MATNR", r);
        continue;
      }
      if (Number(r.labst) < 0 || Number(r.insme) < 0 || Number(r.speme) < 0) {
        quarantine("MARD", `${r.matnr}/${r.werks}/${r.lgort}`, "DQ_MARD_NEGATIVE_STOCK", `Negative inventory balance detected in MARD (LABST=${r.labst})`, r);
        continue;
      }
      insMard.run(r.matnr, r.werks, r.lgort, Number(r.labst), Number(r.insme) || 0, Number(r.speme) || 0, Number(r.opening_stock) || 0);
      silverRows++;
    }

    // VBAK + VBAP Join & DQ Validation
    const vbakMap = new Map(tables.vbak.map(h => [h.vbeln, h]));
    const insSO = db.prepare(`
      INSERT INTO silver_sales_orders (vbeln, posnr, erdat, kunnr, vkorg, auart, matnr, werks, kwmeng, vrkme, netwr, waerk)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `);
    for (const item of tables.vbap) {
      const header = vbakMap.get(item.vbeln);
      if (!header) {
        quarantine("VBAP", `${item.vbeln}/${item.posnr}`, "DQ_VBAP_ORPHAN_ORDER", `Orphan Sales Order Item: Header VBELN ${item.vbeln} not found in VBAK`, item);
        continue;
      }
      if (!validMaterials.has(item.matnr)) {
        quarantine("VBAP", `${item.vbeln}/${item.posnr}`, "DQ_VBAP_UNKNOWN_MATNR", `Material ${item.matnr} not found in Master Table MARA`, item);
        continue;
      }
      if (!validCustomers.has(header.kunnr)) {
        quarantine("VBAP", `${item.vbeln}/${item.posnr}`, "DQ_VBAP_UNKNOWN_CUSTOMER", `Customer ${header.kunnr} not found in KNA1`, item);
        continue;
      }
      if (!(Number(item.kwmeng) > 0)) {
        quarantine("VBAP", `${item.vbeln}/${item.posnr}`, "DQ_VBAP_NON_POSITIVE_QTY", `Order quantity KWMENG (${item.kwmeng}) must be strictly positive`, item);
        continue;
      }
      insSO.run(
        item.vbeln, item.posnr, header.erdat, header.kunnr, header.vkorg, header.auart,
        item.matnr, item.werks, Number(item.kwmeng), item.vrkme, Math.max(0, Number(item.netwr) || 0), header.waerk || "THB"
      );
      silverRows++;
    }

    // EKKO + EKPO Join & DQ Validation
    const ekkoMap = new Map(tables.ekko.map(h => [h.ebeln, h]));
    const insPO = db.prepare(`
      INSERT INTO silver_purchase_orders (ebeln, ebelp, bedat, lifnr, ekorg, bsart, banfn, matnr, werks, menge, netpr, elikz)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `);
    for (const item of tables.ekpo) {
      const header = ekkoMap.get(item.ebeln);
      if (!header) {
        quarantine("EKPO", `${item.ebeln}/${item.ebelp}`, "DQ_EKPO_ORPHAN_PO", `Orphan PO Item: Header EBELN ${item.ebeln} not found in EKKO`, item);
        continue;
      }
      if (!validMaterials.has(item.matnr) || !validVendors.has(header.lifnr)) {
        quarantine("EKPO", `${item.ebeln}/${item.ebelp}`, "DQ_EKPO_INVALID_REF", `Unknown MATNR (${item.matnr}) or Vendor (${header.lifnr})`, item);
        continue;
      }
      if (!(Number(item.menge) > 0) || !(Number(item.netpr) > 0)) {
        quarantine("EKPO", `${item.ebeln}/${item.ebelp}`, "DQ_EKPO_INVALID_PRICE_QTY", `Invalid PO Quantity (${item.menge}) or Net Price (${item.netpr}) — must be > 0`, item);
        continue;
      }
      insPO.run(
        item.ebeln, item.ebelp, header.bedat, header.lifnr, header.ekorg, header.bsart,
        item.banfn || null, item.matnr, item.werks, Number(item.menge), Number(item.netpr), item.elikz || ""
      );
      silverRows++;
    }

    // MSEG Validation (Allowed SAP Movement Types: 101 GR, 601 GI, 261 Prod GI, 561 Init)
    const allowedBwart = new Set(["101", "601", "261", "561"]);
    const insMseg = db.prepare(`
      INSERT INTO silver_material_movements (mblnr, mjahr, zeile, budat, bwart, matnr, werks, lgort, menge, shkzg, ebeln, vbeln)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `);
    for (const r of tables.mseg) {
      if (!allowedBwart.has(String(r.bwart))) {
        quarantine("MSEG", `${r.mblnr}/${r.zeile}`, "DQ_MSEG_INVALID_BWART", `Unsupported SAP Movement Type BWART='${r.bwart}' (Allowed: 101, 601, 261, 561)`, r);
        continue;
      }
      if (!validMaterials.has(r.matnr) || !(Number(r.menge) > 0)) {
        quarantine("MSEG", `${r.mblnr}/${r.zeile}`, "DQ_MSEG_INVALID_MAT_QTY", `Invalid MATNR (${r.matnr}) or movement qty (${r.menge})`, r);
        continue;
      }
      insMseg.run(r.mblnr, Number(r.mjahr), r.zeile, r.budat, String(r.bwart), r.matnr, r.werks, r.lgort, Number(r.menge), r.shkzg, r.ebeln || null, r.vbeln || null);
      silverRows++;
    }

    // Replay operational POs created via ME59N so Silver rebuilds never lose user conversions
    db.exec(`
      INSERT INTO silver_purchase_orders (ebeln, ebelp, bedat, lifnr, ekorg, bsart, banfn, matnr, werks, menge, netpr, elikz)
      SELECT ebeln, ebelp, bedat, lifnr, ekorg, bsart, banfn, matnr, werks, menge, netpr, elikz
      FROM ops_purchase_orders
      WHERE matnr IN (SELECT matnr FROM silver_mara) AND lifnr IN (SELECT lifnr FROM silver_lfa1)
      ON CONFLICT(ebeln, ebelp) DO UPDATE SET
        elikz = excluded.elikz,
        menge = excluded.menge,
        netpr = excluded.netpr;
    `);

    // Existing Manual/Open EBAN Purchase Requisitions
    const insEban = db.prepare(`
      INSERT INTO silver_purchase_requisitions (banfn, bnfpo, matnr, werks, menge, meins, badat, lfdat, estkz, frgkz, lifnr, est_netwr, notes)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `);
    for (const r of tables.eban) {
      if (!validMaterials.has(r.matnr) || !validVendors.has(r.lifnr) || !(Number(r.menge) > 0)) {
        quarantine("EBAN", `${r.banfn}/${r.bnfpo}`, "DQ_EBAN_INVALID_PR", "Invalid Purchase Requisition fields", r);
        continue;
      }
      const mat = validMaterials.get(r.matnr);
      const estNetwr = Number((Number(r.menge) * mat.std_price * 0.68).toFixed(2));
      insEban.run(
        r.banfn, r.bnfpo, r.matnr, r.werks, Number(r.menge), r.meins || mat.meins,
        r.badat, r.lfdat, r.estkz || "R", r.frgkz || "N", r.lifnr, estNetwr,
        r.estkz === "R" ? "Manual buyer requisition (ME51N)" : "MRP generated requisition"
      );
      silverRows++;
    }

    // Replay operational PRs & ME54N/ME59N state transitions so Silver rebuilds preserve workflow state
    db.exec(`
      INSERT INTO silver_purchase_requisitions (
        banfn, bnfpo, matnr, werks, menge, meins, badat, lfdat,
        estkz, frgkz, lifnr, est_netwr, converted_ebeln, notes
      )
      SELECT
        banfn, bnfpo, matnr, werks, menge, meins, badat, lfdat,
        estkz, frgkz, lifnr, est_netwr, converted_ebeln, notes
      FROM ops_purchase_requisitions
      WHERE matnr IN (SELECT matnr FROM silver_mara) AND lifnr IN (SELECT lifnr FROM silver_lfa1)
      ON CONFLICT(banfn, bnfpo) DO UPDATE SET
        frgkz = excluded.frgkz,
        converted_ebeln = excluded.converted_ebeln,
        notes = excluded.notes;
    `);

    // Silver Derived 1: Actual Vendor Lead Times (PO BEDAT -> MSEG 101 GR BUDAT)
    const poReceipts = db.prepare(`
      SELECT
        po.ebeln, po.ebelp, po.lifnr, po.matnr, po.werks, po.bedat AS po_date,
        MIN(mv.budat) AS gr_date,
        mc.plifz AS planned_lead_days
      FROM silver_purchase_orders po
      JOIN silver_material_movements mv ON mv.ebeln = po.ebeln AND mv.bwart = '101'
      JOIN silver_marc mc ON mc.matnr = po.matnr AND mc.werks = po.werks
      GROUP BY po.ebeln, po.ebelp, po.lifnr, po.matnr, po.werks, po.bedat, mc.plifz
    `).all();

    const insLT = db.prepare(`
      INSERT INTO silver_vendor_lead_times (ebeln, ebelp, lifnr, matnr, werks, po_date, gr_date, planned_lead_days, actual_lead_days, delay_days, is_on_time)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `);
    for (const r of poReceipts) {
      const actualLead = Math.max(1, daysBetween(r.po_date, r.gr_date));
      const delay = actualLead - r.planned_lead_days;
      const isOnTime = delay <= 0 ? 1 : 0;
      insLT.run(r.ebeln, r.ebelp, r.lifnr, r.matnr, r.werks, r.po_date, r.gr_date, r.planned_lead_days, actualLead, delay, isOnTime);
    }

    // Silver Derived 2: Inventory Ledger Reconciliation (MARD Snapshot vs MSEG 101/561 Inward - 601/261 Outward)
    const mardRows = db.prepare("SELECT * FROM silver_mard").all();
    const movAggStmt = db.prepare(`
      SELECT
        COALESCE(SUM(CASE WHEN bwart IN ('101', '561') THEN menge ELSE 0 END), 0) AS total_gr,
        COALESCE(SUM(CASE WHEN bwart IN ('601', '261') THEN menge ELSE 0 END), 0) AS total_gi
      FROM silver_material_movements
      WHERE matnr = ? AND werks = ? AND lgort = ?
    `);
    const insRecon = db.prepare(`
      INSERT INTO silver_inventory_reconciliation (
        matnr, werks, lgort, opening_stock, total_gr_101, total_gi_601,
        ledger_calculated_stock, mard_labst_stock, variance_qty, reconciliation_status
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `);
    for (const m of mardRows) {
      const agg = movAggStmt.get(m.matnr, m.werks, m.lgort);
      const calcStock = Number((m.opening_stock + agg.total_gr - agg.total_gi).toFixed(1));
      const variance = Number((m.labst - calcStock).toFixed(1));
      const status = Math.abs(variance) < 0.01 ? "MATCHED" : "DISCREPANCY";
      insRecon.run(m.matnr, m.werks, m.lgort, m.opening_stock, agg.total_gr, agg.total_gi, calcStock, m.labst, variance, status);
    }

    // ------------------------------------------------------------------------
    // STAGE 3: SILVER -> GOLD STAR SCHEMA (Facts & Dimensions)
    // ------------------------------------------------------------------------
    db.exec(`
      DELETE FROM fact_inventory_position;
      DELETE FROM gold_demand_forecasts;
      DELETE FROM gold_model_backtest;
      DELETE FROM fact_daily_demand;
      DELETE FROM dim_material;
      DELETE FROM dim_vendor;
      DELETE FROM dim_customer;
    `);

    // Populate fact_daily_demand with a complete Date Spine (startDate..endDate) per SKU-Plant
    // Missing sales days are zero-filled so Holt-Winters weekly seasonality (t % 7) never drifts on sparse data.
    const dailyDemandAgg = db.prepare(`
      SELECT
        matnr, werks, erdat AS demand_date,
        ROUND(SUM(kwmeng), 2) AS order_qty,
        ROUND(SUM(netwr), 2) AS net_revenue,
        COUNT(*) AS order_count
      FROM silver_sales_orders
      GROUP BY matnr, werks, erdat
    `).all();
    const demandLookup = new Map(
      dailyDemandAgg.map(r => [`${r.matnr}|${r.werks}|${r.demand_date}`, r])
    );

    const activeSkuPlants = db.prepare("SELECT matnr, werks FROM silver_marc ORDER BY werks, matnr").all();
    const totalDays = daysBetween(meta.startDate, meta.endDate) + 1;

    const insFactDemand = db.prepare(`
      INSERT INTO fact_daily_demand (matnr, werks, demand_date, order_qty, net_revenue, order_count, is_weekend, is_payday_window)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    `);
    for (const sp of activeSkuPlants) {
      for (let d = 0; d < totalDays; d++) {
        const dateStr = addDays(meta.startDate, d);
        const row = demandLookup.get(`${sp.matnr}|${sp.werks}|${dateStr}`);
        const dow = getDayOfWeek(dateStr);
        const dom = Number(dateStr.split("-")[2]);
        const isWeekend = dow === 0 || dow === 5 || dow === 6 ? 1 : 0; // Fri-Sun retail peak window
        const isPayday = dom >= 25 || dom <= 2 ? 1 : 0;
        insFactDemand.run(
          sp.matnr,
          sp.werks,
          dateStr,
          row ? row.order_qty : 0,
          row ? row.net_revenue : 0,
          row ? row.order_count : 0,
          isWeekend,
          isPayday
        );
      }
    }

    // Populate dim_vendor with Actual Lead Time Mean, Std Dev & OTIF %
    const vendors = db.prepare("SELECT * FROM silver_lfa1").all();
    const ltRowsByVendor = db.prepare("SELECT planned_lead_days, actual_lead_days, is_on_time FROM silver_vendor_lead_times WHERE lifnr = ?");
    const insDimVendor = db.prepare(`
      INSERT INTO dim_vendor (lifnr, name1, ort01, total_deliveries, avg_planned_lead_days, avg_actual_lead_days, lead_time_std_days, otif_pct)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    `);
    for (const v of vendors) {
      const rows = ltRowsByVendor.all(v.lifnr);
      const n = rows.length;
      const avgPlan = n ? rows.reduce((s, r) => s + r.planned_lead_days, 0) / n : 4;
      const avgAct = n ? rows.reduce((s, r) => s + r.actual_lead_days, 0) / n : 4;
      const varAct = n > 1 ? rows.reduce((s, r) => s + (r.actual_lead_days - avgAct) ** 2, 0) / (n - 1) : 0.25;
      const otif = n ? (rows.reduce((s, r) => s + r.is_on_time, 0) / n) * 100 : 100;
      insDimVendor.run(
        v.lifnr, v.name1, v.ort01, n,
        Number(avgPlan.toFixed(2)),
        Number(avgAct.toFixed(2)),
        Number(Math.sqrt(varAct).toFixed(2)),
        Number(otif.toFixed(1))
      );
    }

    // Populate dim_customer
    db.exec(`
      INSERT INTO dim_customer (kunnr, name1, ort01, kukla, total_orders, total_revenue)
      SELECT
        k.kunnr, k.name1, k.ort01, k.kukla,
        COUNT(DISTINCT s.vbeln) AS total_orders,
        ROUND(COALESCE(SUM(s.netwr), 0), 2) AS total_revenue
      FROM silver_kna1 k
      LEFT JOIN silver_sales_orders s ON k.kunnr = s.kunnr
      GROUP BY k.kunnr, k.name1, k.ort01, k.kukla;
    `);

    // Query ABC-XYZ SQL Analytical View to enrich dim_material
    const abcRows = db.prepare("SELECT matnr, werks, abc_class, xyz_class FROM v_abc_xyz_classification").all();
    const abcMap = new Map(abcRows.map(r => [`${r.matnr}|${r.werks}`, r]));

    const matJoinRows = db.prepare(`
      SELECT
        mc.matnr, mc.werks, mk.maktx, ma.mtart, ma.matkl, ma.meins, ma.std_price,
        mc.dismm, mc.plifz, mc.bstmi, mc.primary_lifnr, v.name1 AS vendor_name
      FROM silver_marc mc
      JOIN silver_mara ma ON mc.matnr = ma.matnr
      JOIN silver_makt mk ON mc.matnr = mk.matnr AND mk.spras = 'TH'
      JOIN silver_lfa1 v ON mc.primary_lifnr = v.lifnr
    `).all();

    const insDimMat = db.prepare(`
      INSERT INTO dim_material (
        matnr, werks, plant_name, maktx, mtart, matkl, meins, std_price,
        dismm, plifz, bstmi, primary_lifnr, primary_vendor_name, abc_class, xyz_class
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `);
    for (const r of matJoinRows) {
      const cls = abcMap.get(`${r.matnr}|${r.werks}`) || { abc_class: "C", xyz_class: "Y" };
      insDimMat.run(
        r.matnr, r.werks, PLANT_NAMES[r.werks] || `Plant ${r.werks}`,
        r.maktx, r.mtart, r.matkl, r.meins, r.std_price,
        r.dismm, r.plifz, r.bstmi, r.primary_lifnr, r.vendor_name,
        cls.abc_class, cls.xyz_class
      );
    }

    // ------------------------------------------------------------------------
    // STAGE 4: ML DEMAND FORECASTING (BACKTEST + 30-DAY HORIZON)
    // ------------------------------------------------------------------------
    const skuDemandStmt = db.prepare(`
      SELECT demand_date, order_qty, is_payday_window
      FROM fact_daily_demand
      WHERE matnr = ? AND werks = ?
      ORDER BY demand_date ASC
    `);

    const insBacktest = db.prepare(`
      INSERT INTO gold_model_backtest (
        matnr, werks, train_days, test_days,
        baseline_wape, ml_wape, baseline_mape, ml_mape, baseline_rmse, ml_rmse,
        improvement_pct, winning_model, alpha_param, beta_param, gamma_param, payday_lift
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `);

    const insForecast = db.prepare(`
      INSERT INTO gold_demand_forecasts (
        matnr, werks, forecast_date, horizon_day, baseline_ma_qty, ml_forecast_qty, lower_ci_95, upper_ci_95
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    `);

    let forecastRows = 0;
    for (const r of matJoinRows) {
      const series = skuDemandStmt.all(r.matnr, r.werks);
      if (series.length < 49) continue;

      const fcResult = backtestAndForecastSKU(series, { testDays: 28, horizon: 30 });
      const bt = fcResult.backtest;

      insBacktest.run(
        r.matnr, r.werks, bt.train_days, bt.test_days,
        bt.baseline_wape, bt.ml_wape, bt.baseline_mape, bt.ml_mape, bt.baseline_rmse, bt.ml_rmse,
        bt.improvement_pct, bt.winning_model, bt.alpha_param, bt.beta_param, bt.gamma_param, bt.payday_lift
      );

      for (const f of fcResult.dailyForecasts) {
        insForecast.run(r.matnr, r.werks, f.forecast_date, f.horizon_day, f.baseline_ma_qty, f.ml_forecast_qty, f.lower_ci_95, f.upper_ci_95);
        forecastRows++;
      }
    }

    // ------------------------------------------------------------------------
    // STAGE 5: SAP STOCHASTIC MRP RUN (MD01) & AUTO-PR GENERATION (EBAN ESTKZ='B')
    // ------------------------------------------------------------------------
    const asOfDate = meta.endDate;
    const preMrpPositions = refreshInventoryPosition(db, { asOfDate, serviceLevel });

    let autoPrGenerated = 0;
    const maxPrNum = db.prepare(`
      SELECT COALESCE(MAX(CAST(SUBSTR(banfn, 3) AS INTEGER)), 2000000) AS max_num
      FROM (
        SELECT banfn FROM ops_purchase_requisitions WHERE banfn GLOB 'PR[0-9]*'
        UNION ALL
        SELECT banfn FROM silver_purchase_requisitions WHERE banfn GLOB 'PR[0-9]*'
      )
    `).get().max_num;
    let autoPrSeq = Math.max(2000001, maxPrNum + 1);

    const existingAutoPrStmt = db.prepare(`
      SELECT banfn FROM silver_purchase_requisitions
      WHERE matnr = ? AND werks = ? AND estkz = 'B' AND frgkz IN ('N', 'R')
    `);

    const insOpsEban = db.prepare(`
      INSERT INTO ops_purchase_requisitions (
        banfn, bnfpo, matnr, werks, menge, meins, badat, lfdat,
        estkz, frgkz, lifnr, est_netwr, converted_ebeln, notes, created_batch_id
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?)
    `);

    for (const pos of preMrpPositions) {
      if (pos.recommendedPrQty > 0) {
        const alreadyOpen = existingAutoPrStmt.get(pos.matnr, pos.werks);
        if (!alreadyOpen) {
          const banfn = `PR${String(autoPrSeq++).padStart(7, "0")}`;
          const deliveryDate = addDays(asOfDate, Math.ceil(pos.actualLeadMean));
          const estNetwr = Number((pos.recommendedPrQty * pos.std_price * 0.68).toFixed(2));
          const mat = validMaterials.get(pos.matnr);
          const note = `Auto-MRP (${pos.stockStatus}): Net Stock ${pos.netAvailableQty} <= Dynamic ROP ${pos.dynamicMinbe} (EISBE=${pos.dynamicEisbe}, LT=${pos.actualLeadMean}d)`;

          insEban.run(
            banfn, "00010", pos.matnr, pos.werks, pos.recommendedPrQty, mat.meins,
            asOfDate, deliveryDate, "B", "N", pos.primary_lifnr, estNetwr, note
          );
          insOpsEban.run(
            banfn, "00010", pos.matnr, pos.werks, pos.recommendedPrQty, mat.meins,
            asOfDate, deliveryDate, "B", "N", pos.primary_lifnr, estNetwr, note, currentBatchId
          );
          autoPrGenerated++;
        }
      }
    }

    // Refresh Inventory Position once more so Open PR qty reflects newly generated Auto-PRs
    refreshInventoryPosition(db, { asOfDate, serviceLevel });

    const completedAt = new Date().toISOString();
    // Evaluate DQ pass rate strictly over records checked by the Bronze-to-Silver gate
    // (excludes VBAK/EKKO headers that are joined into VBAP/EKPO line items rather than gated standalone)
    const evaluatedRows = silverRows + quarantinedRows;
    const dqPassRate = evaluatedRows > 0 ? Number(((silverRows / evaluatedRows) * 100).toFixed(2)) : 100.0;

    db.prepare(`
      INSERT INTO pipeline_run_log (
        batch_id, started_at, completed_at, bronze_rows, quarantined_rows,
        silver_rows, forecast_rows, auto_pr_generated, dq_pass_rate_pct, status
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'SUCCESS')
    `).run(
      currentBatchId, startedAt, completedAt, bronzeRows, quarantinedRows,
      silverRows, forecastRows, autoPrGenerated, dqPassRate
    );

    db.exec("COMMIT;");

    return {
      batchId: currentBatchId,
      asOfDate,
      bronzeRows,
      quarantinedRows,
      dqPassRatePct: dqPassRate,
      silverRows,
      forecastRows,
      autoPrGenerated
    };
  } catch (err) {
    db.exec("ROLLBACK;");
    throw err;
  }
}

if (require.main === module) {
  let dataset;
  if (fs.existsSync(DEFAULT_RAW_DIR) && fs.existsSync(`${DEFAULT_RAW_DIR}/_meta.json`)) {
    dataset = readRawSapFiles(DEFAULT_RAW_DIR);
  } else {
    dataset = generateSapDataset();
    writeRawSapFiles(dataset, DEFAULT_RAW_DIR);
  }

  const db = initDatabase(process.env.DB_PATH || DEFAULT_DB_PATH);
  const summary = runLakehousePipeline(db, dataset);

  console.log("==============================================================");
  console.log("SAP S/4HANA Supply Chain Lakehouse Pipeline — Execution Report");
  console.log("==============================================================");
  console.log(`Batch ID          : ${summary.batchId}`);
  console.log(`As-of Date        : ${summary.asOfDate}`);
  console.log(`Bronze Ingested   : ${summary.bronzeRows} rows`);
  console.log(`DQ Quarantined    : ${summary.quarantinedRows} rows (Pass Rate: ${summary.dqPassRatePct}%)`);
  console.log(`Silver Conformed  : ${summary.silverRows} rows`);
  console.log(`Gold 30D Forecasts: ${summary.forecastRows} rows`);
  console.log(`Auto-MRP PRs (B)  : ${summary.autoPrGenerated} Purchase Requisitions created in EBAN`);
  db.close();
}

module.exports = {
  runLakehousePipeline,
  refreshInventoryPosition
};
