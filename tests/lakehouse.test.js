// tests/lakehouse.test.js
// Automated Unit & Integration Test Suite for SAP S/4HANA Supply Chain Lakehouse
// Runs 100% isolated in-memory (DB_PATH=":memory:") with Zero External Dependencies

process.env.DB_PATH = ":memory:";

const test = require("node:test");
const assert = require("node:assert/strict");
const { Readable, Writable } = require("node:stream");

const { initDatabase } = require("../src/db/database");
const { generateSapDataset } = require("../src/generator/generateSapData");
const { runLakehousePipeline } = require("../src/pipeline/runLakehousePipeline");
const { backtestAndForecastSKU } = require("../src/ml/forecastEngine");
const { getZScore, calculateStochasticMRP } = require("../src/ml/mrpEngine");
const { server, db: serverDb, ensureBootstrapped } = require("../src/server");
const runCountAtImport = serverDb.prepare("SELECT COUNT(*) AS cnt FROM pipeline_run_log").get().cnt;

function makeApiCaller() {
  ensureBootstrapped();
  const handler = server.listeners("request")[0];
  return function callApi(method, urlPath, { body = null } = {}) {
    return new Promise((resolve, reject) => {
      const payloadStr = body ? JSON.stringify(body) : "";
      const req = Readable.from(payloadStr ? [Buffer.from(payloadStr, "utf8")] : []);
      req.method = method;
      req.url = urlPath;
      req.headers = { host: "localhost:3000" };

      let statusCode = 200;
      let resBody = "";
      const res = new Writable({
        write(chunk, _enc, cb) {
          resBody += Buffer.isBuffer(chunk) ? chunk.toString("utf8") : String(chunk);
          cb();
        }
      });
      res.writeHead = code => {
        statusCode = code;
      };
      res.on("finish", () => {
        let json = null;
        try { json = JSON.parse(resBody); } catch {}
        resolve({ status: statusCode, data: json, raw: resBody });
      });
      res.on("error", reject);
      Promise.resolve(handler(req, res)).catch(reject);
    });
  };
}

test("1. SAP Dataset Generator produces deterministic O2C & P2P tables with intentional DQ anomalies", () => {
  const ds1 = generateSapDataset({ seed: 12345, historyDays: 90 });
  const ds2 = generateSapDataset({ seed: 12345, historyDays: 90 });

  assert.equal(ds1.tables.mara.length, 10);
  assert.equal(ds1.tables.vbak.length, ds2.tables.vbak.length);
  assert.equal(ds1.tables.vbap[0].kwmeng, ds2.tables.vbap[0].kwmeng);
  assert.ok(ds1.tables.mseg.some(m => m.bwart === "101"), "Must contain Goods Receipt (BWART 101)");
  assert.ok(ds1.tables.mseg.some(m => m.bwart === "601"), "Must contain Goods Issue (BWART 601)");
  assert.ok(ds1.tables.mseg.some(m => m.bwart === "999"), "Must include bad BWART 999 for DQ Gate verification");
});

test("2. Bronze-to-Silver Data Quality Gate isolates all 7 injected SAP anomalies into dq_quarantine_log", () => {
  const db = initDatabase(":memory:");
  const ds = generateSapDataset({ historyDays: 90 });
  const report = runLakehousePipeline(db, ds, { batchId: "batch_test_dq_01" });

  assert.equal(report.quarantinedRows, 7, "All 7 injected anomalies must be quarantined");
  const rules = db
    .prepare("SELECT rule_code FROM dq_quarantine_log WHERE batch_id = ? ORDER BY rule_code")
    .all("batch_test_dq_01")
    .map(r => r.rule_code);

  assert.deepEqual(rules, [
    "DQ_EKPO_INVALID_PRICE_QTY",
    "DQ_MARC_INVALID_MRP_PARAM",
    "DQ_MARD_NEGATIVE_STOCK",
    "DQ_MSEG_INVALID_BWART",
    "DQ_VBAP_NON_POSITIVE_QTY",
    "DQ_VBAP_ORPHAN_ORDER",
    "DQ_VBAP_UNKNOWN_MATNR"
  ]);
  db.close();
});

test("3. Append-Only Data Governance Audit Trail preserves quarantine history across multiple batch runs", () => {
  const db = initDatabase(":memory:");
  const ds = generateSapDataset({ historyDays: 90 });

  runLakehousePipeline(db, ds, { batchId: "batch_run_01" });
  runLakehousePipeline(db, ds, { batchId: "batch_run_02" });

  const batches = db.prepare("SELECT DISTINCT batch_id FROM dq_quarantine_log ORDER BY batch_id").all();
  assert.equal(batches.length, 2);
  assert.equal(batches[0].batch_id, "batch_run_01");
  assert.equal(batches[1].batch_id, "batch_run_02");

  const runLogCount = db.prepare("SELECT COUNT(*) AS cnt FROM pipeline_run_log").get().cnt;
  assert.equal(runLogCount, 2);
  db.close();
});

test("4. Silver Inventory Reconciliation detects cycle-count variance (MARD vs MSEG Ledger)", () => {
  const db = initDatabase(":memory:");
  const ds = generateSapDataset({ historyDays: 90 });
  runLakehousePipeline(db, ds, { batchId: "batch_recon_01" });

  const discrepancies = db.prepare("SELECT * FROM silver_inventory_reconciliation WHERE reconciliation_status = 'DISCREPANCY'").all();
  assert.equal(discrepancies.length, 1);
  assert.equal(discrepancies[0].matnr, "MAT-1005");
  assert.equal(discrepancies[0].werks, "1000");
  assert.equal(discrepancies[0].variance_qty, -14);

  const matchedCount = db.prepare("SELECT COUNT(*) AS cnt FROM silver_inventory_reconciliation WHERE reconciliation_status = 'MATCHED'").get().cnt;
  assert.equal(matchedCount, 13);
  db.close();
});

test("5. Silver Vendor Lead Time & Gold dim_vendor OTIF analytics compute accurately", () => {
  const db = initDatabase(":memory:");
  const ds = generateSapDataset({ historyDays: 120 });
  runLakehousePipeline(db, ds, { batchId: "batch_vendor_01" });

  const vendors = db.prepare("SELECT * FROM dim_vendor ORDER BY lifnr").all();
  assert.equal(vendors.length, 4);
  for (const v of vendors) {
    assert.ok(v.total_deliveries > 0);
    assert.ok(v.avg_actual_lead_days >= 1);
    assert.ok(v.otif_pct >= 0 && v.otif_pct <= 100);
  }
  db.close();
});

test("6. Gold Analytical SQL Window Views (v_daily_demand_rolling & v_abc_xyz_classification) execute cleanly", () => {
  const db = initDatabase(":memory:");
  const ds = generateSapDataset({ historyDays: 90 });
  runLakehousePipeline(db, ds, { batchId: "batch_views_01" });

  const rolling = db.prepare("SELECT * FROM v_daily_demand_rolling WHERE matnr = 'MAT-1001' AND werks = '1000' ORDER BY demand_date ASC").all();
  assert.equal(rolling.length, 90);
  assert.equal(rolling[0].prev_week_same_day_qty, null);
  assert.equal(rolling[7].prev_week_same_day_qty, rolling[0].order_qty);
  assert.ok(rolling[89].cumulative_revenue_thb > rolling[0].cumulative_revenue_thb);

  const abcXyz = db.prepare("SELECT * FROM v_abc_xyz_classification").all();
  assert.equal(abcXyz.length, 14);
  assert.ok(abcXyz.some(r => r.abc_class === "A"));
  assert.ok(abcXyz.every(r => ["A", "B", "C"].includes(r.abc_class)));
  assert.ok(abcXyz.every(r => ["X", "Y", "Z"].includes(r.xyz_class)));
  db.close();
});

test("7. Time-Series Forecaster beats Baseline MA7 on seasonal + payday series with valid 95% CI", () => {
  const records = [];
  const baseDate = "2026-06-01";
  for (let i = 0; i < 120; i++) {
    const dt = new Date(Date.UTC(2026, 5, 1 + i));
    const dateStr = dt.toISOString().slice(0, 10);
    const dow = dt.getUTCDay();
    const dom = dt.getUTCDate();
    const wknd = dow === 0 || dow === 5 || dow === 6 ? 18 : 0;
    const payday = dom >= 25 || dom <= 2 ? 15 : 0;
    const qty = Math.round(45 + 0.08 * i + wknd + payday);
    records.push({ demand_date: dateStr, order_qty: qty, is_payday_window: payday > 0 ? 1 : 0 });
  }

  const res = backtestAndForecastSKU(records, { testDays: 28, horizon: 30 });
  assert.equal(res.dailyForecasts.length, 30);
  assert.ok(res.backtest.ml_wape < res.backtest.baseline_wape, "ML Holt-Winters + Payday must beat Baseline MA7");
  assert.ok(res.backtest.improvement_pct > 15, "Expected substantial WAPE reduction on seasonal + payday demand");
  assert.ok(res.dailyForecasts.every(f => f.lower_ci_95 <= f.ml_forecast_qty && f.ml_forecast_qty <= f.upper_ci_95));
});

test("7b. Backtest is leakage-free: hyperparameters tuned on validation window, test window scored once", () => {
  const records = [];
  for (let i = 0; i < 180; i++) {
    const dt = new Date(Date.UTC(2026, 0, 1 + i));
    const dom = dt.getUTCDate();
    const payday = dom >= 25 || dom <= 2 ? 1 : 0;
    records.push({ demand_date: dt.toISOString().slice(0, 10), order_qty: 40 + (dt.getUTCDay() === 6 ? 15 : 0) + payday * 10, is_payday_window: payday });
  }

  const { backtest } = backtestAndForecastSKU(records, { testDays: 28, valDays: 28, horizon: 30 });
  assert.equal(backtest.test_days, 28);
  assert.equal(backtest.validation_days, 28);
  assert.equal(backtest.fit_days, 180 - 28 - 28);
  assert.equal(backtest.train_days, backtest.fit_days + backtest.validation_days);
  assert.ok(Number.isFinite(backtest.ml_val_wape), "Validation WAPE (used for tuning) must be reported separately");
});

test("7c. MRP safety stock sigma uses out-of-sample forecast RMSE from gold_model_backtest", () => {
  const db = initDatabase(":memory:");
  runLakehousePipeline(db, generateSapDataset({ historyDays: 120 }), { batchId: "batch_sigma_01" });

  const rows = db.prepare(`
    SELECT fip.demand_std_dev,
           CASE WHEN bt.winning_model LIKE 'Baseline%' THEN bt.baseline_rmse ELSE bt.ml_rmse END AS forecast_rmse
    FROM fact_inventory_position fip
    JOIN gold_model_backtest bt ON fip.matnr = bt.matnr AND fip.werks = bt.werks
  `).all();
  assert.ok(rows.length > 0);
  for (const r of rows) assert.equal(r.demand_std_dev, Number(r.forecast_rmse.toFixed(2)));
  db.close();
});

test("8. Stochastic MRP Engine responds accurately to Service Level (Z) & Lead Time Variability (sigma_LT)", () => {
  assert.equal(getZScore(0.95), 1.645);
  assert.equal(getZScore(0.99), 2.326);

  const stableVendor = calculateStochasticMRP({
    labstUnrestricted: 200,
    avgDailyForecast: 40,
    demandStdDev: 6,
    actualLeadMean: 5,
    actualLeadStd: 0.2,
    minLotSize: 100,
    serviceLevel: 0.95
  });

  const volatileVendor = calculateStochasticMRP({
    labstUnrestricted: 200,
    avgDailyForecast: 40,
    demandStdDev: 6,
    actualLeadMean: 5,
    actualLeadStd: 2.5,
    minLotSize: 100,
    serviceLevel: 0.95
  });

  assert.ok(volatileVendor.dynamicEisbe > stableVendor.dynamicEisbe, "Higher lead time std dev must increase Dynamic Safety Stock (EISBE)");
  assert.ok(volatileVendor.dynamicMinbe > stableVendor.dynamicMinbe, "Higher EISBE must raise Reorder Point (MINBE)");
  assert.ok(volatileVendor.recommendedPrQty >= 100, "Recommended Auto-PR quantity must obey Minimum Lot Size (BSTMI)");
});

test("9. API Integration: GET /api/overview, /api/forecast, and /api/governance return complete Gold metrics", async () => {
  const callApi = makeApiCaller();

  const ov = await callApi("GET", "/api/overview");
  assert.equal(ov.status, 200);
  assert.equal(ov.data.kpis.total_sku_plants, 14);
  assert.ok(ov.data.kpis.auto_mrp_prs >= 3, "Must automatically generate SAP EBAN PRs for low-stock SKUs");

  const fc = await callApi("GET", "/api/forecast?matnr=MAT-1001&werks=1000");
  assert.equal(fc.status, 200);
  assert.equal(fc.data.forecasts.length, 30);
  assert.equal(fc.data.history.length, 60);

  const gov = await callApi("GET", "/api/governance");
  assert.equal(gov.status, 200);
  assert.equal(gov.data.vendors.length, 4);
  assert.ok(gov.data.quarantineLogs.length >= 7);
});

test("10. API Integration: What-If Service Level & Lead Time Shock Simulation updates Dynamic Safety Stock live", async () => {
  const callApi = makeApiCaller();

  const baseRes = await callApi("GET", "/api/mrp/inventory?werks=1000&serviceLevel=0.95&leadTimeShock=0");
  const shockRes = await callApi("GET", "/api/mrp/inventory?werks=1000&serviceLevel=0.99&leadTimeShock=4");

  assert.equal(baseRes.status, 200);
  assert.equal(shockRes.status, 200);
  assert.equal(shockRes.data.simulation.isSimulated, true);

  const baseItem = baseRes.data.items.find(i => i.matnr === "MAT-1001");
  const shockItem = shockRes.data.items.find(i => i.matnr === "MAT-1001");
  assert.ok(shockItem.dynamic_eisbe > baseItem.dynamic_eisbe);
  assert.ok(shockItem.dynamic_minbe > baseItem.dynamic_minbe);
});

test("11. API Integration: End-to-End SAP P2P Workflow (ME54N PR Release -> ME59N Convert to PO updates Open PO)", async () => {
  const callApi = makeApiCaller();

  const prList = await callApi("GET", "/api/pr");
  assert.equal(prList.status, 200);
  const pendingPr = prList.data.requisitions.find(r => r.estkz === "B" && r.frgkz === "N");
  assert.ok(pendingPr, "Must have at least one pending Auto-MRP PR (ESTKZ='B', FRGKZ='N')");

  // Cannot convert before releasing
  const blockedConvert = await callApi("POST", `/api/pr/${pendingPr.banfn}/convert-po`);
  assert.equal(blockedConvert.status, 400);

  // Step 1: ME54N Release PR (N -> R)
  const relRes = await callApi("POST", `/api/pr/${pendingPr.banfn}/release`);
  assert.equal(relRes.status, 200);
  assert.equal(relRes.data.status, "RELEASED");

  // Step 2: ME59N Convert PR to Open PO (R -> C, inserts into EKKO/EKPO and refreshes fact_inventory_position)
  const convRes = await callApi("POST", `/api/pr/${pendingPr.banfn}/convert-po`);
  assert.equal(convRes.status, 201);
  assert.equal(convRes.data.status, "CONVERTED_TO_PO");
  assert.ok(convRes.data.ebeln.startsWith("PO"));

  const updatedInv = await callApi("GET", `/api/mrp/inventory?werks=${pendingPr.werks}`);
  const item = updatedInv.data.items.find(i => i.matnr === pendingPr.matnr);
  assert.ok(item.open_po_qty >= pendingPr.menge, "Open PO qty in Gold fact_inventory_position must reflect newly converted PO");
});

test("12. API Security: SAP Explorer strictly enforces table allowlist and rejects SQL injection attempts", async () => {
  const callApi = makeApiCaller();

  const okRes = await callApi("GET", "/api/sap-explorer?table=silver_mara&limit=10");
  assert.equal(okRes.status, 200);
  assert.equal(okRes.data.rows.length, 10);

  const badRes = await callApi("GET", "/api/sap-explorer?table=silver_mara;DROP%20TABLE%20silver_mara");
  assert.equal(badRes.status, 400);
});

test("13. Pipeline Idempotency: duplicate batch_id skips cleanly and identical extract does not duplicate Bronze rows", () => {
  const db = initDatabase(":memory:");
  const ds = generateSapDataset({ historyDays: 90 });

  const r1 = runLakehousePipeline(db, ds, { batchId: "batch_idem_01" });
  assert.ok(r1.bronzeRows > 0);
  const vbapCountAfterFirst = db.prepare("SELECT COUNT(*) AS c FROM bronze_vbap").get().c;
  assert.equal(vbapCountAfterFirst, ds.tables.vbap.length);

  // Re-running exact same batch_id is a safe no-op (no UNIQUE constraint error)
  const rSameBatch = runLakehousePipeline(db, ds, { batchId: "batch_idem_01" });
  assert.equal(rSameBatch.skipped, true);
  assert.equal(rSameBatch.status, "ALREADY_COMPLETED");

  // Re-running identical extract under a new batch_id does NOT re-append duplicate rows into Bronze
  const rNewBatchSameData = runLakehousePipeline(db, ds, { batchId: "batch_idem_02" });
  assert.equal(rNewBatchSameData.bronzeRows, 0);
  assert.equal(db.prepare("SELECT COUNT(*) AS c FROM bronze_vbap").get().c, vbapCountAfterFirst);
  db.close();
});

test("14. Operational Store Replay: ops_purchase_requisitions and ops_purchase_orders survive Silver rebuilds", () => {
  const db = initDatabase(":memory:");
  const ds = generateSapDataset({ historyDays: 90 });

  runLakehousePipeline(db, ds, { batchId: "batch_ops_01" });
  const autoPr = db.prepare("SELECT * FROM ops_purchase_requisitions WHERE estkz = 'B' LIMIT 1").get();
  assert.ok(autoPr, "Auto-MRP PR must be persisted in ops_purchase_requisitions");

  // Simulate operational transition to Converted ('C') + corresponding PO in ops_purchase_orders
  db.prepare("UPDATE ops_purchase_requisitions SET frgkz = 'C', converted_ebeln = 'PO9990001' WHERE banfn = ?").run(autoPr.banfn);
  db.prepare(`
    INSERT INTO ops_purchase_orders (ebeln, ebelp, bedat, lifnr, ekorg, bsart, banfn, matnr, werks, menge, netpr, elikz)
    VALUES ('PO9990001', '00010', ?, ?, 'P100', 'NB', ?, ?, ?, ?, 150, '')
  `).run(autoPr.badat, autoPr.lifnr, autoPr.banfn, autoPr.matnr, autoPr.werks, autoPr.menge);

  // Trigger a fresh pipeline rebuild; operational PR status and PO must survive in Silver
  runLakehousePipeline(db, ds, { batchId: "batch_ops_02" });

  const replayedPr = db.prepare("SELECT * FROM silver_purchase_requisitions WHERE banfn = ?").get(autoPr.banfn);
  assert.equal(replayedPr.frgkz, "C");
  assert.equal(replayedPr.converted_ebeln, "PO9990001");

  const replayedPo = db.prepare("SELECT * FROM silver_purchase_orders WHERE ebeln = 'PO9990001'").get();
  assert.ok(replayedPo);
  assert.equal(replayedPo.menge, autoPr.menge);
  db.close();
});

test("15. Date Spine & Movement 261/561 Reconciliation: missing sales days zero-fill without breaking calendar", () => {
  const db = initDatabase(":memory:");
  const ds = generateSapDataset({ historyDays: 90 });

  // Drop all sales orders for MAT-1001 on one calendar day to create a gap
  const droppedDate = ds.meta.startDate;
  const droppedVbelns = new Set(
    ds.tables.vbap
      .filter(i => i.matnr === "MAT-1001" && i.werks === "1000")
      .map(i => i.vbeln)
  );
  const vbelnsOnDay = new Set(
    ds.tables.vbak.filter(h => h.erdat === droppedDate && droppedVbelns.has(h.vbeln)).map(h => h.vbeln)
  );
  ds.tables.vbap = ds.tables.vbap.filter(i => !vbelnsOnDay.has(i.vbeln));

  // Inject balanced 561 (+30) and 261 (-30) movements on MAT-1001 / 1000 so net stock stays reconciled
  ds.tables.mseg.push(
    { mblnr: "MD88000001", mjahr: 2026, zeile: "0001", budat: droppedDate, bwart: "561", matnr: "MAT-1001", werks: "1000", lgort: "0001", menge: 30, shkzg: "S", ebeln: null, vbeln: null },
    { mblnr: "MD88000002", mjahr: 2026, zeile: "0001", budat: droppedDate, bwart: "261", matnr: "MAT-1001", werks: "1000", lgort: "0001", menge: 30, shkzg: "H", ebeln: null, vbeln: null }
  );

  runLakehousePipeline(db, ds, { batchId: "batch_spine_01" });

  const spineRows = db
    .prepare("SELECT * FROM fact_daily_demand WHERE matnr = 'MAT-1001' AND werks = '1000' ORDER BY demand_date ASC")
    .all();
  assert.equal(spineRows.length, 90, "Date spine must keep all 90 calendar days");
  assert.equal(spineRows[0].demand_date, droppedDate);
  assert.equal(spineRows[0].order_qty, 0, "Missing sales day must be zero-filled");

  const activeDays = db
    .prepare("SELECT active_days FROM v_abc_xyz_classification WHERE matnr = 'MAT-1001' AND werks = '1000'")
    .get().active_days;
  assert.equal(activeDays, 89, "v_abc_xyz_classification active_days must exclude zero-demand spine days");

  const recon = db
    .prepare("SELECT reconciliation_status, variance_qty FROM silver_inventory_reconciliation WHERE matnr = 'MAT-1001' AND werks = '1000'")
    .get();
  assert.equal(recon.reconciliation_status, "MATCHED");
  db.close();
});

test("16. API Integration: ME54N/ME59N PR->PO conversions persist across POST /api/pipeline/run rebuilds", async () => {
  assert.equal(runCountAtImport, 0, "Requiring src/server.js must not eagerly run the pipeline at import time");

  const callApi = makeApiCaller();
  const prListBefore = await callApi("GET", "/api/pr");
  let targetPr = prListBefore.data.requisitions.find(r => r.frgkz === "N");
  let convertedEbeln;

  if (targetPr) {
    const rel = await callApi("POST", `/api/pr/${targetPr.banfn}/release`);
    assert.equal(rel.status, 200);
    const conv = await callApi("POST", `/api/pr/${targetPr.banfn}/convert-po`);
    assert.equal(conv.status, 201);
    convertedEbeln = conv.data.ebeln;
  } else {
    targetPr = prListBefore.data.requisitions.find(r => r.frgkz === "C");
    assert.ok(targetPr, "Expected at least one converted PR");
    convertedEbeln = targetPr.converted_ebeln;
  }

  // Trigger full Medallion pipeline rebuild via API
  const rerun = await callApi("POST", "/api/pipeline/run", { body: { serviceLevel: 0.95 } });
  assert.equal(rerun.status, 201);

  // Verify the converted PR status ('C') and created PO survived the Silver rebuild
  const prListAfter = await callApi("GET", "/api/pr");
  const persistedPr = prListAfter.data.requisitions.find(r => r.banfn === targetPr.banfn);
  assert.ok(persistedPr, "Converted PR must still exist after pipeline rerun");
  assert.equal(persistedPr.frgkz, "C");
  assert.equal(persistedPr.converted_ebeln, convertedEbeln);

  const invAfter = await callApi("GET", `/api/mrp/inventory?werks=${targetPr.werks}`);
  const itemAfter = invAfter.data.items.find(i => i.matnr === targetPr.matnr);
  assert.ok(itemAfter.open_po_qty >= targetPr.menge, "Open PO quantity must still include converted PO after pipeline rerun");
});

test("17. API Security: static handler serves public index.html and blocks encoded path traversal", async () => {
  const callApi = makeApiCaller();

  const homeRes = await callApi("GET", "/");
  assert.equal(homeRes.status, 200);
  assert.ok(homeRes.raw.includes("<!DOCTYPE html>") || homeRes.raw.includes("<html"), "GET / must stream public/index.html");

  const traversalSlash = await callApi("GET", "/..%2fpackage.json");
  assert.equal(traversalSlash.status, 403);

  const traversalBackslash = await callApi("GET", "/..%5cpackage.json");
  assert.ok([403, 404].includes(traversalBackslash.status), "Encoded backslash traversal must never expose package.json");
  assert.ok(!traversalBackslash.raw.includes('"sap-supply-chain-lakehouse"'));

  const malformed = await callApi("GET", "/%E0%A4%A");
  assert.equal(malformed.status, 400);
});
