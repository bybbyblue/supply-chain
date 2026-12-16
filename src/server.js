/* ==========================================================================
   src/server.js
   SAP S/4HANA Supply Chain Lakehouse — Node.js HTTP Server & REST API
   (Zero External Dependencies: node:http, node:sqlite, node:crypto)
   ========================================================================== */

const http = require("node:http");
const fs = require("node:fs");
const path = require("node:path");
const { URL } = require("node:url");

const { initDatabase, DEFAULT_DB_PATH } = require("./db/database");
const {
  generateSapDataset,
  writeRawSapFiles,
  readRawSapFiles,
  DEFAULT_RAW_DIR
} = require("./generator/generateSapData");
const { runLakehousePipeline, refreshInventoryPosition } = require("./pipeline/runLakehousePipeline");
const { calculateStochasticMRP } = require("./ml/mrpEngine");

const PORT = Number(process.env.PORT) || 3000;
const PUBLIC_DIR = path.resolve(__dirname, "../public");
const DB_PATH = process.env.DB_PATH || DEFAULT_DB_PATH;

const db = initDatabase(DB_PATH);

function loadOrGenerateDataset() {
  if (DB_PATH !== ":memory:" && fs.existsSync(DEFAULT_RAW_DIR) && fs.existsSync(path.join(DEFAULT_RAW_DIR, "_meta.json"))) {
    return readRawSapFiles(DEFAULT_RAW_DIR);
  }
  const ds = generateSapDataset();
  if (DB_PATH !== ":memory:") {
    writeRawSapFiles(ds, DEFAULT_RAW_DIR);
  }
  return ds;
}

// Explicit, idempotent bootstrap helper (no longer runs as a side effect on `require("./server")`)
let isBootstrapped = false;
function ensureBootstrapped() {
  if (isBootstrapped) return;
  const runCount = db.prepare("SELECT COUNT(*) AS cnt FROM pipeline_run_log").get().cnt;
  if (runCount === 0) {
    runLakehousePipeline(db, loadOrGenerateDataset());
  }
  isBootstrapped = true;
}

const MIME_TYPES = {
  ".html": "text/html; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".js": "application/javascript; charset=utf-8",
  ".json": "application/json; charset=utf-8",
  ".svg": "image/svg+xml",
  ".ico": "image/x-icon"
};

const ALLOWED_EXPLORER_TABLES = new Map([
  ["silver_mara", { label: "MARA — Material Master (Silver)", layer: "Silver" }],
  ["silver_marc", { label: "MARC — Plant MRP Parameters (Silver)", layer: "Silver" }],
  ["silver_mard", { label: "MARD — Storage Location Stock (Silver)", layer: "Silver" }],
  ["silver_lfa1", { label: "LFA1 — Vendor Master (Silver)", layer: "Silver" }],
  ["silver_kna1", { label: "KNA1 — Customer Master (Silver)", layer: "Silver" }],
  ["silver_sales_orders", { label: "VBAK/VBAP — Sales Orders O2C (Silver)", layer: "Silver" }],
  ["silver_purchase_orders", { label: "EKKO/EKPO — Purchase Orders P2P (Silver)", layer: "Silver" }],
  ["silver_material_movements", { label: "MSEG — Inventory Movements 101/601 (Silver)", layer: "Silver" }],
  ["silver_purchase_requisitions", { label: "EBAN — Purchase Requisitions (Silver)", layer: "Silver" }],
  ["dim_material", { label: "dim_material — Conformed Material Dimension (Gold)", layer: "Gold" }],
  ["dim_vendor", { label: "dim_vendor — Vendor OTIF & Lead Time (Gold)", layer: "Gold" }],
  ["fact_inventory_position", { label: "fact_inventory_position — MRP Snapshot (Gold)", layer: "Gold" }],
  ["gold_model_backtest", { label: "gold_model_backtest — ML vs Baseline Metrics (Gold)", layer: "Gold" }],
  ["v_abc_xyz_classification", { label: "v_abc_xyz_classification — SQL Pareto Window View (Gold)", layer: "Gold View" }],
  ["v_daily_demand_rolling", { label: "v_daily_demand_rolling — SQL 7D Moving Avg View (Gold)", layer: "Gold View" }],
  ["ops_purchase_requisitions", { label: "ops_purchase_requisitions — Operational PR Store", layer: "Ops Store" }],
  ["ops_purchase_orders", { label: "ops_purchase_orders — Operational Converted PO Store", layer: "Ops Store" }],
  ["bronze_ingest_manifest", { label: "bronze_ingest_manifest — SHA-256 Extract Deduplication", layer: "Bronze DQ" }],
  ["dq_quarantine_log", { label: "dq_quarantine_log — Bronze Data Quality Audit Trail", layer: "Bronze DQ" }]
]);

function sendJson(res, statusCode, payload) {
  res.writeHead(statusCode, {
    "Content-Type": "application/json; charset=utf-8",
    "Cache-Control": "no-store"
  });
  res.end(JSON.stringify(payload));
}

function readJsonBody(req) {
  return new Promise((resolve, reject) => {
    let body = "";
    req.on("data", chunk => {
      body += chunk;
      if (body.length > 1e6) reject(new Error("Payload too large"));
    });
    req.on("end", () => {
      if (!body) return resolve({});
      try {
        resolve(JSON.parse(body));
      } catch {
        reject(new Error("Invalid JSON body"));
      }
    });
    req.on("error", reject);
  });
}

function getOverviewData() {
  const latestRun = db.prepare("SELECT * FROM pipeline_run_log ORDER BY run_id DESC LIMIT 1").get();
  const runHistory = db.prepare("SELECT * FROM pipeline_run_log ORDER BY run_id DESC LIMIT 10").all();

  const invAgg = db.prepare(`
    SELECT
      COUNT(*) AS total_sku_plants,
      ROUND(SUM(inventory_value_thb), 2) AS total_inventory_value_thb,
      SUM(CASE WHEN stock_status = 'CRITICAL_STOCKOUT_RISK' THEN 1 ELSE 0 END) AS critical_count,
      SUM(CASE WHEN stock_status = 'BELOW_ROP' THEN 1 ELSE 0 END) AS below_rop_count,
      SUM(CASE WHEN stock_status = 'HEALTHY' THEN 1 ELSE 0 END) AS healthy_count,
      SUM(CASE WHEN stock_status = 'EXCESS_OVERSTOCK' THEN 1 ELSE 0 END) AS overstock_count,
      ROUND(AVG(days_of_supply), 1) AS avg_days_of_supply
    FROM fact_inventory_position
  `).get();

  const prAgg = db.prepare(`
    SELECT
      COUNT(*) AS total_prs,
      SUM(CASE WHEN estkz = 'B' THEN 1 ELSE 0 END) AS auto_mrp_prs,
      SUM(CASE WHEN frgkz = 'N' THEN 1 ELSE 0 END) AS pending_release_prs,
      SUM(CASE WHEN frgkz = 'R' THEN 1 ELSE 0 END) AS released_prs,
      SUM(CASE WHEN frgkz = 'C' THEN 1 ELSE 0 END) AS converted_po_prs,
      ROUND(COALESCE(SUM(CASE WHEN frgkz IN ('N', 'R') THEN est_netwr ELSE 0 END), 0), 2) AS open_pr_value_thb
    FROM silver_purchase_requisitions
  `).get();

  const mlAgg = db.prepare(`
    SELECT
      COUNT(*) AS models_evaluated,
      ROUND(AVG(baseline_wape), 2) AS avg_baseline_wape,
      ROUND(AVG(ml_wape), 2) AS avg_ml_wape,
      ROUND(AVG(baseline_rmse), 2) AS avg_baseline_rmse,
      ROUND(AVG(ml_rmse), 2) AS avg_ml_rmse,
      ROUND(AVG(improvement_pct), 2) AS avg_improvement_pct,
      SUM(CASE WHEN ml_wape <= baseline_wape THEN 1 ELSE 0 END) AS ml_wins
    FROM gold_model_backtest
  `).get();

  const revenueAgg = db.prepare(`
    SELECT
      ROUND(SUM(net_revenue), 2) AS total_180d_revenue_thb,
      SUM(order_count) AS total_sales_orders,
      MIN(demand_date) AS start_date,
      MAX(demand_date) AS end_date
    FROM fact_daily_demand
  `).get();

  const abcXyzCells = db.prepare(`
    SELECT
      dm.abc_class,
      dm.xyz_class,
      COUNT(*) AS sku_count,
      ROUND(SUM(fip.inventory_value_thb), 2) AS inv_value_thb
    FROM dim_material dm
    JOIN fact_inventory_position fip ON dm.matnr = fip.matnr AND dm.werks = fip.werks
    GROUP BY dm.abc_class, dm.xyz_class
  `).all();

  const plantBreakdown = db.prepare(`
    SELECT
      dm.werks,
      dm.plant_name,
      COUNT(*) AS sku_count,
      ROUND(SUM(fip.inventory_value_thb), 2) AS inv_value_thb,
      SUM(CASE WHEN fip.stock_status IN ('CRITICAL_STOCKOUT_RISK', 'BELOW_ROP') THEN 1 ELSE 0 END) AS action_required_count,
      SUM(CASE WHEN fip.stock_status = 'EXCESS_OVERSTOCK' THEN 1 ELSE 0 END) AS overstock_count,
      ROUND(AVG(fip.days_of_supply), 1) AS avg_dos
    FROM dim_material dm
    JOIN fact_inventory_position fip ON dm.matnr = fip.matnr AND dm.werks = fip.werks
    GROUP BY dm.werks, dm.plant_name
    ORDER BY dm.werks ASC
  `).all();

  const topRiskItems = db.prepare(`
    SELECT
      fip.matnr, fip.werks, dm.maktx, dm.meins, dm.abc_class, dm.xyz_class,
      fip.labst_unrestricted, fip.open_po_qty, fip.open_pr_qty, fip.net_available_qty,
      fip.dynamic_eisbe, fip.dynamic_minbe, fip.days_of_supply, fip.stock_status
    FROM fact_inventory_position fip
    JOIN dim_material dm ON fip.matnr = dm.matnr AND fip.werks = dm.werks
    ORDER BY
      CASE fip.stock_status
        WHEN 'CRITICAL_STOCKOUT_RISK' THEN 1
        WHEN 'BELOW_ROP' THEN 2
        WHEN 'EXCESS_OVERSTOCK' THEN 3
        ELSE 4
      END,
      fip.days_of_supply ASC
    LIMIT 6
  `).all();

  return {
    latestRun,
    runHistory,
    kpis: {
      ...invAgg,
      ...prAgg,
      ...mlAgg,
      ...revenueAgg
    },
    abcXyzCells,
    plantBreakdown,
    topRiskItems
  };
}

function getMrpInventoryData({ werks = "ALL", status = "ALL", abc = "ALL", serviceLevel = 0.95, leadTimeShock = 0 } = {}) {
  const rows = db.prepare(`
    SELECT
      fip.*,
      dm.plant_name, dm.maktx, dm.matkl, dm.meins, dm.std_price, dm.dismm, dm.bstmi,
      dm.primary_lifnr, dm.primary_vendor_name, dm.abc_class, dm.xyz_class
    FROM fact_inventory_position fip
    JOIN dim_material dm ON fip.matnr = dm.matnr AND fip.werks = dm.werks
    ORDER BY
      CASE fip.stock_status
        WHEN 'CRITICAL_STOCKOUT_RISK' THEN 1
        WHEN 'BELOW_ROP' THEN 2
        WHEN 'EXCESS_OVERSTOCK' THEN 3
        ELSE 4
      END,
      fip.werks ASC, fip.matnr ASC
  `).all();

  const isSimulated = Math.abs(serviceLevel - 0.95) > 0.001 || Math.abs(leadTimeShock) > 0.001;

  const enriched = rows
    .map(r => {
      if (!isSimulated) return { ...r, is_simulated: false };
      const simLead = Math.max(1, Number((r.actual_lead_mean + leadTimeShock).toFixed(2)));
      const sim = calculateStochasticMRP({
        labstUnrestricted: r.labst_unrestricted,
        insmeQuality: r.insme_quality,
        spemeBlocked: r.speme_blocked,
        openPoQty: r.open_po_qty,
        openPrQty: r.open_pr_qty,
        avgDailyForecast: r.avg_daily_forecast,
        demandStdDev: r.demand_std_dev,
        actualLeadMean: simLead,
        actualLeadStd: r.actual_lead_std,
        minLotSize: r.bstmi,
        serviceLevel
      });
      return {
        ...r,
        actual_lead_mean: simLead,
        dynamic_eisbe: sim.dynamicEisbe,
        dynamic_minbe: sim.dynamicMinbe,
        stock_status: sim.stockStatus,
        recommended_pr_qty: sim.recommendedPrQty,
        is_simulated: true
      };
    })
    .filter(r => (werks === "ALL" || r.werks === werks))
    .filter(r => (status === "ALL" || r.stock_status === status))
    .filter(r => (abc === "ALL" || r.abc_class === abc));

  return {
    simulation: { serviceLevel, leadTimeShock, isSimulated },
    items: enriched
  };
}

function getForecastData(matnr, werks) {
  const catalog = db.prepare(`
    SELECT dm.matnr, dm.werks, dm.maktx, dm.plant_name, dm.abc_class, dm.xyz_class,
           bt.ml_wape, bt.baseline_wape, bt.improvement_pct
    FROM dim_material dm
    LEFT JOIN gold_model_backtest bt ON dm.matnr = bt.matnr AND dm.werks = bt.werks
    ORDER BY dm.werks ASC, dm.matnr ASC
  `).all();

  const selected = catalog.find(c => c.matnr === matnr && c.werks === werks) || catalog[0];
  if (!selected) return { catalog: [], selected: null, history: [], forecasts: [], backtest: null };

  const history = db.prepare(`
    SELECT demand_date, order_qty, net_revenue, rolling_7d_avg_qty, prev_week_same_day_qty, cumulative_revenue_thb
    FROM v_daily_demand_rolling
    WHERE matnr = ? AND werks = ?
    ORDER BY demand_date DESC
    LIMIT 60
  `).all(selected.matnr, selected.werks).reverse();

  const forecasts = db.prepare(`
    SELECT forecast_date, horizon_day, baseline_ma_qty, ml_forecast_qty, lower_ci_95, upper_ci_95
    FROM gold_demand_forecasts
    WHERE matnr = ? AND werks = ?
    ORDER BY horizon_day ASC
  `).all(selected.matnr, selected.werks);

  const backtest = db.prepare(`
    SELECT * FROM gold_model_backtest
    WHERE matnr = ? AND werks = ?
  `).get(selected.matnr, selected.werks);

  const allBacktests = db.prepare(`
    SELECT bt.*, dm.maktx, dm.abc_class, dm.xyz_class
    FROM gold_model_backtest bt
    JOIN dim_material dm ON bt.matnr = dm.matnr AND bt.werks = dm.werks
    ORDER BY bt.improvement_pct DESC
  `).all();

  return { catalog, selected, history, forecasts, backtest, allBacktests };
}

function upsertOpsPrState(pr, { frgkz, convertedEbeln = null }) {
  const latestBatchId =
    db.prepare("SELECT batch_id FROM pipeline_run_log ORDER BY run_id DESC LIMIT 1").get()?.batch_id || "ops_api";
  db.prepare(`
    INSERT INTO ops_purchase_requisitions (
      banfn, bnfpo, matnr, werks, menge, meins, badat, lfdat,
      estkz, frgkz, lifnr, est_netwr, converted_ebeln, notes, created_batch_id, updated_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, datetime('now'))
    ON CONFLICT(banfn, bnfpo) DO UPDATE SET
      frgkz = excluded.frgkz,
      converted_ebeln = COALESCE(excluded.converted_ebeln, ops_purchase_requisitions.converted_ebeln),
      updated_at = datetime('now')
  `).run(
    pr.banfn,
    pr.bnfpo,
    pr.matnr,
    pr.werks,
    pr.menge,
    pr.meins,
    pr.badat,
    pr.lfdat,
    pr.estkz,
    frgkz,
    pr.lifnr,
    pr.est_netwr,
    convertedEbeln,
    pr.notes || null,
    latestBatchId
  );
}

function getPrList() {
  return db.prepare(`
    SELECT
      pr.*,
      dm.maktx, dm.plant_name, dm.abc_class, dm.xyz_class,
      v.name1 AS vendor_name,
      fip.labst_unrestricted, fip.dynamic_minbe, fip.stock_status
    FROM silver_purchase_requisitions pr
    JOIN dim_material dm ON pr.matnr = dm.matnr AND pr.werks = dm.werks
    JOIN silver_lfa1 v ON pr.lifnr = v.lifnr
    LEFT JOIN fact_inventory_position fip ON pr.matnr = fip.matnr AND pr.werks = fip.werks
    ORDER BY
      CASE pr.frgkz WHEN 'N' THEN 1 WHEN 'R' THEN 2 ELSE 3 END,
      pr.banfn DESC
  `).all();
}

function getGovernanceData() {
  const layerCounts = {
    bronze: {
      vbak_vbap: db.prepare("SELECT COUNT(*) AS c FROM bronze_vbap").get().c,
      ekko_ekpo: db.prepare("SELECT COUNT(*) AS c FROM bronze_ekpo").get().c,
      mseg: db.prepare("SELECT COUNT(*) AS c FROM bronze_mseg").get().c,
      master_rows:
        db.prepare("SELECT COUNT(*) AS c FROM bronze_mara").get().c +
        db.prepare("SELECT COUNT(*) AS c FROM bronze_marc").get().c +
        db.prepare("SELECT COUNT(*) AS c FROM bronze_mard").get().c
    },
    silver: {
      sales_orders: db.prepare("SELECT COUNT(*) AS c FROM silver_sales_orders").get().c,
      purchase_orders: db.prepare("SELECT COUNT(*) AS c FROM silver_purchase_orders").get().c,
      movements: db.prepare("SELECT COUNT(*) AS c FROM silver_material_movements").get().c,
      purchase_requisitions: db.prepare("SELECT COUNT(*) AS c FROM silver_purchase_requisitions").get().c
    },
    gold: {
      dim_material: db.prepare("SELECT COUNT(*) AS c FROM dim_material").get().c,
      fact_daily_demand: db.prepare("SELECT COUNT(*) AS c FROM fact_daily_demand").get().c,
      forecasts_30d: db.prepare("SELECT COUNT(*) AS c FROM gold_demand_forecasts").get().c,
      inventory_snapshots: db.prepare("SELECT COUNT(*) AS c FROM fact_inventory_position").get().c
    }
  };

  const vendors = db.prepare("SELECT * FROM dim_vendor ORDER BY otif_pct ASC").all();
  const reconciliation = db.prepare(`
    SELECT r.*, mk.maktx
    FROM silver_inventory_reconciliation r
    JOIN silver_makt mk ON r.matnr = mk.matnr AND mk.spras = 'TH'
    ORDER BY CASE r.reconciliation_status WHEN 'DISCREPANCY' THEN 1 ELSE 2 END, r.werks, r.matnr
  `).all();

  const quarantineSummary = db.prepare("SELECT * FROM v_dq_governance_summary ORDER BY latest_logged_at DESC").all();
  const quarantineLogs = db.prepare("SELECT * FROM dq_quarantine_log ORDER BY quarantine_id DESC LIMIT 60").all();
  const pipelineRuns = db.prepare("SELECT * FROM pipeline_run_log ORDER BY run_id DESC LIMIT 15").all();

  return { layerCounts, vendors, reconciliation, quarantineSummary, quarantineLogs, pipelineRuns };
}

const server = http.createServer(async (req, res) => {
  try {
    const parsedUrl = new URL(req.url, `http://${req.headers.host || "localhost"}`);
    const pathname = parsedUrl.pathname;

    // 1. GET /api/overview
    if (req.method === "GET" && pathname === "/api/overview") {
      return sendJson(res, 200, getOverviewData());
    }

    // 2. GET /api/mrp/inventory
    if (req.method === "GET" && pathname === "/api/mrp/inventory") {
      const werks = parsedUrl.searchParams.get("werks") || "ALL";
      const status = parsedUrl.searchParams.get("status") || "ALL";
      const abc = parsedUrl.searchParams.get("abc") || "ALL";
      const serviceLevel = Math.min(0.995, Math.max(0.85, Number(parsedUrl.searchParams.get("serviceLevel")) || 0.95));
      const leadTimeShock = Math.min(10, Math.max(-3, Number(parsedUrl.searchParams.get("leadTimeShock")) || 0));
      return sendJson(res, 200, getMrpInventoryData({ werks, status, abc, serviceLevel, leadTimeShock }));
    }

    // 3. GET /api/forecast
    if (req.method === "GET" && pathname === "/api/forecast") {
      const matnr = parsedUrl.searchParams.get("matnr") || "MAT-1001";
      const werks = parsedUrl.searchParams.get("werks") || "1000";
      return sendJson(res, 200, getForecastData(matnr, werks));
    }

    // 4. GET /api/pr
    if (req.method === "GET" && pathname === "/api/pr") {
      return sendJson(res, 200, { requisitions: getPrList() });
    }

    // 5. POST /api/pr/:banfn/release (SAP T-Code ME54N — Approve/Release PR)
    const releaseMatch = pathname.match(/^\/api\/pr\/([^/]+)\/release$/);
    if (req.method === "POST" && releaseMatch) {
      const banfn = decodeURIComponent(releaseMatch[1]);
      const pr = db.prepare("SELECT * FROM silver_purchase_requisitions WHERE banfn = ?").get(banfn);
      if (!pr) return sendJson(res, 404, { error: `Purchase Requisition ${banfn} not found in EBAN` });
      if (pr.frgkz !== "N") {
        return sendJson(res, 400, { error: `PR ${banfn} is already in status '${pr.frgkz}' and cannot be released again` });
      }
      db.exec("BEGIN TRANSACTION;");
      try {
        db.prepare("UPDATE silver_purchase_requisitions SET frgkz = 'R' WHERE banfn = ?").run(banfn);
        upsertOpsPrState(pr, { frgkz: "R" });
        db.exec("COMMIT;");
      } catch (err) {
        db.exec("ROLLBACK;");
        throw err;
      }
      return sendJson(res, 200, {
        status: "RELEASED",
        tcode: "ME54N",
        message: `PR ${banfn} released successfully (FRGKZ: N -> R). Ready for PO conversion (ME59N).`,
        requisitions: getPrList()
      });
    }

    // 6. POST /api/pr/:banfn/convert-po (SAP T-Code ME59N — Convert Released PR into SAP PO in EKKO/EKPO)
    const convertMatch = pathname.match(/^\/api\/pr\/([^/]+)\/convert-po$/);
    if (req.method === "POST" && convertMatch) {
      const banfn = decodeURIComponent(convertMatch[1]);
      const pr = db.prepare("SELECT * FROM silver_purchase_requisitions WHERE banfn = ?").get(banfn);
      if (!pr) return sendJson(res, 404, { error: `Purchase Requisition ${banfn} not found in EBAN` });
      if (pr.frgkz === "C") {
        return sendJson(res, 400, { error: `PR ${banfn} was already converted to PO ${pr.converted_ebeln}` });
      }
      if (pr.frgkz !== "R") {
        return sendJson(res, 400, { error: `PR ${banfn} must be Released (ME54N) before converting to a Purchase Order` });
      }

      const maxPoNum = db.prepare(`
        SELECT COALESCE(MAX(CAST(SUBSTR(ebeln, 3) AS INTEGER)), 4600000) AS max_num
        FROM (
          SELECT ebeln FROM silver_purchase_orders WHERE ebeln GLOB 'PO[0-9]*'
          UNION ALL
          SELECT ebeln FROM ops_purchase_orders WHERE ebeln GLOB 'PO[0-9]*'
        )
      `).get().max_num;
      const newEbeln = `PO${String(Math.max(4600001, maxPoNum + 1)).padStart(7, "0")}`;
      const unitNetPrice = pr.menge > 0 ? Number((pr.est_netwr / pr.menge).toFixed(2)) : 100;

      db.exec("BEGIN TRANSACTION;");
      try {
        db.prepare(`
          INSERT INTO silver_purchase_orders (ebeln, ebelp, bedat, lifnr, ekorg, bsart, banfn, matnr, werks, menge, netpr, elikz)
          VALUES (?, '00010', ?, ?, 'P100', 'NB', ?, ?, ?, ?, ?, '')
        `).run(newEbeln, pr.badat, pr.lifnr, pr.banfn, pr.matnr, pr.werks, pr.menge, unitNetPrice);

        db.prepare(`
          INSERT INTO ops_purchase_orders (ebeln, ebelp, bedat, lifnr, ekorg, bsart, banfn, matnr, werks, menge, netpr, elikz)
          VALUES (?, '00010', ?, ?, 'P100', 'NB', ?, ?, ?, ?, ?, '')
          ON CONFLICT(ebeln, ebelp) DO UPDATE SET
            elikz = excluded.elikz,
            menge = excluded.menge,
            netpr = excluded.netpr
        `).run(newEbeln, pr.badat, pr.lifnr, pr.banfn, pr.matnr, pr.werks, pr.menge, unitNetPrice);

        db.prepare(`
          UPDATE silver_purchase_requisitions
          SET frgkz = 'C', converted_ebeln = ?
          WHERE banfn = ?
        `).run(newEbeln, banfn);

        upsertOpsPrState(pr, { frgkz: "C", convertedEbeln: newEbeln });

        refreshInventoryPosition(db);
        db.exec("COMMIT;");
      } catch (err) {
        db.exec("ROLLBACK;");
        throw err;
      }

      return sendJson(res, 201, {
        status: "CONVERTED_TO_PO",
        tcode: "ME59N",
        ebeln: newEbeln,
        message: `Converted PR ${banfn} into Open Purchase Order ${newEbeln} (EKKO/EKPO) and refreshed MRP Net Stock.`,
        requisitions: getPrList()
      });
    }

    // 7. GET /api/governance
    if (req.method === "GET" && pathname === "/api/governance") {
      return sendJson(res, 200, getGovernanceData());
    }

    // 8. POST /api/pipeline/run — Re-trigger Medallion Pipeline & MRP Run (MD01)
    if (req.method === "POST" && pathname === "/api/pipeline/run") {
      const body = await readJsonBody(req);
      const serviceLevel = Math.min(0.995, Math.max(0.85, Number(body.serviceLevel) || 0.95));
      const report = runLakehousePipeline(db, loadOrGenerateDataset(), { serviceLevel });
      return sendJson(res, 201, {
        status: "PIPELINE_COMPLETED",
        report,
        overview: getOverviewData()
      });
    }

    // 9. GET /api/sap-explorer — Allowlisted Read-Only SAP ERP & Gold View Table Browser
    if (req.method === "GET" && pathname === "/api/sap-explorer") {
      const table = parsedUrl.searchParams.get("table") || "silver_mara";
      const limit = Math.min(100, Math.max(5, Number(parsedUrl.searchParams.get("limit")) || 50));

      if (!ALLOWED_EXPLORER_TABLES.has(table)) {
        return sendJson(res, 400, { error: `Table '${table}' is not in the SAP Explorer allowlist` });
      }

      const rows = db.prepare(`SELECT * FROM ${table} LIMIT ?`).all(limit);
      const totalCount = db.prepare(`SELECT COUNT(*) AS cnt FROM ${table}`).get().cnt;
      const columns = rows.length > 0 ? Object.keys(rows[0]) : [];

      return sendJson(res, 200, {
        table,
        meta: ALLOWED_EXPLORER_TABLES.get(table),
        totalCount,
        columns,
        rows,
        availableTables: Array.from(ALLOWED_EXPLORER_TABLES.entries()).map(([name, info]) => ({ name, ...info }))
      });
    }

    // 10. Static Frontend Assets from public/ (strictly confined to PUBLIC_DIR)
    let decodedPathname;
    try {
      decodedPathname = decodeURIComponent(pathname === "/" ? "/index.html" : pathname);
    } catch {
      return sendJson(res, 400, { error: "Malformed URL path" });
    }
    if (decodedPathname.includes("\0")) {
      return sendJson(res, 400, { error: "Invalid URL path" });
    }
    const filePath = path.resolve(PUBLIC_DIR, "." + decodedPathname);
    if (!filePath.startsWith(PUBLIC_DIR + path.sep)) {
      return sendJson(res, 403, { error: "Forbidden" });
    }
    if (fs.existsSync(filePath) && fs.statSync(filePath).isFile()) {
      const ext = path.extname(filePath).toLowerCase();
      res.writeHead(200, { "Content-Type": MIME_TYPES[ext] || "application/octet-stream" });
      fs.createReadStream(filePath).pipe(res);
      return;
    }

    sendJson(res, 404, { error: "Not Found" });
  } catch (err) {
    sendJson(res, 500, { error: err.message || "Internal Server Error" });
  }
});

if (require.main === module) {
  ensureBootstrapped();
  server.listen(PORT, () => {
    console.log("=================================================================");
    console.log("SAP S/4HANA Supply Chain Lakehouse & Stochastic MRP Control Tower");
    console.log(`Executive Dashboard : http://localhost:${PORT}`);
    console.log(`Lakehouse SQLite DB : ${DB_PATH}`);
    console.log("=================================================================");
  });
}

module.exports = {
  server,
  db,
  ensureBootstrapped
};
