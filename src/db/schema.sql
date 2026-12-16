-- ============================================================================
-- src/db/schema.sql
-- SAP S/4HANA Supply Chain Medallion Lakehouse (Bronze -> Silver -> Gold)
-- ============================================================================

PRAGMA foreign_keys = ON;

-- ============================================================================
-- 1. BRONZE LAYER: Raw SAP Staging Tables & Data Governance Audit Trail
-- ============================================================================

CREATE TABLE IF NOT EXISTS bronze_mara (
    batch_id TEXT NOT NULL,
    matnr TEXT,
    mtart TEXT,
    matkl TEXT,
    meins TEXT,
    brgew REAL,
    std_price REAL,
    ingested_at TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS bronze_makt (
    batch_id TEXT NOT NULL,
    matnr TEXT,
    spras TEXT,
    maktx TEXT,
    ingested_at TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS bronze_marc (
    batch_id TEXT NOT NULL,
    matnr TEXT,
    werks TEXT,
    dismm TEXT,
    eisbe REAL,
    minbe REAL,
    plifz INTEGER,
    bstmi REAL,
    primary_lifnr TEXT,
    ingested_at TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS bronze_mard (
    batch_id TEXT NOT NULL,
    matnr TEXT,
    werks TEXT,
    lgort TEXT,
    labst REAL,
    insme REAL,
    speme REAL,
    opening_stock REAL,
    ingested_at TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS bronze_lfa1 (
    batch_id TEXT NOT NULL,
    lifnr TEXT,
    name1 TEXT,
    land1 TEXT,
    ort01 TEXT,
    ingested_at TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS bronze_kna1 (
    batch_id TEXT NOT NULL,
    kunnr TEXT,
    name1 TEXT,
    land1 TEXT,
    ort01 TEXT,
    kukla TEXT,
    ingested_at TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS bronze_vbak (
    batch_id TEXT NOT NULL,
    vbeln TEXT,
    erdat TEXT,
    kunnr TEXT,
    vkorg TEXT,
    auart TEXT,
    waerk TEXT,
    ingested_at TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS bronze_vbap (
    batch_id TEXT NOT NULL,
    vbeln TEXT,
    posnr TEXT,
    matnr TEXT,
    werks TEXT,
    kwmeng REAL,
    vrkme TEXT,
    netwr REAL,
    ingested_at TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS bronze_ekko (
    batch_id TEXT NOT NULL,
    ebeln TEXT,
    bedat TEXT,
    lifnr TEXT,
    ekorg TEXT,
    bsart TEXT,
    ingested_at TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS bronze_ekpo (
    batch_id TEXT NOT NULL,
    ebeln TEXT,
    ebelp TEXT,
    banfn TEXT,
    matnr TEXT,
    werks TEXT,
    menge REAL,
    netpr REAL,
    elikz TEXT,
    ingested_at TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS bronze_eban (
    batch_id TEXT NOT NULL,
    banfn TEXT,
    bnfpo TEXT,
    matnr TEXT,
    werks TEXT,
    menge REAL,
    meins TEXT,
    badat TEXT,
    lfdat TEXT,
    estkz TEXT,
    frgkz TEXT,
    lifnr TEXT,
    ingested_at TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS bronze_mseg (
    batch_id TEXT NOT NULL,
    mblnr TEXT,
    mjahr INTEGER,
    zeile TEXT,
    budat TEXT,
    bwart TEXT,
    matnr TEXT,
    werks TEXT,
    lgort TEXT,
    menge REAL,
    shkzg TEXT,
    ebeln TEXT,
    vbeln TEXT,
    ingested_at TEXT DEFAULT (datetime('now'))
);

-- Append-Only Data Quality Quarantine Audit Log (Preserves full batch history)
CREATE TABLE IF NOT EXISTS dq_quarantine_log (
    quarantine_id INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id TEXT NOT NULL,
    source_table TEXT NOT NULL,
    record_key TEXT NOT NULL,
    rule_code TEXT NOT NULL,
    severity TEXT NOT NULL DEFAULT 'ERROR',
    reason TEXT NOT NULL,
    raw_payload_json TEXT NOT NULL,
    logged_at TEXT DEFAULT (datetime('now'))
);

-- Bronze Ingest Manifest: one row per distinct source extract (SHA-256 of payload).
-- Re-delivering an identical extract does NOT re-append rows to bronze_* (idempotent ingestion).
CREATE TABLE IF NOT EXISTS bronze_ingest_manifest (
    source_hash TEXT PRIMARY KEY,
    first_batch_id TEXT NOT NULL,
    row_count INTEGER NOT NULL,
    ingested_at TEXT DEFAULT (datetime('now'))
);

-- Lakehouse Pipeline Execution Audit Trail
CREATE TABLE IF NOT EXISTS pipeline_run_log (
    run_id INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id TEXT NOT NULL UNIQUE,
    started_at TEXT NOT NULL,
    completed_at TEXT NOT NULL,
    bronze_rows INTEGER NOT NULL DEFAULT 0,
    quarantined_rows INTEGER NOT NULL DEFAULT 0,
    silver_rows INTEGER NOT NULL DEFAULT 0,
    forecast_rows INTEGER NOT NULL DEFAULT 0,
    auto_pr_generated INTEGER NOT NULL DEFAULT 0,
    dq_pass_rate_pct REAL NOT NULL DEFAULT 100.0,
    status TEXT NOT NULL DEFAULT 'SUCCESS'
);

-- ============================================================================
-- 1b. OPERATIONAL STORE: Write-side source of truth for documents created by this system
--     (Auto-MRP PRs + ME54N release / ME59N PO conversion). Silver is a rebuildable
--     projection; every pipeline run replays these rows on top of the SAP extract so
--     user actions are never lost when Silver is reloaded.
-- ============================================================================

CREATE TABLE IF NOT EXISTS ops_purchase_requisitions (
    banfn TEXT NOT NULL,
    bnfpo TEXT NOT NULL,
    matnr TEXT NOT NULL,
    werks TEXT NOT NULL,
    menge REAL NOT NULL CHECK (menge > 0),
    meins TEXT NOT NULL,
    badat TEXT NOT NULL,
    lfdat TEXT NOT NULL,
    estkz TEXT NOT NULL CHECK (estkz IN ('B', 'R')),
    frgkz TEXT NOT NULL DEFAULT 'N' CHECK (frgkz IN ('N', 'R', 'C')),
    lifnr TEXT NOT NULL,
    est_netwr REAL NOT NULL DEFAULT 0,
    converted_ebeln TEXT,
    notes TEXT,
    created_batch_id TEXT NOT NULL,
    created_at TEXT DEFAULT (datetime('now')),
    updated_at TEXT DEFAULT (datetime('now')),
    PRIMARY KEY (banfn, bnfpo)
);

CREATE TABLE IF NOT EXISTS ops_purchase_orders (
    ebeln TEXT NOT NULL,
    ebelp TEXT NOT NULL,
    bedat TEXT NOT NULL,
    lifnr TEXT NOT NULL,
    ekorg TEXT NOT NULL,
    bsart TEXT NOT NULL,
    banfn TEXT,
    matnr TEXT NOT NULL,
    werks TEXT NOT NULL,
    menge REAL NOT NULL CHECK (menge > 0),
    netpr REAL NOT NULL CHECK (netpr > 0),
    elikz TEXT NOT NULL DEFAULT '',
    created_at TEXT DEFAULT (datetime('now')),
    PRIMARY KEY (ebeln, ebelp)
);

-- ============================================================================
-- 2. SILVER LAYER: Validated, Conformed & Reconciled SAP ERP Entities
-- ============================================================================

CREATE TABLE IF NOT EXISTS silver_lfa1 (
    lifnr TEXT PRIMARY KEY,
    name1 TEXT NOT NULL,
    land1 TEXT NOT NULL DEFAULT 'TH',
    ort01 TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS silver_kna1 (
    kunnr TEXT PRIMARY KEY,
    name1 TEXT NOT NULL,
    land1 TEXT NOT NULL DEFAULT 'TH',
    ort01 TEXT NOT NULL,
    kukla TEXT NOT NULL DEFAULT 'A'
);

CREATE TABLE IF NOT EXISTS silver_mara (
    matnr TEXT PRIMARY KEY,
    mtart TEXT NOT NULL,
    matkl TEXT NOT NULL,
    meins TEXT NOT NULL,
    brgew REAL NOT NULL DEFAULT 1.0 CHECK (brgew >= 0),
    std_price REAL NOT NULL CHECK (std_price > 0)
);

CREATE TABLE IF NOT EXISTS silver_makt (
    matnr TEXT NOT NULL,
    spras TEXT NOT NULL DEFAULT 'TH',
    maktx TEXT NOT NULL,
    PRIMARY KEY (matnr, spras),
    FOREIGN KEY (matnr) REFERENCES silver_mara(matnr)
);

CREATE TABLE IF NOT EXISTS silver_marc (
    matnr TEXT NOT NULL,
    werks TEXT NOT NULL,
    dismm TEXT NOT NULL CHECK (dismm IN ('PD', 'VB', 'ND')),
    eisbe REAL NOT NULL DEFAULT 0 CHECK (eisbe >= 0),
    minbe REAL NOT NULL DEFAULT 0 CHECK (minbe >= 0),
    plifz INTEGER NOT NULL CHECK (plifz > 0),
    bstmi REAL NOT NULL DEFAULT 1 CHECK (bstmi > 0),
    primary_lifnr TEXT NOT NULL,
    PRIMARY KEY (matnr, werks),
    FOREIGN KEY (matnr) REFERENCES silver_mara(matnr),
    FOREIGN KEY (primary_lifnr) REFERENCES silver_lfa1(lifnr)
);

CREATE TABLE IF NOT EXISTS silver_mard (
    matnr TEXT NOT NULL,
    werks TEXT NOT NULL,
    lgort TEXT NOT NULL,
    labst REAL NOT NULL CHECK (labst >= 0),
    insme REAL NOT NULL DEFAULT 0 CHECK (insme >= 0),
    speme REAL NOT NULL DEFAULT 0 CHECK (speme >= 0),
    opening_stock REAL NOT NULL DEFAULT 0,
    PRIMARY KEY (matnr, werks, lgort),
    FOREIGN KEY (matnr) REFERENCES silver_mara(matnr)
);

CREATE TABLE IF NOT EXISTS silver_sales_orders (
    vbeln TEXT NOT NULL,
    posnr TEXT NOT NULL,
    erdat TEXT NOT NULL,
    kunnr TEXT NOT NULL,
    vkorg TEXT NOT NULL,
    auart TEXT NOT NULL,
    matnr TEXT NOT NULL,
    werks TEXT NOT NULL,
    kwmeng REAL NOT NULL CHECK (kwmeng > 0),
    vrkme TEXT NOT NULL,
    netwr REAL NOT NULL CHECK (netwr >= 0),
    waerk TEXT NOT NULL DEFAULT 'THB',
    PRIMARY KEY (vbeln, posnr),
    FOREIGN KEY (kunnr) REFERENCES silver_kna1(kunnr),
    FOREIGN KEY (matnr) REFERENCES silver_mara(matnr)
);

CREATE TABLE IF NOT EXISTS silver_purchase_orders (
    ebeln TEXT NOT NULL,
    ebelp TEXT NOT NULL,
    bedat TEXT NOT NULL,
    lifnr TEXT NOT NULL,
    ekorg TEXT NOT NULL,
    bsart TEXT NOT NULL,
    banfn TEXT,
    matnr TEXT NOT NULL,
    werks TEXT NOT NULL,
    menge REAL NOT NULL CHECK (menge > 0),
    netpr REAL NOT NULL CHECK (netpr > 0),
    elikz TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (ebeln, ebelp),
    FOREIGN KEY (lifnr) REFERENCES silver_lfa1(lifnr),
    FOREIGN KEY (matnr) REFERENCES silver_mara(matnr)
);

CREATE TABLE IF NOT EXISTS silver_material_movements (
    mblnr TEXT NOT NULL,
    mjahr INTEGER NOT NULL,
    zeile TEXT NOT NULL,
    budat TEXT NOT NULL,
    bwart TEXT NOT NULL CHECK (bwart IN ('101', '601', '261', '561')),
    matnr TEXT NOT NULL,
    werks TEXT NOT NULL,
    lgort TEXT NOT NULL,
    menge REAL NOT NULL CHECK (menge > 0),
    shkzg TEXT NOT NULL CHECK (shkzg IN ('S', 'H')),
    ebeln TEXT,
    vbeln TEXT,
    PRIMARY KEY (mblnr, mjahr, zeile),
    FOREIGN KEY (matnr) REFERENCES silver_mara(matnr)
);

-- SAP EBAN (Purchase Requisitions: Both Manual 'R' & Auto-MRP Generated 'B')
CREATE TABLE IF NOT EXISTS silver_purchase_requisitions (
    banfn TEXT NOT NULL,
    bnfpo TEXT NOT NULL,
    matnr TEXT NOT NULL,
    werks TEXT NOT NULL,
    menge REAL NOT NULL CHECK (menge > 0),
    meins TEXT NOT NULL,
    badat TEXT NOT NULL,
    lfdat TEXT NOT NULL,
    estkz TEXT NOT NULL CHECK (estkz IN ('B', 'R')), -- B = Auto MRP, R = Manual
    frgkz TEXT NOT NULL DEFAULT 'N' CHECK (frgkz IN ('N', 'R', 'C')), -- N=Pending, R=Released(ME54N), C=Converted to PO(ME59N)
    lifnr TEXT NOT NULL,
    est_netwr REAL NOT NULL DEFAULT 0,
    converted_ebeln TEXT,
    notes TEXT,
    created_at TEXT DEFAULT (datetime('now')),
    PRIMARY KEY (banfn, bnfpo),
    FOREIGN KEY (matnr) REFERENCES silver_mara(matnr),
    FOREIGN KEY (lifnr) REFERENCES silver_lfa1(lifnr)
);

-- Silver Derived: Actual Supplier Lead Times (MSEG 101 Receipt Date - EKKO PO Date)
CREATE TABLE IF NOT EXISTS silver_vendor_lead_times (
    ebeln TEXT NOT NULL,
    ebelp TEXT NOT NULL,
    lifnr TEXT NOT NULL,
    matnr TEXT NOT NULL,
    werks TEXT NOT NULL,
    po_date TEXT NOT NULL,
    gr_date TEXT NOT NULL,
    planned_lead_days INTEGER NOT NULL,
    actual_lead_days INTEGER NOT NULL,
    delay_days INTEGER NOT NULL,
    is_on_time INTEGER NOT NULL CHECK (is_on_time IN (0, 1)),
    PRIMARY KEY (ebeln, ebelp)
);

-- Silver Derived: Inventory Reconciliation (MARD Snapshot vs MSEG Ledger)
CREATE TABLE IF NOT EXISTS silver_inventory_reconciliation (
    matnr TEXT NOT NULL,
    werks TEXT NOT NULL,
    lgort TEXT NOT NULL,
    opening_stock REAL NOT NULL,
    total_gr_101 REAL NOT NULL,
    total_gi_601 REAL NOT NULL,
    ledger_calculated_stock REAL NOT NULL,
    mard_labst_stock REAL NOT NULL,
    variance_qty REAL NOT NULL,
    reconciliation_status TEXT NOT NULL,
    PRIMARY KEY (matnr, werks, lgort)
);

-- ============================================================================
-- 3. GOLD LAYER: Star Schema, ML Forecasts, Backtesting & MRP Output Marts
-- ============================================================================

CREATE TABLE IF NOT EXISTS dim_material (
    matnr TEXT NOT NULL,
    werks TEXT NOT NULL,
    plant_name TEXT NOT NULL,
    maktx TEXT NOT NULL,
    mtart TEXT NOT NULL,
    matkl TEXT NOT NULL,
    meins TEXT NOT NULL,
    std_price REAL NOT NULL,
    dismm TEXT NOT NULL,
    plifz INTEGER NOT NULL,
    bstmi REAL NOT NULL,
    primary_lifnr TEXT NOT NULL,
    primary_vendor_name TEXT NOT NULL,
    abc_class TEXT NOT NULL DEFAULT 'B',
    xyz_class TEXT NOT NULL DEFAULT 'Y',
    PRIMARY KEY (matnr, werks)
);

CREATE TABLE IF NOT EXISTS dim_vendor (
    lifnr TEXT PRIMARY KEY,
    name1 TEXT NOT NULL,
    ort01 TEXT NOT NULL,
    total_deliveries INTEGER NOT NULL DEFAULT 0,
    avg_planned_lead_days REAL NOT NULL DEFAULT 0,
    avg_actual_lead_days REAL NOT NULL DEFAULT 0,
    lead_time_std_days REAL NOT NULL DEFAULT 0,
    otif_pct REAL NOT NULL DEFAULT 100.0
);

CREATE TABLE IF NOT EXISTS dim_customer (
    kunnr TEXT PRIMARY KEY,
    name1 TEXT NOT NULL,
    ort01 TEXT NOT NULL,
    kukla TEXT NOT NULL,
    total_orders INTEGER NOT NULL DEFAULT 0,
    total_revenue REAL NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS fact_daily_demand (
    matnr TEXT NOT NULL,
    werks TEXT NOT NULL,
    demand_date TEXT NOT NULL,
    order_qty REAL NOT NULL,
    net_revenue REAL NOT NULL,
    order_count INTEGER NOT NULL,
    is_weekend INTEGER NOT NULL DEFAULT 0, -- Peak trading day flag: Fri / Sat / Sun (Thai retail pattern)
    is_payday_window INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (matnr, werks, demand_date)
);

CREATE TABLE IF NOT EXISTS gold_demand_forecasts (
    matnr TEXT NOT NULL,
    werks TEXT NOT NULL,
    forecast_date TEXT NOT NULL,
    horizon_day INTEGER NOT NULL,
    baseline_ma_qty REAL NOT NULL,
    ml_forecast_qty REAL NOT NULL,
    lower_ci_95 REAL NOT NULL,
    upper_ci_95 REAL NOT NULL,
    PRIMARY KEY (matnr, werks, forecast_date)
);

CREATE TABLE IF NOT EXISTS gold_model_backtest (
    matnr TEXT NOT NULL,
    werks TEXT NOT NULL,
    train_days INTEGER NOT NULL,
    test_days INTEGER NOT NULL,
    baseline_wape REAL NOT NULL,
    ml_wape REAL NOT NULL,
    baseline_mape REAL NOT NULL,
    ml_mape REAL NOT NULL,
    baseline_rmse REAL NOT NULL,
    ml_rmse REAL NOT NULL,
    improvement_pct REAL NOT NULL,
    winning_model TEXT NOT NULL,
    alpha_param REAL NOT NULL,
    beta_param REAL NOT NULL,
    gamma_param REAL NOT NULL,
    payday_lift REAL NOT NULL DEFAULT 0,
    PRIMARY KEY (matnr, werks)
);

CREATE TABLE IF NOT EXISTS fact_inventory_position (
    matnr TEXT NOT NULL,
    werks TEXT NOT NULL,
    as_of_date TEXT NOT NULL,
    labst_unrestricted REAL NOT NULL,
    insme_quality REAL NOT NULL,
    speme_blocked REAL NOT NULL,
    open_po_qty REAL NOT NULL,
    open_pr_qty REAL NOT NULL,
    net_available_qty REAL NOT NULL,
    avg_daily_forecast REAL NOT NULL,
    demand_std_dev REAL NOT NULL,
    planned_lead_days REAL NOT NULL,
    actual_lead_mean REAL NOT NULL,
    actual_lead_std REAL NOT NULL,
    static_eisbe REAL NOT NULL,
    dynamic_eisbe REAL NOT NULL,
    static_minbe REAL NOT NULL,
    dynamic_minbe REAL NOT NULL,
    days_of_supply REAL NOT NULL,
    inventory_value_thb REAL NOT NULL,
    stock_status TEXT NOT NULL,
    recommended_pr_qty REAL NOT NULL DEFAULT 0,
    PRIMARY KEY (matnr, werks)
);

-- ============================================================================
-- 4. ANALYTICAL SQL VIEWS (Window Functions & Data Governance)
-- ============================================================================

-- View 1: Rolling 7-Day Moving Average & Week-over-Week Demand (Window Functions)
DROP VIEW IF EXISTS v_daily_demand_rolling;
CREATE VIEW v_daily_demand_rolling AS
SELECT
    matnr,
    werks,
    demand_date,
    order_qty,
    net_revenue,
    ROUND(
        AVG(order_qty) OVER (
            PARTITION BY matnr, werks
            ORDER BY demand_date
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        ),
        2
    ) AS rolling_7d_avg_qty,
    LAG(order_qty, 7) OVER (
        PARTITION BY matnr, werks
        ORDER BY demand_date
    ) AS prev_week_same_day_qty,
    ROUND(
        SUM(net_revenue) OVER (
            PARTITION BY matnr, werks
            ORDER BY demand_date
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ),
        2
    ) AS cumulative_revenue_thb,
    ROW_NUMBER() OVER (
        PARTITION BY matnr, werks
        ORDER BY demand_date DESC
    ) AS recency_rank
FROM fact_daily_demand;

-- View 2: ABC-XYZ Pareto & Volatility Classification (Pure SQL Window Functions)
DROP VIEW IF EXISTS v_abc_xyz_classification;
CREATE VIEW v_abc_xyz_classification AS
WITH sku_stats AS (
    SELECT
        f.matnr,
        f.werks,
        m.maktx,
        ma.matkl,
        SUM(CASE WHEN f.order_qty > 0 THEN 1 ELSE 0 END) AS active_days,
        ROUND(SUM(f.order_qty), 1) AS total_qty,
        ROUND(SUM(f.net_revenue), 2) AS total_revenue,
        AVG(f.order_qty) AS mean_daily_qty,
        MAX(0.0, AVG(f.order_qty * f.order_qty) - (AVG(f.order_qty) * AVG(f.order_qty))) AS var_daily_qty
    FROM fact_daily_demand f
    JOIN silver_mara ma ON f.matnr = ma.matnr
    JOIN silver_makt m ON f.matnr = m.matnr AND m.spras = 'TH'
    GROUP BY f.matnr, f.werks, m.maktx, ma.matkl
),
ranked AS (
    SELECT
        *,
        SUM(total_revenue) OVER () AS grand_total_revenue,
        SUM(total_revenue) OVER (
            ORDER BY total_revenue DESC, matnr ASC
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS running_revenue,
        CASE
            WHEN mean_daily_qty > 0 THEN var_daily_qty / (mean_daily_qty * mean_daily_qty)
            ELSE 0
        END AS cv_squared
    FROM sku_stats
)
SELECT
    matnr,
    werks,
    maktx,
    matkl,
    active_days,
    total_qty,
    total_revenue,
    ROUND(mean_daily_qty, 2) AS mean_daily_qty,
    ROUND((running_revenue * 100.0) / CASE WHEN grand_total_revenue > 0 THEN grand_total_revenue ELSE 1 END, 2) AS cumulative_rev_pct,
    CASE
        WHEN (running_revenue * 100.0) / CASE WHEN grand_total_revenue > 0 THEN grand_total_revenue ELSE 1 END <= 70.0 THEN 'A'
        WHEN (running_revenue * 100.0) / CASE WHEN grand_total_revenue > 0 THEN grand_total_revenue ELSE 1 END <= 90.0 THEN 'B'
        ELSE 'C'
    END AS abc_class,
    CASE
        WHEN cv_squared <= 0.04 THEN 'X'
        WHEN cv_squared <= 0.16 THEN 'Y'
        ELSE 'Z'
    END AS xyz_class
FROM ranked;

-- View 3: Data Quality Governance Summary per Batch & Source Table
DROP VIEW IF EXISTS v_dq_governance_summary;
CREATE VIEW v_dq_governance_summary AS
SELECT
    batch_id,
    source_table,
    rule_code,
    severity,
    COUNT(*) AS quarantined_count,
    MAX(logged_at) AS latest_logged_at
FROM dq_quarantine_log
GROUP BY batch_id, source_table, rule_code, severity;
