// src/generator/generateSapData.js
// Deterministic SAP S/4HANA SD/MM Enterprise Dataset Generator
// Generates 180 days of Master Data (MARA, MAKT, MARC, MARD, LFA1, KNA1) & Transaction Data (VBAK, VBAP, EKKO, EKPO, EBAN, MSEG)
// Includes intentional Data Quality anomalies to verify the Bronze Quarantine Gate & Inventory Reconciliation

const fs = require("node:fs");
const path = require("node:path");

const DEFAULT_RAW_DIR = path.join(__dirname, "../../data/raw_sap");

function createSeededRandom(seed = 20261119) {
  let a = seed >>> 0;
  return function next() {
    a |= 0;
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

function addDays(baseDateStr, offsetDays) {
  const [y, m, d] = baseDateStr.split("-").map(Number);
  const dt = new Date(Date.UTC(y, m - 1, d));
  dt.setUTCDate(dt.getUTCDate() + offsetDays);
  const yyyy = dt.getUTCFullYear();
  const mm = String(dt.getUTCMonth() + 1).padStart(2, "0");
  const dd = String(dt.getUTCDate()).padStart(2, "0");
  return `${yyyy}-${mm}-${dd}`;
}

function getDayOfWeek(dateStr) {
  const [y, m, d] = dateStr.split("-").map(Number);
  return new Date(Date.UTC(y, m - 1, d)).getUTCDay(); // 0=Sun..6=Sat
}

function getDayOfMonth(dateStr) {
  return Number(dateStr.split("-")[2]);
}

function padNum(n, width) {
  return String(n).padStart(width, "0");
}

function generateSapDataset({ endDate = "2026-11-18", historyDays = 180, seed = 20261119 } = {}) {
  const rand = createSeededRandom(seed);
  const startDate = addDays(endDate, -(historyDays - 1));

  // 1. LFA1 — Vendor Master
  const lfa1 = [
    { lifnr: "VND-1001", name1: "Siam Agro Food Industries Co., Ltd.", land1: "TH", ort01: "Bangkok" },
    { lifnr: "VND-1002", name1: "Chao Phraya Dairy & Protein Corp.", land1: "TH", ort01: "Samut Prakan" },
    { lifnr: "VND-1003", name1: "Eastern Beverage Bottling PLC", land1: "TH", ort01: "Chonburi" },
    { lifnr: "VND-1004", name1: "Pacific Cold-Chain Logistics Supply", land1: "TH", ort01: "Pathum Thani" }
  ];

  // Vendor lead time delay profiles (for realistic Actual vs Planned Lead Time & OTIF analytics)
  const vendorDelayProfile = {
    "VND-1001": { meanExtra: 0.2, jitter: 1.0 },  // Highly reliable
    "VND-1002": { meanExtra: 0.8, jitter: 1.6 },  // Slight delay
    "VND-1003": { meanExtra: 2.3, jitter: 2.6 },  // High lead-time volatility (raises Dynamic Safety Stock!)
    "VND-1004": { meanExtra: 1.1, jitter: 1.8 }   // Moderate
  };

  // 2. KNA1 — Customer Master (B2B Modern Trade & Retail Chains)
  const kna1 = [
    { kunnr: "CUS-2001", name1: "Metro Express Convenience Chain", land1: "TH", ort01: "Bangkok", kukla: "A" },
    { kunnr: "CUS-2002", name1: "Siam Fresh Supermarket Group", land1: "TH", ort01: "Bangkok", kukla: "A" },
    { kunnr: "CUS-2003", name1: "Eastern Seaboard Hypermarket", land1: "TH", ort01: "Chonburi", kukla: "A" },
    { kunnr: "CUS-2004", name1: "Krungthep Wellness Mart", land1: "TH", ort01: "Nonthaburi", kukla: "B" },
    { kunnr: "CUS-2005", name1: "Central Valley Wholesale Hub", land1: "TH", ort01: "Ayutthaya", kukla: "B" },
    { kunnr: "CUS-2006", name1: "Urban Cafe & HoReCa Partners", land1: "TH", ort01: "Bangkok", kukla: "C" }
  ];

  // 3. MARA & MAKT — Material Master (10 Enterprise FMCG/Retail SKUs)
  const skuCatalog = [
    { matnr: "MAT-1001", maktx: "Jasmine Hom Mali Rice 5kg (Premium)", mtart: "FERT", matkl: "GRAIN", meins: "BAG", brgew: 5.0, std_price: 215, lifnr: "VND-1001", plifz: 4, bstmi: 120 },
    { matnr: "MAT-1002", maktx: "High-Protein UHT Milk 350ml (Case 24)", mtart: "FERT", matkl: "DAIRY", meins: "CS", brgew: 8.6, std_price: 680, lifnr: "VND-1002", plifz: 3, bstmi: 80 },
    { matnr: "MAT-1003", maktx: "Cold Brew Arabica Coffee 250ml (Case 12)", mtart: "FERT", matkl: "BEVG", meins: "CS", brgew: 3.4, std_price: 540, lifnr: "VND-1003", plifz: 5, bstmi: 100 },
    { matnr: "MAT-1004", maktx: "Zero-Sugar Electrolyte Drink 500ml (Case 24)", mtart: "FERT", matkl: "BEVG", meins: "CS", brgew: 12.2, std_price: 420, lifnr: "VND-1003", plifz: 5, bstmi: 100 },
    { matnr: "MAT-1005", maktx: "Organic Unsweetened Soy Milk 1L (Case 12)", mtart: "FERT", matkl: "DAIRY", meins: "CS", brgew: 12.4, std_price: 590, lifnr: "VND-1002", plifz: 4, bstmi: 60 },
    { matnr: "MAT-1006", maktx: "Roasted Chicken Breast Vacuum Pack (Box 20)", mtart: "FERT", matkl: "FRESH", meins: "BOX", brgew: 3.0, std_price: 760, lifnr: "VND-1004", plifz: 2, bstmi: 50 },
    { matnr: "MAT-1007", maktx: "Whole-Wheat High-Fiber Granola 500g (Case 12)", mtart: "FERT", matkl: "SNACK", meins: "CS", brgew: 6.2, std_price: 920, lifnr: "VND-1001", plifz: 6, bstmi: 40 },
    { matnr: "MAT-1008", maktx: "Artisan Greek Yogurt Cup 150g (Tray 18)", mtart: "FERT", matkl: "FRESH", meins: "TRY", brgew: 2.8, std_price: 510, lifnr: "VND-1004", plifz: 2, bstmi: 60 },
    { matnr: "MAT-1009", maktx: "Green Tea Matcha Unsweetened 500ml (Case 24)", mtart: "FERT", matkl: "BEVG", meins: "CS", brgew: 12.1, std_price: 390, lifnr: "VND-1003", plifz: 5, bstmi: 80 },
    { matnr: "MAT-1010", maktx: "Baked Seaweed & Almond Mix (Carton 30)", mtart: "FERT", matkl: "SNACK", meins: "CTN", brgew: 2.1, std_price: 460, lifnr: "VND-1001", plifz: 7, bstmi: 40 }
  ];

  const mara = skuCatalog.map(s => ({
    matnr: s.matnr, mtart: s.mtart, matkl: s.matkl, meins: s.meins, brgew: s.brgew, std_price: s.std_price
  }));

  const makt = skuCatalog.map(s => ({
    matnr: s.matnr, spras: "TH", maktx: s.maktx
  }));

  // 4. Plant-SKU Configurations (14 active SKU-Plant combinations across Plant 1000 Bangkok & Plant 2000 Chonburi)
  // Designed to showcase Critical Stockout Risk, Below ROP, Healthy, and Overstock scenarios across ABC-XYZ segments
  const plantConfigs = [
    // Plant 1000 — Bangkok Distribution Hub (All 10 SKUs)
    { matnr: "MAT-1001", werks: "1000", lgort: "0001", baseDaily: 52, trend: 0.06, wkndMult: 1.28, paydayLift: 16, noise: 0.09, staticEisbe: 110, staticMinbe: 320, targetEndingDoS: 3.1, openPoQty: 0 },     // CRITICAL (Class A-X)
    { matnr: "MAT-1002", werks: "1000", lgort: "0001", baseDaily: 44, trend: 0.09, wkndMult: 1.32, paydayLift: 14, noise: 0.12, staticEisbe: 85,  staticMinbe: 220, targetEndingDoS: 4.8, openPoQty: 0 },     // BELOW ROP (Class A-X)
    { matnr: "MAT-1003", werks: "1000", lgort: "0001", baseDaily: 38, trend: 0.08, wkndMult: 1.38, paydayLift: 15, noise: 0.16, staticEisbe: 90,  staticMinbe: 280, targetEndingDoS: 5.5, openPoQty: 60 },    // CRITICAL/BELOW ROP due to VND-1003 lead time volatility!
    { matnr: "MAT-1004", werks: "1000", lgort: "0001", baseDaily: 34, trend: 0.04, wkndMult: 1.42, paydayLift: 12, noise: 0.18, staticEisbe: 90,  staticMinbe: 260, targetEndingDoS: 18.0, openPoQty: 0 },    // HEALTHY
    { matnr: "MAT-1005", werks: "1000", lgort: "0001", baseDaily: 24, trend: 0.02, wkndMult: 1.18, paydayLift: 7,  noise: 0.11, staticEisbe: 60,  staticMinbe: 160, targetEndingDoS: 22.0, openPoQty: 0 },    // HEALTHY
    { matnr: "MAT-1006", werks: "1000", lgort: "0002", baseDaily: 28, trend: 0.07, wkndMult: 1.35, paydayLift: 10, noise: 0.15, staticEisbe: 40,  staticMinbe: 110, targetEndingDoS: 2.2, openPoQty: 0 },     // CRITICAL (Fresh/Fast moving)
    { matnr: "MAT-1007", werks: "1000", lgort: "0001", baseDaily: 14, trend: 0.01, wkndMult: 1.22, paydayLift: 6,  noise: 0.24, staticEisbe: 50,  staticMinbe: 140, targetEndingDoS: 52.0, openPoQty: 0 },    // EXCESS OVERSTOCK
    { matnr: "MAT-1008", werks: "1000", lgort: "0002", baseDaily: 20, trend: 0.03, wkndMult: 1.30, paydayLift: 8,  noise: 0.19, staticEisbe: 35,  staticMinbe: 85,  targetEndingDoS: 16.0, openPoQty: 0 },    // HEALTHY
    { matnr: "MAT-1009", werks: "1000", lgort: "0001", baseDaily: 18, trend: 0.01, wkndMult: 1.25, paydayLift: 5,  noise: 0.22, staticEisbe: 55,  staticMinbe: 150, targetEndingDoS: 56.0, openPoQty: 0 },    // EXCESS OVERSTOCK
    { matnr: "MAT-1010", werks: "1000", lgort: "0001", baseDaily: 9,  trend: 0.00, wkndMult: 1.35, paydayLift: 4,  noise: 0.34, staticEisbe: 30,  staticMinbe: 95,  targetEndingDoS: 25.0, openPoQty: 0 },    // HEALTHY (Class C-Z)

    // Plant 2000 — Chonburi Regional DC (4 High-Volume Hero SKUs)
    { matnr: "MAT-1001", werks: "2000", lgort: "0001", baseDaily: 30, trend: 0.04, wkndMult: 1.24, paydayLift: 10, noise: 0.10, staticEisbe: 75,  staticMinbe: 200, targetEndingDoS: 19.0, openPoQty: 0 },    // HEALTHY
    { matnr: "MAT-1002", werks: "2000", lgort: "0001", baseDaily: 26, trend: 0.05, wkndMult: 1.30, paydayLift: 9,  noise: 0.13, staticEisbe: 55,  staticMinbe: 145, targetEndingDoS: 3.4, openPoQty: 0 },     // CRITICAL
    { matnr: "MAT-1003", werks: "2000", lgort: "0001", baseDaily: 22, trend: 0.03, wkndMult: 1.36, paydayLift: 8,  noise: 0.17, staticEisbe: 60,  staticMinbe: 180, targetEndingDoS: 21.0, openPoQty: 0 },    // HEALTHY
    { matnr: "MAT-1004", werks: "2000", lgort: "0001", baseDaily: 19, trend: 0.02, wkndMult: 1.40, paydayLift: 7,  noise: 0.21, staticEisbe: 50,  staticMinbe: 150, targetEndingDoS: 49.0, openPoQty: 0 }     // EXCESS OVERSTOCK
  ];

  const skuByMatnr = new Map(skuCatalog.map(s => [s.matnr, s]));

  const marc = plantConfigs.map(cfg => {
    const sku = skuByMatnr.get(cfg.matnr);
    return {
      matnr: cfg.matnr,
      werks: cfg.werks,
      dismm: "PD",
      eisbe: cfg.staticEisbe,
      minbe: cfg.staticMinbe,
      plifz: sku.plifz,
      bstmi: sku.bstmi,
      primary_lifnr: sku.lifnr
    };
  });

  const vbak = [];
  const vbap = [];
  const ekko = [];
  const ekpo = [];
  const eban = [];
  const mseg = [];
  const mard = [];

  let soSeq = 500001;
  let poSeq = 4500001;
  let prSeq = 1000001;
  let mblnrSeq = 49000001;

  // Generate 180 days of daily demand (VBAK/VBAP + MSEG 601) and replenishment POs (EKKO/EKPO + MSEG 101)
  for (const cfg of plantConfigs) {
    const sku = skuByMatnr.get(cfg.matnr);
    const delayProf = vendorDelayProfile[sku.lifnr];

    let totalGi601 = 0;
    let totalGr101 = 0;

    // Daily Sales Orders & Goods Issues
    for (let dayIdx = 0; dayIdx < historyDays; dayIdx++) {
      const dateStr = addDays(startDate, dayIdx);
      const dow = getDayOfWeek(dateStr);
      const dom = getDayOfMonth(dateStr);

      const isWeekend = dow === 0 || dow === 5 || dow === 6;
      const isPayday = dom >= 25 || dom <= 2;

      const seasonalFactor = isWeekend ? cfg.wkndMult : dow === 2 ? 0.90 : 0.97;
      const trendComponent = cfg.trend * dayIdx;
      const paydayComponent = isPayday ? cfg.paydayLift : 0;
      const noiseMultiplier = 1 + (rand() * 2 - 1) * cfg.noise;

      const totalDailyQty = Math.max(
        2,
        Math.round((cfg.baseDaily + trendComponent) * seasonalFactor * noiseMultiplier + paydayComponent)
      );

      // Split into 1-2 B2B Sales Orders per day
      const orderSplits = totalDailyQty >= 20 ? 2 : 1;
      let remaining = totalDailyQty;

      for (let s = 0; s < orderSplits; s++) {
        const qty = s === orderSplits - 1 ? remaining : Math.max(1, Math.round(totalDailyQty * (0.45 + rand() * 0.2)));
        remaining -= qty;
        if (qty <= 0) continue;

        const vbeln = `SO${padNum(soSeq++, 7)}`;
        const kunnr = kna1[Math.floor(rand() * kna1.length)].kunnr;

        vbak.push({
          vbeln,
          erdat: dateStr,
          kunnr,
          vkorg: cfg.werks === "1000" ? "TH10" : "TH20",
          auart: "OR",
          waerk: "THB"
        });

        vbap.push({
          vbeln,
          posnr: "000010",
          matnr: cfg.matnr,
          werks: cfg.werks,
          kwmeng: qty,
          vrkme: sku.meins,
          netwr: Number((qty * sku.std_price).toFixed(2))
        });

        mseg.push({
          mblnr: `MD${padNum(mblnrSeq++, 8)}`,
          mjahr: Number(dateStr.slice(0, 4)),
          zeile: "0001",
          budat: dateStr,
          bwart: "601", // Goods Issue for Sales Order Delivery
          matnr: cfg.matnr,
          werks: cfg.werks,
          lgort: cfg.lgort,
          menge: qty,
          shkzg: "H",
          ebeln: null,
          vbeln
        });

        totalGi601 += qty;
      }
    }

    // Generate historical Purchase Orders & Goods Receipts (every ~14 days) so actual lead time & OTIF are rich
    for (let poDay = 5; poDay < historyDays - 10; poDay += 14) {
      const bedat = addDays(startDate, poDay);
      const jitterDays = Math.round((rand() * 2 - 0.6) * delayProf.jitter + delayProf.meanExtra);
      const actualLead = Math.max(1, sku.plifz + jitterDays);
      const grDate = addDays(bedat, actualLead);

      const poQty = Math.max(sku.bstmi, Math.round(cfg.baseDaily * 14));
      const ebeln = `PO${padNum(poSeq++, 7)}`;

      ekko.push({
        ebeln,
        bedat,
        lifnr: sku.lifnr,
        ekorg: "P100",
        bsart: "NB"
      });

      ekpo.push({
        ebeln,
        ebelp: "00010",
        banfn: null,
        matnr: cfg.matnr,
        werks: cfg.werks,
        menge: poQty,
        netpr: Number((sku.std_price * 0.68).toFixed(2)),
        elikz: "X" // Completed receipt
      });

      mseg.push({
        mblnr: `MD${padNum(mblnrSeq++, 8)}`,
        mjahr: Number(grDate.slice(0, 4)),
        zeile: "0001",
        budat: grDate,
        bwart: "101", // Goods Receipt against Purchase Order
        matnr: cfg.matnr,
        werks: cfg.werks,
        lgort: cfg.lgort,
        menge: poQty,
        shkzg: "S",
        ebeln,
        vbeln: null
      });

      totalGr101 += poQty;
    }

    // Optional Open PO (in-transit, ELIKZ = '')
    if (cfg.openPoQty > 0) {
      const openEbeln = `PO${padNum(poSeq++, 7)}`;
      ekko.push({
        ebeln: openEbeln,
        bedat: addDays(endDate, -2),
        lifnr: sku.lifnr,
        ekorg: "P100",
        bsart: "NB"
      });
      ekpo.push({
        ebeln: openEbeln,
        ebelp: "00010",
        banfn: null,
        matnr: cfg.matnr,
        werks: cfg.werks,
        menge: cfg.openPoQty,
        netpr: Number((sku.std_price * 0.68).toFixed(2)),
        elikz: "" // Still Open / In-Transit
      });
    }

    // Calibrate Opening Stock & Ending MARD.LABST so ledger reconciles cleanly
    const recentAvgDaily = cfg.baseDaily + cfg.trend * historyDays;
    const targetEndingStock = Math.max(15, Math.round(recentAvgDaily * cfg.targetEndingDoS));
    const openingStock = Math.max(0, targetEndingStock + totalGi601 - totalGr101);
    // Introduce 1 intentional small cycle-count variance on MAT-1005 Plant 1000 so Inventory Reconciliation showcases discrepancy detection!
    const varianceAdjustment = cfg.matnr === "MAT-1005" && cfg.werks === "1000" ? -14 : 0;

    mard.push({
      matnr: cfg.matnr,
      werks: cfg.werks,
      lgort: cfg.lgort,
      labst: Math.max(0, targetEndingStock + varianceAdjustment),
      insme: cfg.matnr === "MAT-1006" ? 18 : 0,
      speme: cfg.matnr === "MAT-1009" ? 12 : 0,
      opening_stock: openingStock
    });
  }

  // Add 1 historical Manual Purchase Requisition (ESTKZ = 'R') for comparison with Auto-MRP PRs ('B')
  eban.push({
    banfn: `PR${padNum(prSeq++, 7)}`,
    bnfpo: "00010",
    matnr: "MAT-1008",
    werks: "1000",
    menge: 120,
    meins: "TRY",
    badat: addDays(endDate, -3),
    lfdat: addDays(endDate, 2),
    estkz: "R", // Manual buyer PR
    frgkz: "R", // Released
    lifnr: "VND-1004"
  });

  // ==========================================================================
  // Intentional Data Quality Anomalies (Caught by Bronze Data Quality Gate!)
  // ==========================================================================
  const dqInjections = {
    // 1. Orphan VBAP line item (missing VBAK header)
    orphanVbap: { vbeln: "SO9999999", posnr: "000010", matnr: "MAT-1001", werks: "1000", kwmeng: 25, vrkme: "BAG", netwr: 5375 },
    // 2. Negative quantity in Sales Order Item (VBAP)
    negQtyVbap: { vbeln: vbak[0].vbeln, posnr: "000090", matnr: "MAT-1002", werks: "1000", kwmeng: -12, vrkme: "CS", netwr: -8160 },
    // 3. Unknown Material ID not found in MARA
    unknownMatVbap: { vbeln: vbak[1].vbeln, posnr: "000090", matnr: "MAT-9999", werks: "1000", kwmeng: 10, vrkme: "EA", netwr: 1500 },
    // 4. Negative Unrestricted Stock in MARD
    negStockMard: { matnr: "MAT-1004", werks: "1000", lgort: "0099", labst: -45, insme: 0, speme: 0, opening_stock: 0 },
    // 5. Invalid SAP Movement Type BWART = '999' in MSEG
    badBwartMseg: { mblnr: "MD99999001", mjahr: 2026, zeile: "0001", budat: endDate, bwart: "999", matnr: "MAT-1001", werks: "1000", lgort: "0001", menge: 15, shkzg: "H", ebeln: null, vbeln: null },
    // 6. Zero/Negative Net Price in Purchase Order Item (EKPO)
    zeroPriceEkpo: { ebeln: ekko[0].ebeln, ebelp: "00090", banfn: null, matnr: "MAT-1001", werks: "1000", menge: 50, netpr: 0, elikz: "" },
    // 7. Invalid Planned Lead Time (PLIFZ <= 0) in MARC
    badPlifzMarc: { matnr: "MAT-1001", werks: "9999", dismm: "PD", eisbe: 10, minbe: 20, plifz: 0, bstmi: 10, primary_lifnr: "VND-1001" }
  };

  vbap.push(dqInjections.orphanVbap, dqInjections.negQtyVbap, dqInjections.unknownMatVbap);
  mard.push(dqInjections.negStockMard);
  mseg.push(dqInjections.badBwartMseg);
  ekpo.push(dqInjections.zeroPriceEkpo);
  marc.push(dqInjections.badPlifzMarc);

  return {
    meta: { startDate, endDate, historyDays, seed },
    tables: { mara, makt, marc, mard, lfa1, kna1, vbak, vbap, ekko, ekpo, eban, mseg }
  };
}

function writeRawSapFiles(dataset, outDir = DEFAULT_RAW_DIR) {
  if (!fs.existsSync(outDir)) {
    fs.mkdirSync(outDir, { recursive: true });
  }
  for (const [tableName, rows] of Object.entries(dataset.tables)) {
    fs.writeFileSync(path.join(outDir, `${tableName}.json`), JSON.stringify(rows, null, 2), "utf8");
  }
  fs.writeFileSync(path.join(outDir, "_meta.json"), JSON.stringify(dataset.meta, null, 2), "utf8");
}

function readRawSapFiles(inDir = DEFAULT_RAW_DIR) {
  const tableNames = ["mara", "makt", "marc", "mard", "lfa1", "kna1", "vbak", "vbap", "ekko", "ekpo", "eban", "mseg"];
  const tables = {};
  for (const name of tableNames) {
    tables[name] = JSON.parse(fs.readFileSync(path.join(inDir, `${name}.json`), "utf8"));
  }
  const meta = JSON.parse(fs.readFileSync(path.join(inDir, "_meta.json"), "utf8"));
  return { meta, tables };
}

if (require.main === module) {
  const ds = generateSapDataset();
  writeRawSapFiles(ds);
  console.log("=== SAP S/4HANA Raw Dataset Generated ===");
  console.log(`Period : ${ds.meta.startDate} to ${ds.meta.endDate} (${ds.meta.historyDays} days)`);
  for (const [name, rows] of Object.entries(ds.tables)) {
    console.log(`- ${name.toUpperCase().padEnd(6)} : ${rows.length} rows`);
  }
}

module.exports = {
  generateSapDataset,
  writeRawSapFiles,
  readRawSapFiles,
  DEFAULT_RAW_DIR,
  addDays
};
