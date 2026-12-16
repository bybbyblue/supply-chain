# SAP S/4HANA Supply Chain Medallion Lakehouse & Stochastic MRP Engine

ระบบ **Supply Chain Data Lakehouse แบบครบวงจร (End-to-End)** ที่รวมกระบวนการ **พยากรณ์ความต้องการสินค้าแบบอนุกรมเวลา (Time-Series Demand Forecasting)** และ **ระบบสร้างใบขอซื้ออัตโนมัติตามมาตรฐาน SAP MRP (`EBAN`)** พร้อมหน้าจอ Control Tower — พัฒนาด้วย **Node.js (`node:sqlite`, `node:http`, `node:test`)** โดย**ไม่พึ่งพาไลบรารีภายนอก (Zero External Dependencies)**

ออกแบบมาเพื่อผสาน 3 ศาสตร์หลักเข้าไว้ในระบบองค์กรเดียวที่รันใช้งานได้จริง:
- **Data Engineering (DE):** สถาปัตยกรรม Medallion (Bronze / Silver / Gold), Data Quality Quarantine Gate, Audit Trail และการทำ Star Schema
- **Data Science (DS):** การทำ Time-Series Backtesting แบบป้องกัน Data Leakage และการคำนวณ Stochastic Inventory Optimization
- **SAP S/4HANA Consulting:** โครงสร้างตารางและกระบวนการธุรกิจตามมาตรฐาน **SD (Order-to-Cash: O2C)** และ **MM (Procure-to-Pay: P2P)**

---

## ภาพรวม Data Flow

```mermaid
flowchart LR
    SRC["SAP Extracts<br/>MARA MARC MARD LFA1 KNA1<br/>VBAK/VBAP EKKO/EKPO EBAN MSEG"] --> MAN{"SHA-256 Manifest<br/>bronze_ingest_manifest"}
    MAN -- new extract --> BR["Bronze<br/>Raw staging + batch_id"]
    MAN -- duplicate --> DQ{"DQ Gate"}
    BR --> DQ
    DQ -- fail --> QL["dq_quarantine_log<br/>append-only"]
    DQ -- pass --> SV["Silver<br/>Conformed entities<br/>Lead time + Stock reconciliation"]
    OPS["Operational Store<br/>ops_purchase_requisitions<br/>ops_purchase_orders"] -- replay on rebuild --> SV
    SV --> GD["Gold<br/>Star schema + Date Spine<br/>+ SQL window views"]
    GD --> ML["Forecast Engine<br/>fit / validation / test split"]
    ML --> MRP["Stochastic MRP<br/>EISBE / MINBE"]
    MRP --> OPS
    UI["Control Tower<br/>ME54N to ME59N"] <--> OPS
```

---

## สถาปัตยกรรมระบบหลัก (Medallion Lakehouse + มาตรฐาน SAP ERP)

```text
SAP ERP Extracts (SD & MM)
  │  Master Data: MARA, MAKT, MARC, MARD, LFA1, KNA1
  │  Transactional: VBAK/VBAP (O2C), EKKO/EKPO & EBAN (P2P), MSEG (101/601)
  ▼
[Bronze Layer] ตาราง Staging ข้อมูลดิบจาก SAP + SHA-256 Deduplication (`bronze_ingest_manifest`) + ด่านคัดกรองคุณภาพข้อมูลแบบ Append-Only (`dq_quarantine_log`)
  │  ตรวจจับรายการ VBAP ที่ไม่มี Header (Orphan), สต็อก LABST ติดลบ, รหัสเคลื่อนไหว BWART ไม่รองรับ,
  │  ค่าพารามิเตอร์ MARC MRP ไม่ถูกต้อง และราคา EKPO เป็นศูนย์ — แยกบันทึกตาม `batch_id` (Idempotent retry)
  ▼
[Silver Layer] ข้อมูล SAP ที่ผ่านการตรวจสอบแล้ว + Replay สถานะงานจาก Operational Store (`ops_*`) + กระทบยอดสต็อก (`MARD` vs `MSEG` 101/561 & 601/261) + คำนวณ Vendor Lead Time จริง (`EKKO` -> `MSEG 101`)
  ▼
[Gold Layer] Star Schema (`dim_material`, `dim_vendor`, `dim_customer`, `fact_daily_demand` พร้อม Continuous Date Spine, `fact_inventory_position`)
  │  SQL Window Views: `v_daily_demand_rolling` (ค่าเฉลี่ยเคลื่อนที่ 7 วัน / เทียบสัปดาห์ก่อนด้วย LAG), `v_abc_xyz_classification` (จัดกลุ่ม Pareto ABC-XYZ)
  ▼
[ML & SAP MRP Engine]
  │  1. Backtest แบบแบ่ง 3 ช่วง (fit / validation 28 วัน / test 28 วัน): เปรียบเทียบ Baseline (7D Moving Avg) กับ Holt-Winters Seasonal + Payday Feature Regression
  │  2. พยากรณ์ยอดขายล่วงหน้า 30 วัน พร้อมช่วงความเชื่อมั่น 95% (95% Prediction Intervals)
  │  3. คำนวณ Stochastic Dynamic Safety Stock (`EISBE`), Reorder Point (`MINBE`) และสร้างใบขอซื้ออัตโนมัติ (`EBAN`, `ESTKZ = 'B'`)
  ▼
[Executive Control Tower Dashboard]
     จำลองสถานการณ์ What-If (ปรับ Service Level / Lead-Time Shock แบบเรียลไทม์) + เวิร์กโฟลว์ SAP P2P (`ME54N` อนุมัติ PR -> `ME59N` แปลงเป็น PO)
```

---

## โครงสร้างตารางตามมาตรฐาน SAP S/4HANA (`src/db/schema.sql`)

| ตาราง / วิว SAP | เลเยอร์ | บทบาทในกระบวนการ Supply Chain |
| :--- | :--- | :--- |
| `MARA` / `MAKT` | Master Data | ข้อมูลหลักสินค้าทั่วไป (`MATNR`, `MTART`, `MATKL`, `MEINS`) และคำอธิบายสินค้า |
| `MARC` | Master Data | พารามิเตอร์ MRP ระดับโรงงาน/คลัง (`WERKS`, `DISMM`, `EISBE`, `MINBE`, `PLIFZ`, `BSTMI`) |
| `MARD` | Master Data | ยอดคงคลังแยกตามสถานที่เก็บ (`LGORT`, `LABST` พร้อมใช้, `INSME` รอตรวจคุณภาพ, `SPEME` ถูกบล็อก) |
| `LFA1` / `KNA1` | Master Data | ข้อมูลหลักผู้ขาย/ซัพพลายเออร์ (`LIFNR`) และข้อมูลหลักลูกค้า B2B (`KUNNR`) |
| `VBAK` / `VBAP` | O2C Transaction | หัวเอกสารและรายการใบสั่งขาย (`VBELN`, `POSNR`, `KWMENG`, `NETWR`) |
| `EKKO` / `EKPO` | P2P Transaction | หัวเอกสารและรายการใบสั่งซื้อ (`EBELN`, `EBELP`, `MENGE`, `NETPR`, `ELIKZ`) |
| `MSEG` | MM-IM Movement | เอกสารการเคลื่อนไหวสินค้า (`BWART` รับเข้า `101`/`561` และตัดจ่าย `601`/`261`) |
| `EBAN` | MRP Output | ใบขอซื้อ Purchase Requisitions (`ESTKZ = 'B'` สร้างอัตโนมัติจาก MRP เทียบกับ `'R'` สร้างเอง; `FRGKZ = N / R / C`) |
| `ops_purchase_requisitions` / `ops_purchase_orders` | Operational Store | ตารางเก็บสถานะจริงฝั่งแอปพลิเคชัน (Auto-PR, การอนุมัติ `ME54N`, การแปลงเป็น PO `ME59N`) เพื่อนำกลับมา Replay เมื่อสร้าง Silver ใหม่ |
| `bronze_ingest_manifest` | Governance | บันทึกค่า SHA-256 ของชุดข้อมูลดิบเพื่อป้องกันการโหลดซ้ำเข้า Bronze (Idempotent Ingestion) |
| `dq_quarantine_log` | Governance | บันทึกประวัติตรวจสอบคุณภาพข้อมูลแบบ Append-Only แยกตาม `batch_id` |
| `v_abc_xyz_classification` | Gold View | SQL Window View จัดกลุ่มสินค้าตามสัดส่วนรายได้ Pareto (ABC) และความผันผวนของอุปสงค์ (XYZ) |
| `v_daily_demand_rolling` | Gold View | SQL Window View คำนวณค่าเฉลี่ยเคลื่อนที่ 7 วัน (`ROWS BETWEEN 6 PRECEDING AND CURRENT ROW`) และเทียบสัปดาห์ก่อนหน้าด้วย `LAG(7)` |

---

## สมการ Stochastic Safety Stock & Reorder Point (`src/ml/mrpEngine.js`)

แทนที่จะใช้ค่าพารามิเตอร์คงที่ใน ERP (`MARC.EISBE`) ตัว MRP Engine จะคำนวณโดยนำ **ทั้งความคลาดเคลื่อนของการพยากรณ์ (`sigma_D`)** และ **ความผันผวนของระยะเวลาส่งมอบจริงจากซัพพลายเออร์ (`sigma_LT` ที่คำนวณจาก `MSEG 101 - EKKO.BEDAT`)** มาคิดร่วมกัน:

> [!NOTE]
> `sigma_D` ใช้ค่า **RMSE ของโมเดลที่ชนะบนช่วง test (out-of-sample forecast error)** จาก `gold_model_backtest` ไม่ใช่ส่วนเบี่ยงเบนมาตรฐานของยอดขายดิบ เพราะยอดขายดิบรวมความผันผวนที่คาดการณ์ได้ (รอบสัปดาห์ / ช่วงเงินเดือนออก) ซึ่งโมเดลอธิบายไว้แล้ว ถ้าใช้ค่าดิบจะทำให้ Safety Stock สูงเกินจริง (ถ้า SKU ไม่มีผล backtest จะ fallback ไปใช้ส่วนเบี่ยงเบนมาตรฐานของยอดขาย 30 วันล่าสุด)

```text
Dynamic Safety Stock (EISBE) = ceil( Z_alpha * sqrt( LT_mean * sigma_D^2 + D_forecast^2 * sigma_LT^2 ) )
Dynamic Reorder Point (MINBE) = ceil( (D_forecast * LT_mean) + EISBE )
Net Available Stock (MD04)    = MARD.LABST + Open PO (EKPO) + Open PR (EBAN)
```

เมื่อใดก็ตามที่ `Net Available Stock <= MINBE` ระบบจะสร้างใบขอซื้อ (Purchase Requisition) ลงในตาราง `EBAN` โดยอัตโนมัติ (`ESTKZ = 'B'`, `FRGKZ = 'N'`) พร้อมบังคับเงื่อนไขจำนวนสั่งซื้อขั้นต่ำตามมาตรฐาน SAP Minimum Lot Size (`MARC.BSTMI`)

---

## วิธีประเมินโมเดลพยากรณ์ (Leakage-Free Backtesting)

แบ่งข้อมูลตามเวลาเป็น 3 ช่วงต่อ SKU-Plant เพื่อไม่ให้ข้อมูลช่วงทดสอบรั่วไปใช้ตอนเลือกโมเดล:

```text
[ fit (124 วัน) ][ validation (28 วัน) ][ test (28 วัน) ]  -> รวม 180 วัน
```

1. **Grid Search** ค่า `alpha`, `beta`, `gamma` ของ Holt-Winters โดยวัด WAPE บนช่วง **validation** เท่านั้น
2. เลือก **champion model** (Holt-Winters หรือ Baseline) จากผลบน validation
3. Refit ด้วย fit + validation แล้ววัดผลบนช่วง **test ครั้งเดียว** ตัวเลขที่รายงานจึงเป็น out-of-sample จริง
4. Refit ด้วยข้อมูลทั้งหมดเพื่อพยากรณ์ 30 วันข้างหน้า พร้อม 95% prediction interval จาก test RMSE

**ผลลัพธ์บนช่วง test (14 SKU-Plant, ข้อมูลจำลอง 180 วัน, seed `20261119`):**

| Model | WAPE เฉลี่ย |
| :--- | :--- |
| Baseline 7-Day Moving Average | 18.38% |
| Holt-Winters Seasonal + Payday Feature | **9.02%** (ลดลงเฉลี่ย 52.05%, ชนะ 14/14 SKU) |

> [!IMPORTANT]
> ตัวเลขนี้มาจาก **ข้อมูลจำลอง** ที่มีรูปแบบรอบสัปดาห์และช่วงเงินเดือนออกชัดเจน จึงสูงกว่าที่คาดได้จากข้อมูลจริง

---

## การออกแบบด้าน Data Engineering (Idempotency, Operational Store & Date Spine)

- **Idempotent Pipeline & Bronze Deduplication:** ป้องกันการรัน `batch_id` ซ้ำด้วย `pipeline_run_log` และตรวจลายนิ้วมือข้อมูลดิบ (SHA-256) ใน `bronze_ingest_manifest` หากส่งไฟล์ชุดเดิมซ้ำ ตาราง `bronze_*` จะไม่เกิดแถวซ้ำซ้อน
- **แยก Operational Store ออกจาก Silver Projection:** การสร้าง Auto-PR และการกดอนุมัติ/แปลงใบสั่งซื้อผ่าน API (`ME54N` / `ME59N`) จะบันทึกใน `ops_purchase_requisitions` และ `ops_purchase_orders` ภายใต้ SQLite Transaction เดียวกัน ทำให้เมื่อสั่งรัน Pipeline ใหม่ (`POST /api/pipeline/run`) สถานะใบขอซื้อและ PO ที่แปลงแล้วจะถูก Replay กลับมาครบถ้วนไม่สูญหาย
- **Continuous Calendar Date Spine:** ตาราง `fact_daily_demand` สร้างแกนวันที่ต่อเนื่องครบทุกวันต่อ `MATNR + WERKS` และเติม `0` ในวันที่ไม่มีคำสั่งขาย เพื่อป้องกันไม่ให้ดัชนีฤดูกาลรายสัปดาห์ (`t % 7`) ของ Holt-Winters คลาดเคลื่อนเมื่อข้อมูลจริงมีวันว่าง

---

## โครงสร้างโปรเจกต์ (Project Structure)

```text
supply-chain/
├── .github/workflows/ci.yml           # GitHub Actions: รันเทสต์ + pipeline บน Node 22.x / 24.x
├── package.json
├── .gitignore
├── LICENSE
├── README.md
├── src/
│   ├── server.js                      # HTTP Server และ REST API ในตัว (MD04, ME54N, ME59N, SE16N)
│   ├── db/
│   │   ├── schema.sql                 # โครงสร้าง DDL เลเยอร์ Bronze / Silver / Gold และ SQL Window Views
│   │   └── database.js                # ตัวเชื่อมต่อ node:sqlite รองรับโหมด ":memory:" สำหรับการทดสอบ
│   ├── generator/
│   │   └── generateSapData.js         # ตัวจำลองข้อมูล SAP SD/MM ย้อนหลัง 180 วันแบบ Deterministic พร้อมข้อมูลผิดปกติ (DQ anomalies)
│   ├── ml/
│   │   ├── forecastEngine.js          # Backtest แบบ fit/validation/test และโมเดลพยากรณ์ 30 วัน (Holt-Winters + Payday)
│   │   └── mrpEngine.js               # ลอจิกคำนวณ Stochastic Safety Stock (EISBE), ROP (MINBE) และสร้าง Auto-PR
│   └── pipeline/
│       └── runLakehousePipeline.js    # ตัวประสานงานหลัก (Orchestrator) สำหรับ Medallion ETL + ML + MRP ครบวงจร
├── public/
│   ├── index.html                     # หน้าจอ Executive Control Tower UI (5 มุมมองหลัก)
│   ├── styles.css                     # ระบบออกแบบสไตล์องค์กร (Enterprise Rose / Alabaster Design System)
│   └── app.js                         # กราฟพยากรณ์ SVG แบบโต้ตอบ, ระบบจำลอง What-If และปุ่มจัดการเวิร์กโฟลว์ ME54N/ME59N
└── tests/
    └── lakehouse.test.js              # ชุดทดสอบอัตโนมัติ Unit & API Integration Tests จำนวน 19 เคส
```

---

## การเริ่มต้นใช้งาน (Getting Started)

> **ข้อกำหนดระบบ:** Node.js `v22.13.0` ขึ้นไป (เวอร์ชันที่ใช้ `node:sqlite` ได้โดยไม่ต้องใส่ flag `--experimental-sqlite`) ไม่ต้องรัน `npm install` เพราะไม่มี external dependencies

### 1. รัน Executive Dashboard และ REST API
เมื่อรันครั้งแรก ระบบจะสร้างชุดข้อมูล SAP 180 วัน และประมวลผล Medallion Lakehouse + Forecasting + MRP Pipeline ให้อัตโนมัติ:
```bash
npm start
```
จากนั้นเปิดเบราว์เซอร์ไปที่ `http://localhost:3000`

### 2. รันชุดทดสอบอัตโนมัติ (19 Unit & Integration Tests)
```bash
npm test
```

### 3. รันตัวสร้างข้อมูลและ Lakehouse Pipeline แยกเฉพาะส่วน
```bash
npm run generate
npm run pipeline
```

> ข้อมูลดิบใน `data/raw_sap/` ไม่ได้เก็บใน Git เพราะสร้างใหม่ได้ผลเหมือนเดิมทุกครั้ง (fixed seed) ด้วย `npm run generate` หรือสร้างให้อัตโนมัติตอน `npm start`

---

## License

[MIT](LICENSE)
