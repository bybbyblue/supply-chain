# SAP S/4HANA Supply Chain Medallion Lakehouse & Stochastic MRP Engine

ระบบ **Supply Chain Data Lakehouse แบบครบวงจร (End-to-End)** ที่รวมกระบวนการ **พยากรณ์ความต้องการสินค้าแบบอนุกรมเวลา (Time-Series Demand Forecasting)** และ **ระบบสร้างใบขอซื้ออัตโนมัติตามมาตรฐาน SAP MRP (`EBAN`)** พร้อมหน้าจอ Control Tower — พัฒนาด้วย **Node.js (`node:sqlite`, `node:http`, `node:test`)** โดย**ไม่พึ่งพาไลบรารีภายนอก (Zero External Dependencies)**

ออกแบบมาเพื่อผสาน 3 ศาสตร์หลักเข้าไว้ในระบบองค์กรเดียวที่รันใช้งานได้จริง:
- **Data Engineering (DE):** สถาปัตยกรรม Medallion (Bronze / Silver / Gold), Data Quality Quarantine Gate, Audit Trail และการทำ Star Schema
- **Data Science (DS):** การทำ Time-Series Backtesting แบบป้องกัน Data Leakage และการคำนวณ Stochastic Inventory Optimization
- **SAP S/4HANA Consulting:** โครงสร้างตารางและกระบวนการธุรกิจตามมาตรฐาน **SD (Order-to-Cash: O2C)** และ **MM (Procure-to-Pay: P2P)**

---

## สถาปัตยกรรมระบบหลัก (Medallion Lakehouse + มาตรฐาน SAP ERP)

```text
SAP ERP Extracts (SD & MM)
  │  Master Data: MARA, MAKT, MARC, MARD, LFA1, KNA1
  │  Transactional: VBAK/VBAP (O2C), EKKO/EKPO & EBAN (P2P), MSEG (101/601)
  ▼
[Bronze Layer] ตาราง Staging ข้อมูลดิบจาก SAP + ด่านคัดกรองคุณภาพข้อมูลแบบ Append-Only (`dq_quarantine_log`)
  │  ตรวจจับรายการ VBAP ที่ไม่มี Header (Orphan), สต็อก LABST ติดลบ, รหัสเคลื่อนไหว BWART ไม่รองรับ,
  │  ค่าพารามิเตอร์ MARC MRP ไม่ถูกต้อง และราคา EKPO เป็นศูนย์ — แยกบันทึกตาม `batch_id`
  ▼
[Silver Layer] ข้อมูล SAP ที่ผ่านการตรวจสอบและปรับมาตรฐานแล้ว + กระทบยอดสต็อก (`MARD` vs `MSEG`) + คำนวณ Vendor Lead Time จริง (`EKKO` -> `MSEG 101`)
  ▼
[Gold Layer] Star Schema (`dim_material`, `dim_vendor`, `dim_customer`, `fact_daily_demand`, `fact_inventory_position`)
  │  SQL Window Views: `v_daily_demand_rolling` (ค่าเฉลี่ยเคลื่อนที่ 7 วัน / เทียบสัปดาห์ก่อนด้วย LAG), `v_abc_xyz_classification` (จัดกลุ่ม Pareto ABC-XYZ)
  ▼
[ML & SAP MRP Engine]
  │  1. Holdout Backtest 28 วัน: เปรียบเทียบ Baseline (7D Moving Avg) กับ Holt-Winters Seasonal + Payday Feature Regression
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
| `MSEG` | MM-IM Movement | เอกสารการเคลื่อนไหวสินค้า (`BWART = '101'` รับสินค้าเข้าจาก PO, `BWART = '601'` ตัดจ่ายสินค้าตามใบสั่งขาย) |
| `EBAN` | MRP Output | ใบขอซื้อ Purchase Requisitions (`ESTKZ = 'B'` สร้างอัตโนมัติจาก MRP เทียบกับ `'R'` สร้างเอง; `FRGKZ = N / R / C`) |
| `dq_quarantine_log` | Governance | บันทึกประวัติตรวจสอบคุณภาพข้อมูลแบบ Append-Only แยกตาม `batch_id` |
| `v_abc_xyz_classification` | Gold View | SQL Window View จัดกลุ่มสินค้าตามสัดส่วนรายได้ Pareto (ABC) และความผันผวนของอุปสงค์ (XYZ) |
| `v_daily_demand_rolling` | Gold View | SQL Window View คำนวณค่าเฉลี่ยเคลื่อนที่ 7 วัน (`ROWS BETWEEN 6 PRECEDING AND CURRENT ROW`) และเทียบสัปดาห์ก่อนหน้าด้วย `LAG(7)` |

---

## สมการ Stochastic Safety Stock & Reorder Point (`src/ml/mrpEngine.js`)

แทนที่จะใช้ค่าพารามิเตอร์คงที่ใน ERP (`MARC.EISBE`) ตัว MRP Engine จะคำนวณโดยนำ **ทั้งความผันผวนของความต้องการสินค้า (`sigma_D`)** และ **ความผันผวนของระยะเวลาส่งมอบจริงจากซัพพลายเออร์ (`sigma_LT` ที่คำนวณจาก `MSEG 101 - EKKO.BEDAT`)** มาคิดร่วมกัน:

```text
Dynamic Safety Stock (EISBE) = ceil( Z_alpha * sqrt( LT_mean * sigma_D^2 + D_forecast^2 * sigma_LT^2 ) )
Dynamic Reorder Point (MINBE) = ceil( (D_forecast * LT_mean) + EISBE )
Net Available Stock (MD04)    = MARD.LABST + Open PO (EKPO) + Open PR (EBAN)
```

เมื่อใดก็ตามที่ `Net Available Stock <= MINBE` ระบบจะสร้างใบขอซื้อ (Purchase Requisition) ลงในตาราง `EBAN` โดยอัตโนมัติ (`ESTKZ = 'B'`, `FRGKZ = 'N'`) พร้อมบังคับเงื่อนไขจำนวนสั่งซื้อขั้นต่ำตามมาตรฐาน SAP Minimum Lot Size (`MARC.BSTMI`)

---

## โครงสร้างโปรเจกต์ (Project Structure)

```text
D:\project\sap-supply-chain-lakehouse\
├── package.json
├── .gitignore
├── README.md
├── src/
│   ├── server.js                      # HTTP Server และ REST API ในตัว (MD04, ME54N, ME59N, SE16N)
│   ├── db/
│   │   ├── schema.sql                 # โครงสร้าง DDL เลเยอร์ Bronze / Silver / Gold และ SQL Window Views
│   │   └── database.js                # ตัวเชื่อมต่อ node:sqlite รองรับโหมด ":memory:" สำหรับการทดสอบ
│   ├── generator/
│   │   └── generateSapData.js         # ตัวจำลองข้อมูล SAP SD/MM ย้อนหลัง 180 วันแบบ Deterministic พร้อมข้อมูลผิดปกติ (DQ anomalies)
│   ├── ml/
│   │   ├── forecastEngine.js          # ระบบ Holdout Backtest 28 วัน และโมเดลพยากรณ์ 30 วัน (Holt-Winters + Payday)
│   │   └── mrpEngine.js               # ลอจิกคำนวณ Stochastic Safety Stock (EISBE), ROP (MINBE) และสร้าง Auto-PR
│   └── pipeline/
│       └── runLakehousePipeline.js    # ตัวประสานงานหลัก (Orchestrator) สำหรับ Medallion ETL + ML + MRP ครบวงจร
├── public/
│   ├── index.html                     # หน้าจอ Executive Control Tower UI (5 มุมมองหลัก)
│   ├── styles.css                     # ระบบออกแบบสไตล์องค์กร (Enterprise Rose / Alabaster Design System)
│   └── app.js                         # กราฟพยากรณ์ SVG แบบโต้ตอบ, ระบบจำลอง What-If และปุ่มจัดการเวิร์กโฟลว์ ME54N/ME59N
└── tests/
    └── lakehouse.test.js              # ชุดทดสอบอัตโนมัติ Unit & API Integration Tests จำนวน 12 เคส
```

---

## การเริ่มต้นใช้งาน (Getting Started)

> **ข้อกำหนดระบบ:** Node.js `v22.5.0` ขึ้นไป (ไม่ต้องรัน `npm install` เพราะไม่มี external dependencies)

### 1. รัน Executive Dashboard และ REST API
เมื่อรันครั้งแรก ระบบจะสร้างชุดข้อมูล SAP 180 วัน และประมวลผล Medallion Lakehouse + Forecasting + MRP Pipeline ให้อัตโนมัติ:
```bash
npm start
```
จากนั้นเปิดเบราว์เซอร์ไปที่ `http://localhost:3000`

### 2. รันชุดทดสอบอัตโนมัติ (12 Unit & Integration Tests)
```bash
npm test
```

### 3. รันตัวสร้างข้อมูลและ Lakehouse Pipeline แยกเฉพาะส่วน
```bash
npm run generate
npm run pipeline
```
