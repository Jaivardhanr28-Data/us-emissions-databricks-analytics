# 🌎 US Emissions Analytics on Databricks

**An end-to-end analytics project on the Databricks Lakehouse:** raw CSV → Bronze / Silver / Gold Delta tables (SQL-based ETL) → governed **Metric View** semantic layer → 3-page **AI/BI Dashboard** → natural-language **Genie** agent.

![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=flat&logo=databricks&logoColor=white)
![SQL](https://img.shields.io/badge/SQL-4479A1?style=flat&logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD4?style=flat)
![Unity Catalog](https://img.shields.io/badge/Unity%20Catalog-1B3139?style=flat)
![AI/BI Dashboards](https://img.shields.io/badge/AI%2FBI%20Dashboards-FF3621?style=flat)
![Genie](https://img.shields.io/badge/Genie-8A2BE2?style=flat)

📄 **[Full dashboard (PDF)](US_Emissions_Analytics_dashboard.pdf)** · 🧾 **[All SQL (pipeline.sql)](pipeline.sql)**

---

## 🎯 Business Problem

A US climate agency has a limited budget for emission-reduction programs. It needs to know:

1. **How concentrated** are emissions? Can a few states make a real difference?
2. **Where** are the biggest emitters, at state and county level?
3. Are the biggest emitters also the **least efficient**, or is that a different group?

**Dataset:** 3,142 US counties · population · greenhouse-gas emissions (metric tons CO₂e) · location · county size group · climate zone (2023 public release).

---

## 💡 Key Insights

| # | Insight | Evidence |
|---|---|---|
| 1 | **Emissions are highly concentrated** | Top 10 states = **50.9%** of US emissions; top 20 = **75%** |
| 2 | **Texas is #1, driven by size, not inefficiency** | TX = 59.0M t (10.5% of US) at 2.19 t/person, close to the US average of **1.77** |
| 3 | **Biggest ≠ least efficient** | Highest per person: **Missouri 3.51**, Tennessee 3.13. Lowest: **New York 0.51**, California 0.53 |
| 4 | **Smaller counties emit more per person** | Smallest counties ≈ **2.6 t/person** vs large metros ≈ **1.0–1.5** |
| 5 | **Most intensive counties are small rural ones** | Thayer County, NE = **5.95 t/person** (pop. 5,163), mostly NE & ND |
| 6 | **Large cities are efficient** | Los Angeles County: 10M people at just **0.50 t/person** |

### ✅ Recommendation
A single "target the biggest emitters" strategy would miss half the picture. The agency needs **two programs**:
- **Volume program:** large metro counties (Maricopa AZ, Harris TX, Cook IL) for the biggest absolute cuts
- **Efficiency program:** small, high-intensity rural counties (Midwest / Great Plains) where per-person emissions are 2–3× the national average

---

## 📊 Dashboard (Databricks AI/BI)

### Page 1: National Overview
*How big is the problem, and where?* KPI cards, county map (colour = per-person, size = total) and top 10 states.

![National Overview](images/01_national_overview.png)

### Page 2: State Drill-down
*Within a state, which counties matter?* A single state filter drives KPI cards, the top 10 counties chart and a county detail table (one filter linked across 3 datasets).

![State Drill-down](images/02_state_drilldown.png)

### Page 3: Per-Capita Intensity
*Who is inefficient, not just big?* Per-person emissions by county size, state ranking, a county-level scatter plot and the top 10 most intensive counties.

![Per-Capita Intensity](images/03_per_capita_intensity.png)

---

## 🏗️ Architecture

```mermaid
flowchart LR
    A[CSV file] --> B[Unity Catalog Volume<br/>bronze.raw_files]
    B -->|read_files + CTAS| C[Bronze Delta table<br/>emissions_raw]
    C -->|clean + cast| D[Silver Materialized View<br/>county_emissions]
    D -->|CTE + window functions| E[Gold Materialized View<br/>state_emissions_summary]
    D --> F[Metric View<br/>emissions_metrics]
    E --> G[AI/BI Dashboard<br/>3 pages]
    F --> G
    D --> G
    F --> H[Genie agent<br/>natural-language Q&A]
    D --> H
```

**Unity Catalog structure (`catalog.schema.object`):**
```
us_emissions
 ├── bronze   → raw_files (volume), emissions_raw (Delta table)
 ├── silver   → county_emissions (materialized view)
 └── gold     → state_emissions_summary (materialized view), emissions_metrics (metric view)
```

---

## 🛠️ What I Built, Step by Step

| Step | What | Databricks concept |
|---|---|---|
| 1 | Catalog + 3 schemas (bronze/silver/gold) | Unity Catalog, 3-level namespace |
| 2 | Uploaded CSV to a managed **Volume** | Governed file storage |
| 3 | Profiled the file **directly with SQL** (`read_files`) before loading | Lakehouse: query open files in place |
| 4 | **Bronze** Delta table with audit columns (`_source_file`, `_ingested_at`) | Delta Lake, CTAS, raw-data preservation |
| 5 | **Silver** materialized view: 58 → 13 columns, text → numbers, derived KPIs | SQL-based ETL, data cleaning |
| 6 | **Gold** materialized view: rank, % share, cumulative share | CTEs, window functions |
| 7 | **Metric View**: KPIs defined once in YAML, queried with `MEASURE()` | Semantic layer, prevents metric drift |
| 8 | `DESCRIBE HISTORY` + `VERSION AS OF` | Delta transaction log, time travel |
| 9 | 3-page **AI/BI Dashboard**, published with shared credentials | AI/BI Dashboards, governance |
| 10 | **Genie agent** with custom instructions (synonyms + business rules) | Conversational analytics, agent metadata |

---

## 🔍 Data Quality: Issues Found & Fixed

| Issue | How I found it | Fix |
|---|---|---|
| Emissions stored as **text with commas** (`"156,670"`) | `MAX()` returned **99,994** instead of ~9.8M (alphabetical comparison) | `TRY_CAST(REPLACE(col, ',', '') AS DOUBLE)` in Silver, done **once** |
| 58 columns, many duplicate names | Profiling with `read_files` | Kept 13 analysis columns in Silver |
| Heavily **right-skewed** county emissions | Map coloured by total looked almost blank | Encoded **per-person as colour** and **total as size** |
| Per-person risk of "average of averages" | Design review | Metric view formula = `SUM(emissions) / SUM(population)` |

**Validation:** Silver = 3,142 rows = 3,142 unique counties, 0 nulls, total 562,457,107 t. The metric view matches the Gold table exactly (TX: 59,016,307 t · 2.19 t/person).

---

## 🧠 Semantic Layer & Genie

**Metric View: one official definition per KPI**

| Measure | Formula |
|---|---|
| `total_emissions_mt` | `SUM(ghg_emissions_mt)` |
| `total_population` | `SUM(population)` |
| `emissions_per_capita` | `SUM(ghg_emissions_mt) / SUM(population)` |
| `county_count` | `COUNT(DISTINCT county_id)` |

**Genie agent instructions (agent metadata):**
- Synonyms: "carbon", "pollution", "CO2" → `ghg_emissions_mt`; "per head", "per capita" → per person
- Business rule: group per-person = `SUM / SUM`, never an average of county ratios
- Routing: state KPIs from the metric view, county questions from `county_emissions`

**Example questions tested:**
- *"Which 5 states have the highest emissions per person?"* → MO, TN, WV, KY, OK
- *"Which county in Nebraska has the highest carbon per head?"* → Thayer County (5.95)
- *"What share of total US emissions comes from the top 10 states?"* → ≈ 50.9%

---

## 🧰 Tech Stack

**Databricks Free Edition** · Unity Catalog · Volumes · Delta Lake · Databricks SQL (Serverless SQL Warehouse) · Materialized Views · Metric Views · AI/BI Dashboards · Genie

**SQL techniques:** `read_files`, CTAS, `TRY_CAST`, CTEs, window functions (`RANK`, `SUM() OVER`, running totals), `NULLIF`, `MEASURE()`, `DESCRIBE HISTORY`, time travel

---

## 📁 Repository Structure

```
├── README.md                              ← you are here
├── pipeline.sql                           ← all SQL, in run order
├── US_Emissions_Analytics_dashboard.pdf   ← full dashboard export
├── Emissions_Data_2023.csv                ← source data
└── images/                                ← dashboard screenshots
```

## ▶️ How to Reproduce
1. Create a free account at **Databricks Free Edition**
2. Create the catalog and schemas (section 1 of `pipeline.sql`), then a volume `us_emissions.bronze.raw_files`, and upload `Emissions_Data_2023.csv`
3. Run `pipeline.sql` top to bottom in the SQL Editor
4. Build the dashboard on `emissions_metrics`, `county_emissions` and `state_emissions_summary`

---

**Data:** public US county-level energy & emissions dataset (2023 release, the latest available), as used in the Alex The Analyst Databricks series. Emissions are in **metric tons** CO₂e.

**Author:** Jaivardhan Ranawat · [LinkedIn](https://www.linkedin.com/in/jaivardhan-ranawat) · [GitHub](https://github.com/Jaivardhanr28-Data)
