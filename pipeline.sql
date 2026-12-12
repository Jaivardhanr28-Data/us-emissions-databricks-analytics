-- =====================================================================
-- US Emissions Analytics on Databricks — full SQL pipeline
-- Medallion architecture (Bronze -> Silver -> Gold) + Metric View
-- Run in order in the Databricks SQL Editor (Serverless SQL Warehouse)
-- =====================================================================


-- ---------------------------------------------------------------------
-- 1. SETUP: Unity Catalog structure (catalog.schema.object)
-- ---------------------------------------------------------------------
CREATE CATALOG IF NOT EXISTS us_emissions;
CREATE SCHEMA  IF NOT EXISTS us_emissions.bronze;
CREATE SCHEMA  IF NOT EXISTS us_emissions.silver;
CREATE SCHEMA  IF NOT EXISTS us_emissions.gold;

-- Raw CSV uploaded via Catalog UI to a managed Volume:
-- /Volumes/us_emissions/bronze/raw_files/Emissions_Data_2023.csv


-- ---------------------------------------------------------------------
-- 2. PROFILE the raw file directly from the Volume (no table yet)
-- ---------------------------------------------------------------------
SELECT *
FROM read_files(
  '/Volumes/us_emissions/bronze/raw_files/Emissions_Data_2023.csv',
  format => 'csv',
  header => true
)
LIMIT 10;

-- Finding: emissions stored as TEXT with thousand separators ("156,670"),
-- so MAX() compared alphabetically and returned 99,994 instead of ~9.8M.
SELECT
  COUNT(*)                                AS total_rows,          -- 3142
  COUNT(DISTINCT state_abbr)              AS states,              -- 51
  typeof(MAX(`GHG emissions mtons CO2e`)) AS emissions_data_type, -- string
  MAX(`GHG emissions mtons CO2e`)         AS sample_value         -- 99,994 (text sort!)
FROM read_files(
  '/Volumes/us_emissions/bronze/raw_files/Emissions_Data_2023.csv',
  format => 'csv',
  header => true
);


-- ---------------------------------------------------------------------
-- 3. BRONZE: raw data loaded as-is into a Delta table + audit columns
-- ---------------------------------------------------------------------
CREATE OR REPLACE TABLE us_emissions.bronze.emissions_raw
TBLPROPERTIES ('delta.columnMapping.mode' = 'name')   -- allows column names with spaces/brackets
AS
SELECT
  *,
  _metadata.file_name   AS _source_file,   -- lineage: which file the row came from
  current_timestamp()   AS _ingested_at    -- lineage: when it was loaded
FROM read_files(
  '/Volumes/us_emissions/bronze/raw_files/Emissions_Data_2023.csv',
  format => 'csv',
  header => true
);

SELECT COUNT(*) AS rows_loaded FROM us_emissions.bronze.emissions_raw;  -- 3142


-- ---------------------------------------------------------------------
-- 4. SILVER: cleaned, typed, analysis-ready (Materialized View)
-- ---------------------------------------------------------------------
CREATE OR REPLACE MATERIALIZED VIEW us_emissions.silver.county_emissions
COMMENT 'Cleaned US county-level GHG emissions. One row per county.'
AS
SELECT
  CAST(county_id AS INT)                     AS county_id,
  state_abbr,
  county_name,
  county_state_name,
  CAST(latitude  AS DOUBLE)                  AS latitude,
  CAST(longitude AS DOUBLE)                  AS longitude,
  CAST(population AS BIGINT)                 AS population,
  population_cohort,
  doe_climate_zone,
  -- Fix: "156,670" (text) -> 156670 (number)
  TRY_CAST(REPLACE(`GHG emissions mtons CO2e`, ',', '') AS DOUBLE)   AS ghg_emissions_mt,
  -- Derived: metric tons CO2e per resident
  ROUND(
    TRY_CAST(REPLACE(`GHG emissions mtons CO2e`, ',', '') AS DOUBLE)
    / NULLIF(CAST(population AS BIGINT), 0), 4)                       AS emissions_per_capita,
  -- Derived: TRUE for the 48 contiguous states + DC (used for the map)
  state_abbr NOT IN ('AK', 'HI')             AS is_contiguous_us
FROM us_emissions.bronze.emissions_raw;

-- Data-quality check
SELECT
  COUNT(*)                                                  AS total_rows,         -- 3142
  COUNT(DISTINCT county_id)                                 AS unique_counties,    -- 3142
  SUM(CASE WHEN ghg_emissions_mt IS NULL THEN 1 ELSE 0 END) AS null_emissions,     -- 0
  typeof(MAX(ghg_emissions_mt))                             AS emissions_type,     -- double
  MAX(ghg_emissions_mt)                                     AS max_emissions,      -- 9,809,738
  ROUND(SUM(ghg_emissions_mt))                              AS total_us_emissions  -- 562,457,107
FROM us_emissions.silver.county_emissions;


-- ---------------------------------------------------------------------
-- 5. GOLD: state summary with CTE + window functions (Materialized View)
-- ---------------------------------------------------------------------
CREATE OR REPLACE MATERIALIZED VIEW us_emissions.gold.state_emissions_summary
COMMENT 'State-level GHG emissions: totals, per capita, % share of US, rank, cumulative share.'
AS
WITH state_totals AS (
  SELECT
    state_abbr,
    COUNT(*)               AS county_count,
    SUM(population)        AS population,
    SUM(ghg_emissions_mt)  AS total_emissions_mt
  FROM us_emissions.silver.county_emissions
  GROUP BY state_abbr
)
SELECT
  state_abbr,
  county_count,
  population,
  ROUND(total_emissions_mt)                                            AS total_emissions_mt,
  ROUND(total_emissions_mt / population, 2)                            AS emissions_per_capita,
  ROUND(100 * total_emissions_mt / SUM(total_emissions_mt) OVER (), 2) AS share_of_us_pct,
  RANK() OVER (ORDER BY total_emissions_mt DESC)                       AS emissions_rank,
  ROUND(100 * SUM(total_emissions_mt) OVER (
          ORDER BY total_emissions_mt DESC
          ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
        / SUM(total_emissions_mt) OVER (), 2)                          AS cumulative_share_pct
FROM state_totals;

SELECT * FROM us_emissions.gold.state_emissions_summary
ORDER BY emissions_rank
LIMIT 10;   -- rank 10 (NC) -> cumulative_share_pct = 50.87


-- ---------------------------------------------------------------------
-- 6. SEMANTIC LAYER: Metric View (define KPIs once, reuse everywhere)
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW us_emissions.gold.emissions_metrics
WITH METRICS
LANGUAGE YAML
AS $$
version: 0.1
source: us_emissions.silver.county_emissions
dimensions:
  - name: state
    expr: state_abbr
  - name: county
    expr: county_state_name
  - name: population_cohort
    expr: population_cohort
  - name: climate_zone
    expr: doe_climate_zone
  - name: is_contiguous_us
    expr: is_contiguous_us
measures:
  - name: total_emissions_mt
    expr: SUM(ghg_emissions_mt)
  - name: total_population
    expr: SUM(population)
  - name: emissions_per_capita
    expr: SUM(ghg_emissions_mt) / SUM(population)
  - name: county_count
    expr: COUNT(DISTINCT county_id)
$$;

-- Consistency check: must match the Gold table exactly (no metric drift)
SELECT
  state,
  MEASURE(total_emissions_mt)              AS total_emissions,
  ROUND(MEASURE(emissions_per_capita), 2)  AS per_capita,
  MEASURE(county_count)                    AS counties
FROM us_emissions.gold.emissions_metrics
GROUP BY state
ORDER BY total_emissions DESC
LIMIT 5;    -- TX 59,016,307 | 2.19 | 254


-- ---------------------------------------------------------------------
-- 7. DELTA LAKE: audit history + time travel
-- ---------------------------------------------------------------------
DESCRIBE HISTORY us_emissions.bronze.emissions_raw;

SELECT COUNT(*) AS rows_in_version_0
FROM us_emissions.bronze.emissions_raw VERSION AS OF 0;   -- 3142
