![AirIndia Flight and Booking Data Pipeline Architecture](Air_india_project_image.png)
# ✈️ AirIndia Flight Data Engineering Project

An end-to-end data engineering pipeline built on **Databricks** that processes AirIndia flight data (bookings, flights, passengers, airports) through a **Medallion Architecture (Bronze → Silver → Gold)** using Auto Loader, Lakeflow Spark Declarative Pipelines (SDP), Delta Lake, and Unity Catalog.

## 📌 Project Overview

Raw CSV files for 4 entities land in a Unity Catalog volume. The pipeline incrementally ingests them with Auto Loader, cleans and deduplicates them with data-quality rules and Auto CDC, and builds a Gold star schema (SCD Type 2 dimensions + fact table) ready for analytics.

```
CSV files (bookings, flights, passengers, airports)
        │
        ▼
┌─────────────────┐   Auto Loader    ┌─────────────────┐   SDP Pipeline    ┌─────────────────┐   SDP Pipeline
│  RAW Volume     │ ───────────────► │      BRONZE     │ ────────────────► │      SILVER     │ ────────────────►
│  (UC Volume)    │  schemaEvolution │  (Delta files)  │  expectations+CDC │  (Delta tables) │  SCD Type 2 dims
└─────────────────┘                 └─────────────────┘                    └─────────────────┘  + fact table
                                                                                                        │
                                                                                                        ▼
                                                                                                 ┌──────────────┐
                                                                                                 │     GOLD     │
                                                                                                 │ Star Schema  │
                                                                                                 └──────────────┘
```

## 🗂️ Project Structure

```
AirIndia_flight_WS/
└── dlt/
    └── transformations/
        ├── defining and creating catalog & directory.ipynb   # Creates UC catalog + schemas (raw/bronze/silver/gold) + volumes
        ├── src_parameters.ipynb                                # Source list (bookings, flights, passengers, airports) shared via job task values
        ├── ingesting data.ipynb                                # Auto Loader (cloudFiles) bronze ingestion, parameterized by `src` widget
        ├── silver_transformations.py                                # Bronze → Silver SDP pipeline (staging, casting, expectations, Auto CDC SCD1, silver_obt)
        └── gold.py                                             # Silver → Gold SDP pipeline (SCD Type 2 dimensions + gold_fact_table)
```

## 🔄 Pipeline Details

### 1. Setup — `defining and creating catalog & directory.ipynb`
- Creates Unity Catalog schemas: `raw`, `bronze`, `silver`, `gold` under `airindia_flight_catalog`
- Creates the `raw.raw_volume` UC volume with one folder per source: `passengers/`, `flights/`, `bookings/`, `airports/`

### 2. Parameters — `src_parameters.ipynb`
- Defines the list of data sources and publishes it as a job task value, so the ingestion notebook runs once per source

### 3. Bronze Ingestion — `ingesting data.ipynb`
- **Auto Loader** (`cloudFiles` format, CSV) reads new files incrementally from `raw_volume/{src}/`
- **Schema evolution** in `rescue` mode captures unexpected columns in `_rescued_data`
- Checkpoints stored in `bronze_volume/{src}/checkpoint`; data written as Delta to `bronze_volume/{src}/data`

### 4. Silver Transformations — `silver_transformations.py` (SDP)
- **bookings**: staging → type casting (`booking_date`→timestamp, `amount`→double) → `silver_bookings` with 6 data-quality **expectations** (`expect_all_or_drop`: `booking_id`, `passenger_id`, `flight_id`, `airport_id`, `booking_date` not null and `amount >= 0` — invalid rows are dropped)
- **airports / passengers / flights**: staging views → **Auto CDC flow (SCD Type 1)** keyed on `airport_id` / `passenger_id` / `flight_id` into `silver_*` streaming tables, each enforced with the same expectations
- **`silver_obt`**: business view joining bookings + passengers + flights + airports — every row is fully populated with attributes from all four entities

### 5. Gold Star Schema — `gold.py` (SDP)
- **SCD Type 2 dimensions** built from the per-entity silver tables (with `skipChangeCommits`) via Auto CDC (sequenced by `modifiedDate`):
  - `dim_gold_airports`, `dim_gold_flights`, `dim_gold_passengers`
- **`gold_fact_table`**: materialized view over `silver_obt` (`airport_id`, `flight_id`, `passenger_id`, `booking_id`, `amount`, `booking_date`)

## 🛠️ Tech Stack

| Component | Technology |
| --- | --- |
| Platform | Databricks |
| Orchestration | Lakeflow Jobs (task values fan out ingestion per source) |
| Pipelines | Lakeflow Spark Declarative Pipelines (SDP) |
| Ingestion | Auto Loader (`cloudFiles`) with schema evolution |
| Storage | Delta Lake + Unity Catalog Volumes |
| Governance | Unity Catalog (`airindia_flight_catalog`) |
| Language | PySpark / SQL |

## 🚀 How to Run

1. Run `defining and creating catalog & directory.ipynb` to create the catalog, schemas, and volumes
2. Upload the source CSVs into `/Volumes/airindia_flight_catalog/raw/raw_volume/{bookings|flights|passengers|airports}/`
3. Run `src_parameters.ipynb` (job task) — it publishes the source list
4. Run `ingesting data.ipynb` once per source (the `src` widget / task value selects the source)
5. Run the SDP pipeline containing `silver_transformations.py` to build the Silver layer
6. Run the SDP pipeline containing `gold.py` to build the Gold star schema

## 📊 Final Data Model (Gold)

- **Fact**: `gold_fact_table` — one row per booking with amount and booking date
- **Dimensions (SCD 2)**: `dim_gold_airports`, `dim_gold_flights`, `dim_gold_passengers` — full change history preserved
