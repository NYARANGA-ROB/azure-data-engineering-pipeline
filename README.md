# 🚖 NYC Yellow Taxi — Azure Data Engineering Pipeline

[![Azure](https://img.shields.io/badge/Azure-Data%20Engineering-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white)](https://azure.microsoft.com)
[![Databricks](https://img.shields.io/badge/Databricks-PySpark-FF3621?style=for-the-badge&logo=databricks&logoColor=white)](https://databricks.com)
[![Delta Lake](https://img.shields.io/badge/Delta%20Lake-Medallion%20Architecture-00ADD8?style=for-the-badge)](https://delta.io)
[![Power BI](https://img.shields.io/badge/Power%20BI-Reporting-F2C811?style=for-the-badge&logo=powerbi&logoColor=black)](https://powerbi.microsoft.com)
[![Status](https://img.shields.io/badge/Status-Complete-brightgreen?style=for-the-badge)](https://github.com/TejasML/azure-data-engineering-pipeline)

> End-to-end cloud data engineering pipeline that ingests, transforms, and models **39.5M NYC Yellow Taxi trip records** (July 2025 to April 2026) using a fully automated, metadata-driven Medallion Architecture on Azure — built for scale, cost-efficiency, and BI-ready output.

---

## 📌 Table of Contents

- [Overview](#-overview)
- [Experimental evaluation](#-experimental-evaluation)
- [Architecture](#️-architecture)
- [Tech Stack](#️-tech-stack)
- [Pipeline Walkthrough](#-pipeline-walkthrough)
  - [1. Metadata-Driven Ingestion (ADF)](#1-metadata-driven-ingestion-adf)
  - [2. Bronze Layer — Raw Ingestion](#2-bronze-layer--raw-ingestion)
  - [3. Silver Layer — Cleansing & Transformation](#3-silver-layer--cleansing--transformation)
  - [4. Gold Layer — Star Schema Modeling](#4-gold-layer--star-schema-modeling)
- [Infrastructure & Security](#-infrastructure--security)
- [Power BI Dashboard](#-power-bi-dashboard)
- [Project Structure](#-project-structure)
- [Cost Analysis & Optimization](#-cost-analysis--optimization)
- [Key Outcomes](#-key-outcomes)
- [Future Enhancements](#-future-enhancements)

---

## 🗺 Overview

This project implements the cloud batch pipeline from the CMP7200 proposal *Design and Evaluation of a Cloud-Based Big Data Processing Pipeline*, then provides the controlled experiment that proposal uses to compare dataset size and cluster configuration. The data is the NYC Yellow Taxi Trip Records from the NYC Taxi & Limousine Commission (TLC). Ingestion lands monthly Parquet files in Azure Data Lake Storage, and Spark cleans and aggregates them.

**What makes this pipeline production-grade:**

- **Metadata-driven orchestration** — a `months.json` config file controls which datasets are ingested. Adding a new month requires zero code changes; just update the config.
- **Medallion Architecture** — data flows through three validated layers (Bronze → Silver → Gold), each serving a distinct purpose with clear quality contracts.
- **Incremental by design** — ADF ForEach loops process each monthly file independently, making the pipeline naturally restartable and resumable on failure.
- **Security-first** — no credentials are hardcoded anywhere. All secrets live in Azure Key Vault, accessed via Databricks Secret Scope.
- **Cost-optimized** — processed 36M+ records for under £11 using deliberate infrastructure choices.

**Dataset:** [NYC TLC Yellow Taxi Trip Records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
Monthly Parquet files | **39.5M rows** (10 months, July 2025 to April 2026) | Schema: 19 columns including timestamps, coordinates, fares, tips, and payment types

---

## 🧪 Experimental evaluation

The research questions ask how dataset size and processing configuration change execution time, throughput, scalability and estimated cost. `experiments/design.json` fixes the comparison.

| Factor | Levels |
| --- | --- |
| Dataset size | **S** first 2,000,000 trips, **M** first 10,000,000 trips, **L** all ingested trips. S is a prefix of M, and both are prefixes of L, using one canonical sort. |
| Configuration | **C1** single-node baseline (4 cores), **C2** driver + 2 workers (p = 8), **C3** driver + 4 workers (p = 16). Workers are always `Standard_D4ds_v4`. The specs give the driver the same type; the C2 runs used a `Standard_D4d_v4` driver (same 4 vCores, 16 GB and East US list price) because the subscription's D4ds_v4 quota was 10 vCPUs. The driver runs no tasks and is not counted in p. |
| Replicates | 3, interleaved by `experiments/run_order.json` (seed 7200): every pair runs once per replicate, in a fresh shuffled order each replicate. 27 official runs, all cold cache. |

Every timed run does the same work and writes Parquet: drop incomplete and duplicate rows, keep positive passenger counts, distances and fares, keep a positive trip duration, then compute trip count, average distance and fare totals overall, by month and by pickup location (`sql/analytical_workload.sql`). Shuffle partitions stay at 200. File format is not varied. The cleaned data is not cached, so each of the three aggregates re-reads and re-cleans the input; that repeated work is part of the fixed workload for every configuration.

`job_seconds` starts at the Parquet read and stops when the aggregates have been written. Cluster startup, the one-row executor warmup and deletion of the previous output are stored separately and are not part of throughput or the cost estimate.

**Validity checks.** Before timing, `run_trial` compares the live cluster with the requested configuration: it must be a Databricks cluster whose worker node type is `Standard_D4ds_v4`, with the expected number of executors (driver only for C1, driver + 2 or + 4 workers for C2 and C3). A mismatch fails the run. Cold runs also switch off the Databricks disk cache (`spark.databricks.io.cache.enabled=false`, set in the cluster specs too). `--allow-unvalidated-cluster` lets you smoke-test elsewhere, but such runs are logged as `dry_run` and `analyze` keeps them out of every mean, as it does any older run without `cluster_validated: true`. The 11 local Spark runs made while building the harness are kept in `experiments/results/local_dry_runs.jsonl` for reference only; they all ran on one PC and do not measure C1, C2 or C3.

```text
throughput (MB/s) = input size (MB) / job_seconds
cost per run (£) = (VM hourly + DBU hourly) x machines x job_seconds / 3600
speed-up          = mean job_seconds of C1 / mean job_seconds of this config, same dataset size
efficiency        = speed-up / p
cpu utilisation   = executor CPU seconds / (job_seconds x p)
slot occupancy    = task run seconds / (job_seconds x p)
peak heap share   = highest executor peak JVM heap / configured heap
```

**Resource utilisation.** The timed section runs under its own Spark job group. After it finishes (outside `job_seconds`), `experiments/utilisation.py` reads the task metrics of every stage in that group from Spark's monitoring REST API on the driver: CPU time, task run time, GC time, shuffle bytes and memory/disk spill. It then waits one heartbeat and reads each executor's peak JVM heap. The gap between CPU utilisation and slot occupancy is time tasks spent waiting on storage or shuffle rather than computing. The heap peak is measured since the executor started, so it can include earlier trials on the same cluster; spill is per trial. If the metrics can't be read, the run still succeeds and `resource_utilisation.error` says why.

**Schema check.** Before building the subsets, `prepare_subsets` reads every monthly file's own schema and compares them. A required column missing from a month, or a column with different types in different months, stops preparation (override with `--allow-schema-drift`). Optional columns found in some months only, and names that differ only by case, are recorded as warnings. The report is saved as `schema_check.json` under the subset root and copied into each subset's manifest.

The hourly rates in `experiments/design.json` are East US list prices converted to pounds at 1 USD = £0.768346 (3 December 2026): Linux `Standard_D4ds_v4` at £0.1736/hour, and Jobs Compute at £0.2305 per DBU. Those products are estimates. The Azure invoice total later in this README is an actual charge, also shown in pounds, and is not a per-run cost.

Run the study from the repository root, with the matching cluster from `experiments/clusters/` already up:

```text
python -m experiments.prepare_subsets
python -m experiments.run_plan
python -m experiments.run_trial --dataset-size S --configuration C1 --replicate 1 --subset-path <subset>/S --output-root <outputs> --results experiments/results/runs.jsonl
python -m experiments.analyze experiments/results/runs.jsonl
```

On Databricks, clone this repository as a Git folder, start the configuration's cluster and run `databricks/05_run_session.ipynb` on it. It runs `databricks/04_experiment_trial.ipynb` for every trial of that configuration in the order in `experiments/run_order.json` (set `prepare_subsets` to `yes` the first time). By default it appends to `experiments/results/runs.jsonl` inside the repo folder, so results survive cluster auto-termination; commit that file after each session. Copy each cluster's startup time from the job page into `cluster_startup_seconds`. Failed runs are appended to the JSONL log and are left out of the means. `python -m experiments.analyze` reports mean, standard deviation and range, plus speed-up, parallel efficiency, estimated cost per GB, CPU utilisation, slot occupancy, peak heap share and disk spill.

It also draws the Chapter 5 figures into `experiments/results/charts/` (needs matplotlib; `--no-charts` skips them, `--charts-dir` moves them), drawing only the cells that have runs so far:

| File | Answers |
| --- | --- |
| `fig1_time_vs_size.png` | E1 / SQ1: mean job seconds against input size, one line per configuration, ±1 SD |
| `fig2_throughput_vs_size.png` | SQ1: throughput against input size |
| `fig3_speedup.png` | E2 / SQ2: speed-up of C2 and C3 over C1 at each size, with the no-gain line |
| `fig4_efficiency.png` | SQ2: parallel efficiency (speed-up / p) |
| `fig5_cpu_utilisation.png` | SQ2: CPU utilisation of the allocated cores |
| `fig6_cost_vs_time.png` | SQ3: estimated cost per run against job seconds |
| `results_table.csv` | Every cell's numbers, for the results tables |

Each configuration keeps the same colour, marker and line style in every figure, so they still read in greyscale print.

---

## 🏗️ Architecture

![Solution Architecture](architecture/solution_architecture.png)

The architecture follows a classic **ELT pattern on Azure**: raw data lands in ADLS Gen2, then Databricks transforms it in-place through the medallion layers. ADF acts purely as the orchestrator — it triggers Databricks notebooks but does not process data itself, keeping compute costs isolated to Databricks where it can be tightly controlled.

**Data flow at a glance:**

```
NYC TLC (HTTP)
      │
      ▼
ADF: Lookup months.json → ForEach → Copy Activity
      │
      ▼
ADLS Gen2: raw-landing/   ← Parquet files land here
      │
      ▼  [Databricks Notebook 01]
ADLS Gen2: bronze/        ← Delta tables, schema preserved, no filtering
      │
      ▼  [Databricks Notebook 02]
ADLS Gen2: silver/        ← Delta tables, DQ validated, features engineered
      │
      ▼  [Databricks Notebook 03]
ADLS Gen2: gold/          ← Star schema (fact + 4 dims), BI-ready
      │
      ▼
Databricks SQL Warehouse → Power BI (Import mode)
```

---

## ⚙️ Tech Stack

| Layer           | Technology                                  | Purpose                                        |
| --------------- | ------------------------------------------- | ---------------------------------------------- |
| Orchestration   | Azure Data Factory (ADF)                    | Pipeline scheduling, metadata-driven triggering |
| Storage         | Azure Data Lake Storage Gen2 (ADLS Gen2)    | Hierarchical namespace for medallion layers     |
| Compute         | Azure Databricks (Runtime 17.3 LTS)         | Distributed PySpark processing                 |
| Processing      | Apache Spark / PySpark                      | Large-scale data transformation                |
| Table Format    | Delta Lake                                  | ACID transactions, time travel, schema enforcement |
| Security        | Azure Key Vault + Databricks Secret Scope   | Zero-secret codebase                           |
| Reporting       | Power BI → Databricks SQL Warehouse         | Import-mode model over Gold layer              |
| Version Control | GitHub                                      | Pipeline JSON, notebooks, config               |
| Config          | JSON (metadata-driven)                      | Month-level ingestion control                  |

---

## 🔄 Pipeline Walkthrough

### 1. Metadata-Driven Ingestion (ADF)

![ADF Pipeline](project-assets/adf/adf_pipeline.png)

The pipeline is controlled by a small config file (`config/months.json`) stored in ADLS Gen2. ADF reads this file at runtime using a **Lookup activity**, then fans out across each entry using a **ForEach activity** — each iteration downloads one monthly Parquet file via HTTP and lands it in `raw-landing/`.

```json
[
  { "year": "2025", "month": "07" },
  { "year": "2025", "month": "08" },
  ...
]
```

**Why metadata-driven?** Without this pattern, adding a new month means editing the pipeline definition. With it, ingestion is a config change — the pipeline logic never needs to be touched. This also makes the pipeline easily adaptable to other TLC dataset types (Green Taxi, FHV) with minimal modification.

**Pipeline activity chain:**

| Step | Activity             | Detail                                                             |
| ---- | -------------------- | ------------------------------------------------------------------ |
| 1    | Lookup               | Reads `months.json` → returns array of `{year, month}` objects     |
| 2    | ForEach              | Iterates over each entry sequentially (`isSequential: true`)       |
| 3    | Copy Activity        | HTTP GET from NYC TLC → Parquet file written to `raw-landing/yellow_taxi/` |
| 4    | Notebook: Bronze     | ADF triggers `01_bronze_ingestion.ipynb` via Databricks linked service |
| 5    | Notebook: Silver     | ADF triggers `02_silver_transformation.ipynb`                      |
| 6    | Notebook: Gold       | ADF triggers `03_gold_transformation.ipynb`                        |

**Linked services configured in ADF:**
- `LS_NYC_TAXI_SOURCE` — HTTP dataset pointing to the NYC TLC public Parquet endpoint
- `LS_ADLS_GEN2` — ADLS Gen2, authenticated with the factory's managed identity (Storage Blob Data Contributor on the account)
- `LS_AZURE_DATABRICKS` — Databricks workspace, authenticated with the factory's managed identity (Contributor on the workspace). Each notebook runs on a new single-node `Standard_D4ds_v4` job cluster (DBR 17.3, single-user access mode)

The pipeline parameter `notebook_dir` gives the workspace folder holding the notebooks, for example the `databricks/` folder of a Databricks Git folder cloned from this repository.

---

### 2. Bronze Layer — Raw Ingestion

The Bronze layer is the **immutable raw store** — data is written exactly as received from the source, with no filtering, casting, or business logic applied. This is a deliberate design choice: if upstream schema changes or a data quality issue is discovered later, the original data is always available for re-processing.

**Notebook:** `databricks/01_bronze_ingestion.ipynb`

**What the notebook does:**
1. Reads every raw Parquet file in `raw-landing/yellow_taxi/` (`yellow_tripdata_{year}-{month}.parquet`)
2. Overwrites the Delta table at `bronze/yellow_taxi` with all months combined
3. Reads the static taxi zone CSV from `raw-landing/taxi_zone_lookup/` and overwrites `bronze/taxi_zone_lookup`
4. Prints row and column counts and the schema of both tables

**Bronze Delta tables:**

| Path                       | Rows (approx.) | Description                              |
| -------------------------- | -------------- | ---------------------------------------- |
| `bronze/yellow_taxi`       | 39.5M          | Raw trip records, all months combined    |
| `bronze/taxi_zone_lookup`  | 265            | NYC zone → borough/service zone mapping  |

**Key design decision:** Delta Lake is used even at the Bronze layer (not raw Parquet) for ACID writes. Because each run rebuilds the table with `overwrite` from everything in `raw-landing/`, a failed run can simply be re-run without creating duplicates.

---

### 3. Silver Layer — Cleansing & Transformation

The Silver layer applies **data quality rules and business-level enrichment**. Only records that pass all quality gates are promoted to Silver — making this the first layer that downstream analysts can trust for accurate metrics.

**Notebook:** `databricks/02_silver_transformation.ipynb`

**Spark Execution Plan:**

![Silver Layer Execution Plan](project-assets/databricks/silver_layer_execution_plan.png)

The execution plan above shows how Spark physically executes the Silver transformation at scale — filter predicates are pushed down to the scan, and the 265-row zone lookup is far below Spark's auto-broadcast threshold, so Spark plans broadcast joins for it without a hint. The Silver table is written unpartitioned.

**Data quality filters applied (with business rationale):**

| Filter                                   | Reason                                                           |
| ---------------------------------------- | ---------------------------------------------------------------- |
| `trip_distance > 0`                      | Zero-distance trips indicate meter malfunctions or test records  |
| `fare_amount > 0 AND total_amount > 0`   | Negative fares are refund/adjustment records, not actual trips   |
| `trip_duration_minutes > 0`              | Dropoff at or before pickup — inverted or corrupt timestamps     |

Silver does not filter on `passenger_count`, so trips with a zero or null count stay in. (The experiment workload in `experiments/workload.py` does drop them.)

**Feature engineering — derived columns:**

| New Column              | Derived From                  | Use in Analysis                     |
| ----------------------- | ----------------------------- | ----------------------------------- |
| `pickup_year`           | `tpep_pickup_datetime`        | Year-over-year trend analysis       |
| `pickup_month`          | `tpep_pickup_datetime`        | Seasonality patterns                |
| `pickup_day`            | `tpep_pickup_datetime`        | Day of month (1–31)                 |
| `pickup_hour`           | `tpep_pickup_datetime`        | Rush hour identification            |
| `trip_duration_minutes` | dropoff − pickup timestamps   | Speed, efficiency, and fare/min KPIs |

**Zone enrichment** — the Bronze zone lookup is left-joined twice to produce:
- `Pickup_Borough`, `Pickup_Zone`, `Pickup_Service_Zone`
- `Dropoff_Borough`, `Dropoff_Zone`, `Dropoff_Service_Zone`

This enrichment enables borough-level and corridor-level analysis in Power BI without any joins at query time.

---

### 4. Gold Layer — Star Schema Modeling

The Gold layer is the **analytical serving layer**, structured as a Star Schema for a Power BI Import-mode model. Dimensions are distinct values taken from Silver, and `fact_trips` joins to them on the TLC's own codes (natural keys); no surrogate keys are generated.

**Notebook:** `databricks/03_gold_transformation.ipynb`

The notebook writes each table as Delta files under `gold/`, then registers them as tables in the `gold` schema of a Unity Catalog catalog: the one named in its `catalog` widget, or the workspace's default catalog when that is blank.

**Star Schema:**

![Star Schema](architecture/star_schema.png)

#### Dimension Tables

| Table              | Grain                   | Key Columns                                     |
| ------------------ | ----------------------- | ----------------------------------------------- |
| `dim_date`         | One row per pickup hour | `pickup_year`, `pickup_month`, `pickup_day`, `pickup_hour` |
| `dim_pickup_zone`  | One row per taxi zone   | `PULocationID`, `Pickup_Borough`, `Pickup_Zone`, `Pickup_Service_Zone` |
| `dim_dropoff_zone` | One row per taxi zone   | `DOLocationID`, `Dropoff_Borough`, `Dropoff_Zone`, `Dropoff_Service_Zone` |
| `dim_payment_type` | One row per payment code (0–6) | `payment_type`, `payment_description` |

#### Fact Table — `fact_trips`

One row per Silver trip.

| Column                | Type    | Description                          |
| --------------------- | ------- | ------------------------------------ |
| `pickup_year`, `pickup_month`, `pickup_day`, `pickup_hour` | Key | → `dim_date` (composite) |
| `PULocationID`        | Key     | → `dim_pickup_zone`                  |
| `DOLocationID`        | Key     | → `dim_dropoff_zone`                 |
| `payment_type`        | Key     | → `dim_payment_type`                 |
| `VendorID`, `RatecodeID` | Attribute | TLC codes kept on the fact       |
| `passenger_count`     | Measure | Number of passengers                 |
| `trip_distance`       | Measure | Miles traveled                       |
| `fare_amount`         | Measure | Base fare (before tips/surcharges)   |
| `extra`, `mta_tax`, `tolls_amount`, `improvement_surcharge`, `congestion_surcharge`, `Airport_fee`, `cbd_congestion_fee` | Measure | Surcharges and fees |
| `tip_amount`          | Measure | Tip paid                             |
| `total_amount`        | Measure | Total charged to passenger           |
| `trip_duration_minutes` | Measure | Calculated trip duration           |


---

## 🔐 Infrastructure & Security

### ADLS Gen2 Storage Layout

```
adls-account/
├── raw-landing/        # Parquet files as downloaded from NYC TLC HTTP endpoint
│   └── yellow_taxi/
│       └── yellow_tripdata_2025-07.parquet
│       └── ...
│   └── taxi_zone_lookup/taxi_zone_lookup.csv
│   └── experiments/    # Experiment subsets (S/M/L) and outputs
├── bronze/             # Delta tables — raw, schema-preserved
│   └── yellow_taxi/
│   └── taxi_zone_lookup/
├── silver/             # Delta tables — DQ-validated, enriched
│   └── yellow_taxi/
└── gold/               # Delta tables — star schema, BI-optimized
    └── fact_trips/
    └── dim_date/
    └── dim_pickup_zone/
    └── dim_dropoff_zone/
    └── dim_payment_type/
```

### Security Architecture

All credentials follow a **zero-secret-in-code** pattern:

```
Azure Key Vault
      │
      │  (Databricks Secret Scope backed by Key Vault)
      ▼
Databricks Notebooks
  dbutils.secrets.get(scope="adls-scope", key="storage-account-key")
```

- Storage account key → stored in Key Vault, fetched via Secret Scope at notebook runtime
- ADF stores no credentials: it reaches ADLS and Databricks with its managed identity
- No `.env` files, no hardcoded connection strings, no credentials in Git history
- Azure RBAC controls which identities can read Key Vault secrets

### Databricks Cluster

| Property         | Value                    | Cost Impact                                |
| ---------------- | ------------------------ | ------------------------------------------ |
| Runtime          | DBR 17.3 LTS             | LTS = stable, no upgrade churn             |
| Node Type        | Standard_D4ds_v4         | 16 GB RAM, 4 vCores — sufficient for 39.5M rows |
| Mode             | Single Node              | Eliminates driver + worker split overhead  |
| Auto-termination | 15 minutes               | Cluster shuts down immediately after job   |
| Unity Catalog    | Enabled                  | Fine-grained table-level access control    |

---

## 📊 Power BI Dashboard

Power BI connects to the Gold layer via Databricks SQL Warehouse using Import Mode, requiring a manual model refresh to reflect the latest pipeline data.

**Connection architecture:**
```
fact_trips + dim_* (Gold Delta Tables)
          │
          ▼
  Databricks SQL Warehouse
  (auto-starts on query, auto-stops on idle)
          │
          ▼
  Power BI Desktop
  (Import Mode — caches data in-memory for fast performance)
```

**Dashboard pages planned:**

| Page                      | Key Metrics                                                 |
| ------------------------- | ----------------------------------------------------------- |
| Executive Overview        | Total trips, total revenue, avg fare, avg tip rate          |
| Temporal Analysis         | Trips by hour, day-of-week demand heatmap, monthly trends   |
| Revenue Breakdown         | Fare vs tip vs surcharge split, high-revenue zones          |
| Payment Analysis          | Payment type share over time, cash vs card trends           |
| Zone Intelligence         | Top pickup/dropoff corridors, borough-level flow maps       |

> 📌 Power BI `.pbix` file and dashboard screenshots will be added in a future update.

---

## 📁 Project Structure

```
azure-data-engineering-pipeline/
│
├── README.md
│
├── architecture/
│   ├── solution_architecture.png       # Full end-to-end architecture diagram
│   └── star_schema.png                 # Gold layer star schema (fact + 4 dims)
│
├── azure-data-factory/
│   ├── dataset/                        # ADF dataset JSON definitions (HTTP source, ADLS sink)
│   ├── factory/                        # Factory-level global settings
│   ├── linkedService/                  # LS_NYC_TAXI_SOURCE, LS_ADLS_GEN2, LS_AZURE_DATABRICKS
│   ├── pipeline/                       # Pipeline JSON — Lookup + ForEach + Copy + Notebook activities
│   └── publish_config.json             # ADF publish/deploy configuration
│
├── config/
│   └── months.json                     # Ingestion control — list of {year, month} to process
│
├── databricks/
│   ├── 01_bronze_ingestion.ipynb       # Parquet → Bronze Delta (raw, append-only)
│   ├── 02_silver_transformation.ipynb  # Bronze → Silver (DQ filters, feature engineering)
│   ├── 03_gold_transformation.ipynb    # Silver → Gold (star schema)
│   ├── 04_experiment_trial.ipynb       # One timed Chapter 3 trial
│   └── 05_run_session.ipynb            # Every trial for one configuration, in run order
│
├── experiments/
│   ├── design.json                     # Sizes, clusters, pricing, quality rules
│   ├── clusters/                       # C1 baseline, C2 and C3 distributed cluster specs
│   ├── prepare_subsets.py              # Per-month schema check, then deterministic Parquet prefixes
│   ├── schema_check.py                 # Compares monthly file schemas (types, missing columns)
│   ├── utilisation.py                  # CPU, task time, spill and peak heap from Spark's REST API
│   ├── run_trial.py                    # Timed workload plus result log
│   ├── run_order.json                  # Interleaved 27-run order
│   ├── analyze.py                      # Mean, spread, speed-up, efficiency, cost
│   ├── charts.py                       # Chapter 5 figures and results_table.csv
│   └── results/
│       ├── runs.jsonl                  # Official run log (C1 runs from Azure so far)
│       ├── summary.json                # analyze output for the runs so far
│       └── local_dry_runs.jsonl        # Local harness smoke tests, not study data
│
├── sql/
│   ├── analytical_workload.sql         # Trip count, average distance, fare totals
│   └── sql_warehouse_validation.sql    # Row samples for the Gold tables
│
└── project-assets/
    ├── adf/
    │   ├── adf_pipeline.png            # ADF pipeline canvas — activity chain
    │   ├── adf_monitor_success.png     # Monitor view — successful pipeline run history
    │   ├── linked_services.png         # Three configured linked services
    │   ├── resource_group.png          # Azure resource group — all provisioned services
    │   ├── storage_containers.png      # ADLS Gen2 four-container medallion layout
    │   └── project_cost_analysis.png   # Azure cost breakdown by service
    ├── databricks/
    │   ├── databricks_workspace.png    # Workspace with medallion notebooks
    │   ├── cluster.png                 # Single-node cluster configuration
    │   ├── Job.png                     # Databricks Job triggered by ADF
    │   └── silver_layer_execution_plan.png  # Spark physical plan for Silver transformation
    └── powerbi/                        # Power BI dashboard screenshots (coming soon)
```

---

## 💰 Cost Analysis & Optimization

![Project Cost Analysis](project-assets/adf/project_cost_analysis.png)

**Actual invoice for building and running the lakehouse: £10.48.** Azure billed ₹1,269.54. That amount is converted here at the 3 December 2026 rate of £0.008255 per rupee (1 USD = 93.08069 INR and £0.768346). It is not the per-run estimate from the Chapter 3 formula, and it does not compare C1, C2 and C3.

### Cost Breakdown

| Service | Cost | Notes |
| ------------------------ | ------------- | ------------------------------------------------------ |
| NAT Gateway | £4.72 | Outbound internet for HTTP downloads from NYC TLC |
| Azure Databricks | £2.78 | Spark compute for Bronze/Silver/Gold transformations |
| Virtual Machines | £1.88 | Underlying VM for Databricks single-node cluster |
| Virtual Network | £0.52 | Network infrastructure for resource communication |
| ADLS Gen2 Storage | £0.44 | Storage of raw Parquet + Delta tables across 4 layers |
| Azure Data Factory v2 | £0.14 | Pipeline runs, activity executions + secret reads |
| **Total** | **£10.48** | |

### Cost Optimization Decisions

Every infrastructure choice in this project was made with cost in mind alongside functionality:

**1. Single-Node Databricks Cluster**
Using a `Standard_D4ds_v4` single-node cluster instead of a multi-node cluster eliminates the driver/worker VM split. For a dataset of this size (39.5M rows), a single node with 16 GB RAM and 4 vCores processes Silver and Gold transformations efficiently using local Spark mode. This alone reduces Databricks cost by ~50% vs a 2-node setup.

**2. 15-Minute Auto-Termination**
The cluster shuts down automatically after 15 minutes of inactivity. Since ADF triggers notebooks sequentially (Bronze → Silver → Gold), the cluster stays active only during active processing and terminates immediately after the Gold notebook completes. No idle compute billing.

**3. Broadcast Join for Zone Lookup**
The `taxi_zone_lookup` table (265 rows) is small enough that Spark broadcasts it automatically during the Silver enrichment joins. This avoids a shuffle join (which would require data redistribution across nodes), reducing execution time.

**4. ADF Metadata-Driven Pattern (vs Hardcoded Pipelines)**
Running one parameterized pipeline instead of N individual pipelines means fewer ADF activity execution charges and zero duplicated pipeline management overhead.

**5. NAT Gateway (Identified Cost Driver)**
The NAT Gateway was the largest single cost contributor — required for Databricks clusters in a private VNet to reach the public internet (for NYC TLC HTTP downloads). In a cost-optimized production setup, this would be replaced with an **Azure Private Endpoint** for ADLS and a **Service Endpoint** for ADF, eliminating the NAT Gateway entirely for most traffic.

---

## 🎯 Key Outcomes

**Technical skills demonstrated:**

- End-to-end pipeline design on Azure — from HTTP source to BI layer
- Metadata-driven ADF orchestration using Lookup + ForEach patterns
- Medallion Architecture with Delta Lake ACID guarantees at every layer
- PySpark transformation logic at 36M+ row scale — DQ, feature engineering, star schema modeling
- Broadcast joins and predicate pushdown
- Security architecture using Azure Key Vault + Databricks Secret Scope
- Power BI integration via Databricks SQL Warehouse
- Separation of the actual lakehouse invoice from the per-run cost estimates used to compare cluster configurations

**Data engineering principles applied:**

- **Separation of concerns** — ADF orchestrates, Databricks computes, ADLS stores; no mixing of roles
- **Idempotency** — every notebook can be re-run safely; Delta's transaction log prevents duplicate writes
- **Data lineage** — raw data is always preserved in Bronze; Silver and Gold are always reproducible

---

## 🚀 Future Enhancements

- [ ] **Incremental loading** — Delta `MERGE` (upsert) instead of rebuilding every table on each run
- [ ] **Partitioning** — partition Silver and Gold by `pickup_year` / `pickup_month` for date-filtered queries
- [ ] **Surrogate keys** — replace the composite date key and TLC codes with generated keys
- [ ] **Structured Streaming** — near-real-time ingestion from TLC live feed
- [ ] **SCD Type 2** — track zone name/borough changes in dimension tables over time
- [ ] **CI/CD** — GitHub Actions to validate ADF JSON and run Databricks notebook tests on PR
- [ ] **Data quality framework** — replace manual filters with Great Expectations or Databricks DQ
- [ ] **Multi-dataset expansion** — Green Taxi and FHV datasets using the same pipeline pattern
- [ ] **Replace NAT Gateway** — use Private Endpoints to eliminate the largest cost driver
- [ ] **Power BI dashboard** — publish `.pbix` and add screenshots to `project-assets/powerbi/`
- [ ] **Production deployment** — move from Azure for Students to a proper Azure subscription with RBAC policies

---

Built with ☁️ on Azure | [NYC TLC Open Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) | Delta Lake + Databricks
