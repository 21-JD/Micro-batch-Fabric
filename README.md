# fabric_repo
# NYC Yellow Taxi Data Engineering Project — Microsoft Fabric

An end-to-end data engineering project built using **Microsoft Fabric**, demonstrating simulated streaming ingestion, event-driven data processing, incremental transformations, and a Medallion Lakehouse architecture.

The project uses the 2023 NYC Yellow Taxi dataset to simulate real-time data ingestion through Fabric Eventstream and incrementally process the data into analytics-ready Gold tables.

---

## Architecture

![Microsoft Fabric Project Architecture](img/j.jpeg)

## Project Overview

This project demonstrates how to build a modern data engineering pipeline using Microsoft Fabric.

Instead of loading the entire dataset into the Lakehouse at once, a Python producer simulates streaming ingestion by sending data in micro-batches to a Fabric Eventstream custom endpoint.

Eventstream continuously receives the incoming records and writes them into the Bronze layer of the Lakehouse.

Fabric notebooks then process the data incrementally using **Delta Change Data Feed (CDF)**, moving it through Bronze, Silver, and Gold layers.

### Data Flow

1. **Data Ingestion:** A Python producer reads the NYC Yellow Taxi dataset and sends records in simulated streaming micro-batches.
2. **Eventstream:** Fabric Eventstream receives incoming events through its custom endpoint.
3. **Bronze Layer:** Raw incoming records are stored in a Fabric Lakehouse.
4. **Silver Layer:** PySpark transformations clean, validate, and standardize the data.
5. **Gold Layer:** Data is transformed into fact, dimension, and aggregate tables.
6. **Analytics:** Gold tables are available for SQL analytics and Power BI reporting.

---

## Technology Stack

| Technology | Purpose |
|---|---|
| Microsoft Fabric | Data engineering platform |
| Fabric Eventstream | Streaming ingestion |
| Fabric Lakehouse | Centralized data storage |
| PySpark | Data transformation |
| Delta Lake | Lakehouse storage and transaction management |
| Delta Change Data Feed | Incremental data processing |
| Fabric Data Pipeline | Notebook orchestration |
| Python | Simulated streaming producer |
| Power BI | Data visualization and analytics |
| GitHub | Source code and version control |

---

## Medallion Architecture

The project follows the Bronze → Silver → Gold Medallion architecture.

### 1. Bronze Layer

**Table:** `bronze.bronze_data`

The Bronze layer stores raw records received from Fabric Eventstream.

Responsibilities:
- Ingest incoming micro-batches.
- Preserve the original taxi trip attributes.
- Retain ingestion metadata such as `source` and `ingestion_time`.
- Enable Delta Change Data Feed for incremental downstream processing.

The Bronze layer acts as the raw landing zone for incoming data.

### 2. Silver Layer

**Table:** `silver.silver_data`

Notebook: `NB_Bronze_To_Silver`

The Silver layer contains cleaned, validated, and standardized taxi trip records.

Transformations include:
- Casting columns into appropriate data types.
- Converting pickup and dropoff timestamps.
- Validating trip records using data quality rules.
- Filtering invalid records.
- Calculating trip duration in minutes.
- Deriving pickup month for analytical use.

**Incremental Processing:**

Delta Change Data Feed identifies newly inserted Bronze records. Only new records are processed and appended to Silver, avoiding unnecessary full-table processing during subsequent runs.

### 3. Gold Layer

Notebook: `NB_Silver_To_Gold`

The Gold layer contains analytics-ready tables designed for reporting and analytical queries.

#### Fact Table

| Table | Description |
|---|---|
| `gold.fact_trips` | Individual taxi trip records with measures and dimension keys |

#### Dimension Tables

| Table | Description |
|---|---|
| `gold.dim_date` | Date attributes such as year, month, quarter, and day |
| `gold.dim_payment` | Payment type descriptions |
| `gold.dim_location` | Pickup and dropoff location identifiers |

#### Aggregate Tables

| Table | Description |
|---|---|
| `gold.agg_daily_revenue` | Daily trip counts, revenue, average fare, and tips |
| `gold.agg_hourly_trips` | Hourly trip counts, revenue, and average trip duration |

**Incremental Processing:**

Silver Change Data Feed identifies newly inserted records.

- New trip records are appended to the fact table.
- New date and location records are added to their respective dimension tables.
- Affected daily and hourly aggregates are recalculated using the complete Silver data for those dates or time windows.

This maintains accurate aggregate values without rebuilding every Gold table.

---

## Incremental Data Processing with Delta CDF

A key feature of this project is incremental processing using Delta Change Data Feed.

Instead of repeatedly scanning and transforming the entire dataset, CDF tracks row-level changes between Delta table versions.

The pipeline uses two independent processing checkpoints:

| Pipeline | Source | Destination | Checkpoint |
|---|---|---|---|
| Bronze to Silver | `bronze.bronze_data` | `silver.silver_data` | `bronze_to_silver` |
| Silver to Gold | `silver.silver_data` | Gold tables | `silver_to_gold` |

Checkpoint information is stored in:

`control.pipeline_checkpoint`

Each checkpoint tracks the last successfully processed Delta version.

### Processing Workflow

1. Read the last processed Delta version from the checkpoint table.
2. Identify the latest available Delta table version.
3. Read changes between the two versions using CDF.
4. Filter newly inserted records.
5. Perform the required transformations.
6. Write the incremental results to the destination tables.
7. Update the checkpoint after successful processing.

This approach avoids reprocessing previously consumed data during normal pipeline executions.

---

## Orchestration

Fabric Data Pipeline is used to orchestrate the processing notebooks.

The execution sequence is:

```text
Fabric Data Pipeline
        |
        v
NB_Bronze_To_Silver
        |
        v
NB_Silver_To_Gold
```

The notebooks can be triggered periodically to process newly ingested micro-batches.

This separates continuous event ingestion from scheduled analytical processing.

---

## GitHub Integration

GitHub is used for source code management and project version control.

The repository can contain:
- Python streaming producer.
- Fabric notebook source files.
- Project architecture diagram.
- README and documentation.

The actual taxi dataset and Lakehouse tables remain stored in Microsoft Fabric OneLake rather than being pushed to GitHub.

---

## Key Engineering Concepts Demonstrated

- Simulated streaming ingestion using Python.
- Event-driven data ingestion with Microsoft Fabric Eventstream.
- Medallion Lakehouse architecture.
- PySpark transformations and data quality validation.
- Delta Lake transaction management.
- Incremental processing with Delta Change Data Feed.
- Delta version-based checkpoint management.
- Star schema modelling.
- Incremental fact and dimension loading.
- Aggregate maintenance for analytical workloads.
- Pipeline orchestration using Microsoft Fabric Data Pipeline.

---

## Future Enhancements

- Integrate NYC Taxi Zone lookup data to enrich location dimensions.
- Develop Power BI dashboards for revenue and trip analysis.
- Add pipeline execution logging and failure monitoring.
- Improve recovery handling for partially completed incremental runs.

---

## Disclaimer

This project uses simulated streaming ingestion. The Python producer sends historical NYC Yellow Taxi records in micro-batches to demonstrate streaming ingestion and incremental data processing.

The project is intended for learning and demonstrating Microsoft Fabric data engineering capabilities.
