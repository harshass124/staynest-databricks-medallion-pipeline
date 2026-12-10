# StayNest – Databricks Medallion Data Engineering Pipeline

## Project Overview

StayNest is an end-to-end data engineering project built using **Databricks, PySpark, and Delta Lake**.

The project demonstrates how raw booking data can be ingested, cleaned, transformed, and aggregated using the Medallion Architecture (Bronze, Silver, and Gold).

It also implements incremental data loading using Delta Lake MERGE to handle existing record updates and new record insertions efficiently.

## Tech Stack

- **Platform:** Databricks
- **Programming Language:** Python
- **Big Data Processing:** PySpark
- **Storage Format:** Delta Lake
- **Architecture:** Medallion Architecture
- **Data Source:** CSV files
- **Version Control:** Git & GitHub

## Dataset

The project uses four datasets:

| Dataset | Description |
|---|---|
| bookings.csv | Raw booking transactions |
| hotels.csv | Hotel dimension data |
| customers.csv | Customer information |
| bookings_updates.csv | Incremental booking updates |

## Project Architecture

```text
             CSV DATA SOURCES
                    |
                    v
             BRONZE LAYER
          Raw Data Ingestion
                    |
                    v
             SILVER LAYER
       Data Cleaning & Transformation
       - Filter completed bookings
       - Join hotel dimension
       - Remove duplicate columns
                    |
                    v
              GOLD LAYER
          Business Aggregations
       - City-wise booking count
       - City-wise total revenue
                    |
                    v
          BUSINESS-READY DATA
```

## Key Implementations

### 1. Data Ingestion – Bronze Layer
- Read raw CSV datasets using PySpark.
- Apply schema inference.
- Add ingestion metadata.
- Store data in Delta format.
- Create managed Delta tables.

### 2. Data Cleaning – Silver Layer
- Filter completed bookings.
- Join booking transactions with the hotel dimension.
- Enrich booking data with hotel name, category, and star rating.
- Remove duplicate city columns.
- Store transformed data as a Silver Delta table.

### 3. Business Aggregation – Gold Layer
- Group bookings by city.
- Calculate total bookings per city.
- Calculate total revenue per city.
- Sort results by revenue in descending order.
- Store the aggregated output as a Gold Delta table.

### 4. Incremental Loading – Delta MERGE
Implemented incremental data loading using Delta Lake MERGE.

The incoming batch contains:
- 150 modified booking records.
- 50 new booking records.

MERGE operations:
- Update existing records based on booking_id.
- Insert new records when booking_id does not exist.
- Preserve existing records that are not part of the incoming batch.

Expected outcome: Target table row count increases by 50.

## Delta Lake Concepts Covered

- Delta Tables
- ACID Transactions
- Transaction History
- Time Travel
- UPDATE and DELETE operations
- Schema Management
- Incremental Data Loading
- MERGE (Upsert Operations)

## Repository Structure

```text
staynest-databricks-medallion-pipeline/
│
├── data/
│   ├── bookings.csv
│   ├── bookings_updates.csv
│   ├── hotels.csv
│   └── customers.csv
│
├── notebooks/
│   └── staynest_medallion_pipeline.py
│
├── screenshots/
│
└── README.md
```

## Learning Outcomes

Through this project, I gained practical experience in:

- Building data pipelines using PySpark.
- Implementing Medallion Architecture.
- Working with Delta Lake tables.
- Performing joins, filtering, and aggregations.
- Understanding incremental data processing.
- Implementing MERGE operations for upserts.
- Managing structured data using Databricks and Delta Lake.

## Future Enhancements

- Implement automated pipeline orchestration using Azure Data Factory.
- Add data quality checks and validation rules.
- Implement Change Data Feed (CDF).
- Build business dashboards using Power BI.
- Extend the pipeline with additional Gold-layer business metrics.

---

**Project:** StayNest – Databricks Medallion Data Engineering Pipeline

**Focus Areas:** PySpark | Databricks | Delta Lake | SQL | Incremental ETL
