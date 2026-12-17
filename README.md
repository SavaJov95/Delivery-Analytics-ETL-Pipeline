# Delivery Analytics - End-to-End ETL Pipeline

An end-to-end batch ETL pipeline built with **Databricks, Apache Spark, PySpark and Delta Lake**, following the Medallion Architecture.

The project transforms raw delivery data into validated analytical datasets through incremental ingestion, data cleaning, data quality checks and automated workflow orchestration.

---

## Project Overview

The goal of this project is to build a reliable data processing pipeline for a fictional delivery business.

The pipeline processes:
- **31 daily CSV files** containing delivery records for January 2024.
- **2 JSON files and 1 CSV file** containing reference data related to courier services and delivery zones.

Raw data is processed through three layers:

- **Bronze:** Raw data ingestion and source metadata tracking.
- **Silver:** Data cleaning, deduplication, validation and incremental upsert operations.
- **Gold:** Business-oriented aggregations designed for analytical use.

The entire workflow is orchestrated using Databricks Jobs, with dedicated data quality validation tasks.

## Architecture

![Delivery Analytics Architecture](docs/delivery_analytics_architecture.png)

The pipeline follows the **Medallion Architecture**, separating raw ingestion, data transformation and analytical data preparation.

## Data Pipeline

### 1. Bronze Layer - Raw Data Ingestion

The Bronze layer stores raw delivery data ingested from daily CSV files.

Key implementation details:
- Reads CSV files using Spark SQL `read_files()`.
- Implements incremental file ingestion by checking previously processed filenames.
- Stores source metadata, including:
  - `izvorni_fajl` - original source filename.
  - `ucitano_u` - ingestion timestamp.
- Uses Delta tables as the storage format.

The ingestion process identifies new files and skips files that have already been loaded.

### 2. Silver Layer - Data Cleaning and Transformation

The Silver layer contains cleaned and validated delivery records.

Key transformations:
- Removes completely identical duplicate records using `SELECT DISTINCT`.
- Excludes records with invalid delivery fees.
- Filters invalid delivery distances.
- Excludes records with zero package count while allowing NULL values.
- Validates pickup and drop-off timestamps.
- Excludes records without a delivery ID.
- Calculates delivery duration in minutes.

**Incremental upsert using Delta Lake MERGE**

The Silver table is populated and maintained using `MERGE`, with `delivery_id` as the matching key.

- `WHEN MATCHED`: Updates existing records.
- `WHEN NOT MATCHED`: Inserts new records.

### 3. Gold Layer - Analytical Data Preparation

The Gold layer contains two analytical tables designed to support delivery performance analysis.

**Gold Table 1 - Daily Delivery Performance**

`dostave_po_danu`

Aggregates delivery data by pickup date and provides:
- Daily number of deliveries.
- Total order value.

**Gold Table 2 - Regional Courier Performance**

`dostave_po_regionu`

Aggregates delivery performance by region and courier service.

Metrics include:
- Number of deliveries.
- Average delivery duration.
- Percentage of late deliveries.

Late deliveries are identified by comparing actual delivery duration with the promised delivery time defined for each courier service.

---

## Data Quality Framework

Data quality validation is implemented across the Silver and Gold layers to ensure data consistency and reliability.

### Silver Data Quality

Checks include:
- Table completeness (non-empty table).
- Non-null and unique delivery IDs.
- Valid delivery fees.
- Valid package counts.
- Delivery distance within the permitted range.
- Valid pickup and drop-off timestamps.
- Positive and non-null delivery duration.

### Gold Input Validation

Before generating Gold tables, reference data and relationships are validated.

Checks include:
- Non-null and unique courier IDs.
- Non-null and unique location IDs.
- Referential integrity between deliveries and courier services.
- Referential integrity between deliveries and delivery zones.

### Gold Data Quality

Checks include:
- Table completeness.
- Valid dates and dimensional attributes.
- Uniqueness of aggregation keys.
- Valid delivery counts and performance metrics.
- Late delivery percentage within the 0-100% range.
- Reconciliation of aggregated delivery counts against the Silver layer.

**Failure handling**

Each validation produces a PASS/FAIL result and reports the number of failed records.

When a critical validation fails, the notebook raises an exception, causing the corresponding Databricks Job task to fail and preventing dependent tasks from executing.

---

## Workflow Orchestration

The pipeline is orchestrated using **Databricks Jobs**, with task dependencies defining the execution order.

The workflow consists of six tasks:

1. `bronze_ingestion`
2. `silver_transformation`
3. `silver_data_quality`
4. `gold_input_validation`
5. `gold_aggregation`
6. `gold_data_quality`

Silver Data Quality and Gold Input Validation run independently after the Silver transformation. Gold aggregation starts only after both validation tasks succeed.

![Databricks Job Workflow](docs/databricks_job_workflow.png)

## Data Quality Results

The project includes dedicated validation reports for the Silver and Gold layers.

**Silver Data Quality Report**

![Silver Data Quality Report](docs/silver_dq_report.png)

**Gold Input Validation Report**

![Gold Input Validation Report](docs/gold_input_validation_report.png)

**Gold Data Quality Report**

![Gold Data Quality Report](docs/gold_dq_report.png)

## Technologies Used

- **Databricks** - Data processing environment and workflow orchestration.
- **Apache Spark** - Distributed data processing.
- **PySpark** - DataFrame transformations and aggregations.
- **Spark SQL** - Data querying and transformation.
- **Delta Lake** - Reliable data storage and MERGE operations.
- **Python** - Pipeline logic, validation and execution control.
- **Medallion Architecture** - Bronze, Silver and Gold data organization.

## Repository Structure

```text
delivery-analytics-etl/
│
├── README.md
│
├── notebooks/
│   ├── bronze_ingestion.py
│   ├── silver_transformation.py
│   ├── silver_data_quality.py
│   ├── gold_input_validation.py
│   ├── gold_aggregation.py
│   └── gold_data_quality.py
│
├── docs/
│   ├── delivery_analytics_architecture.png
│   ├── databricks_job_workflow.png
│   ├── silver_dq_report.png
│   ├── gold_input_validation_report.png
│   └── gold_dq_report.png
│
├── data/
│   ├── dnevno/31 daily csv files
│   ├── kurirske_sluzbe.json
│   ├── zone_dostave.json
│   └── zone_dostave_dodatak.csv
│
└── .gitignore
```

## Execution Environment

The notebooks are designed to run in Databricks.

To reproduce the pipeline:
1. Set up a Databricks workspace with the required compute resources.
2. Upload the daily delivery CSV files and reference datasets to Databricks Volumes.
3. Configure the source paths and catalog/schema names.
4. Create the Bronze, Silver and Gold tables.
5. Import and execute the notebooks in the defined order.
6. Configure a Databricks Job with the corresponding task dependencies.


---

## Project Highlights

This project demonstrates practical experience with:
- Building batch ETL pipelines.
- Incremental file ingestion.
- Data transformation using PySpark and Spark SQL.
- Delta Lake MERGE operations.
- Medallion Architecture implementation.
- Data quality validation and failure handling.
- Referential integrity checks.
- Databricks Jobs and workflow orchestration.
- Creation of analytical data tables.

## Future Improvements

The current implementation focuses on batch data processing and scheduled pipeline execution. Potential future enhancements include:

- **Automated File Ingestion with Auto Loader:** Replace the current file discovery and ingestion approach with Databricks Auto Loader to automatically detect and incrementally process newly arriving files.

- **Streaming Data Processing:** Extend the batch pipeline with Apache Spark Structured Streaming to support near real-time data ingestion and processing.

- **Databricks AI/BI Dashboard:** Develop an interactive dashboard based on Gold tables to visualize daily delivery volume, order value, courier performance, average delivery duration and late delivery percentages across regions.

- **Pipeline Monitoring and Alerting:** Enhance pipeline observability by tracking execution history, ingestion metrics, data quality results and job failures, with automated notifications for critical issues.