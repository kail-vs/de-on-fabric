# Crypto Data Pipeline – Microsoft Fabric (DE Implementation)

## Overview

This repository contains the **Data Engineering (DE) implementation** of the [**Crypto Data Pipeline**](https://github.com/kail-vs/crypto-pipeline) using **Microsoft Fabric**.

The project is a migration and redesign of a previous **Azure-based architecture**, addressing scalability, cost, and operational limitations by consolidating the pipeline into a **Fabric Lakehouse–centric architecture**.

The pipeline follows a **Medallion Architecture** (Bronze, Silver, Gold) and processes crypto market data from raw ingestion to business-ready datasets for analytics and visualization.

---

## Previous Architecture (Azure-Based)

The original implementation was built entirely on Azure services:

* **Data Collection**: Azure Functions
* **Raw Storage**: Azure Blob Storage (`jsonl` files with `gzip` compression)
* **Ingestion & Orchestration**: Azure Data Factory (ADF)
* **Processing Layers**:

  * Bronze
  * Silver
  * Gold
* **Analytics**: Azure Synapse Analytics
* **Visualization**: External Power BI application

### Challenges with the Previous Approach

* Each service was scaled down to the **minimum configuration** to reduce costs
* Performance bottlenecks across ingestion, processing, and querying
* Increased operational complexity due to multiple loosely coupled services
* Additional overhead for file format conversions (`jsonl → parquet`)

---

## New Architecture (Microsoft Fabric-Based)

The new implementation leverages **Microsoft Fabric** to simplify the architecture, improve performance, and reduce operational overhead.

### Key Improvements

* Unified analytics platform (Fabric)
* Native Lakehouse storage and table management
* Optimized file format (`parquet` with `snappy` compression)
* Simplified orchestration and processing workflows

---

## Data Collection

* The **data collection mechanism** from the previous project is reused
* A small modification was made:

  * **Old format**: `jsonl` + `gzip`
  * **New format**: `parquet` + `snappy`
* This change:

  * Eliminates file format conversion in downstream pipelines
  * Improves read performance
  * Provides native compatibility with Fabric pipeline and Spark components

Raw parquet files are still initially stored in **Azure Blob Storage**.

---

## Fabric Lakehouse Design

A **Fabric Lakehouse** is used as the central storage and processing layer.

### Stored Data

* Raw ingested parquet files (file-level storage)
* Bronze, Silver, and Gold processed datasets (Lakehouse tables)

> Initially, the plan was to use Azure Blob Storage as an **external data source** and ingest directly from it. Due to account and permission limitations, this approach was dropped.

---

## Data Ingestion Pipeline

A **Fabric Pipeline** is created in the workspace to ingest data from Azure Blob Storage.

### Pipeline Characteristics

* Uses a **COPY activity**
* Performs **bulk ingestion**
* Copies all parquet files available in the blob container at execution time
* Stores the files in the Fabric Lakehouse

### Future Enhancement

* A **MOVE activity** can be added after COPY to:

  * Relocate ingested files to another container
  * Prevent duplicate ingestion

![Microsoft Fabric Ingestion Pipeline](fabric_pipeline.PNG)

---

## Data Processing Layers (Medallion Architecture)

### Bronze Layer

* Implemented using a **Fabric Notebook**
* Technology: **PySpark**
* Steps:

  * Read raw parquet files into a Spark DataFrame
  * Add metadata columns:

    * Ingestion timestamp
    * Source file name
  * Store the processed data as a **Bronze Lakehouse table**

---

### Silver Layer

* Implemented using a separate Fabric Notebook
* Steps:

  * Data cleaning
  * Data transformation
  * Schema standardization
  * Data enrichment
* Output stored as a **Silver Lakehouse table**

---

### Gold Layer

* Final business-level transformation layer
* Steps:

  * Aggregation
  * Grouping
  * Column renaming
  * Business logic augmentation
* Converts technical data into **analytics-ready datasets**
* Output stored as a **Gold Lakehouse table**

---

## Tech Stack

* **Microsoft Fabric**

  * Lakehouse
  * Pipelines
  * Notebooks
* **Apache Spark (PySpark)**
* **Azure Blob Storage**
* **Parquet + Snappy Compression**

---

## Project Structure (Logical)

```
├── pipelines/
│   └── ingestion_pipeline
├── notebooks/
│   ├── bronze_processing.ipynb
│   ├── silver_processing.ipynb
│   └── gold_processing.ipynb
├── lakehouse/
│   ├── files/
│   └── tables/
└── README.md
```
