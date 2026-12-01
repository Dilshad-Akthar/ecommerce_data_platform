# E-Commerce Data Engineering Platform

An enterprise-style data engineering platform built using **Azure Databricks, Apache Spark, Delta Lake, Python, and Databricks Asset Bundles**.

The project simulates a production-oriented e-commerce data platform for the Indian market, with independently owned data engineering workloads and a Medallion architecture.

## 1. Project Overview

The platform ingests and processes e-commerce product catalogue data through a structured Bronze, Silver, and Gold architecture.

The primary objectives are:

- Build reusable and maintainable data engineering components.
- Implement configuration-driven ingestion.
- Process data using Apache Spark and Delta Lake.
- Apply data quality validation and quarantine invalid records.
- Implement batch-level audit logging.
- Support incremental processing and idempotent writes.
- Deploy and execute workloads using Databricks Asset Bundles.
- Follow production-oriented engineering practices.

**Target market:** India  
**Source data:** Kaggle shopping product catalogue dataset by anvitkumar  
**Currency:** INR

The source dataset represents product catalogue information, not customer orders or transactions.

## 2. Technology Stack

| Technology | Purpose |
|---|---|
| Azure Databricks | Data engineering platform |
| Apache Spark / PySpark | Distributed data processing |
| Delta Lake | Reliable data storage and MERGE operations |
| Python | Reusable pipeline implementation |
| Databricks Auto Loader | Incremental file ingestion |
| Databricks Asset Bundles | Deployment and workload management |
| GitHub | Source control and version management |
| SQL | Data validation and analytics |

## 3. Architecture

The platform follows the Medallion architecture.

```text
             Kaggle Product Catalogue Dataset
                           |
                           v
                  Source Data Volume
                           |
                           v
                 BRONZE - Raw Layer
                  Auto Loader Ingestion
                           |
                           v
                 SILVER - Cleansed Layer
               Transformations and Validation
                           |
                  +--------+--------+
                  |                 |
                  v                 v
             Valid Records     Invalid Records
                  |                 |
                  v                 v
             GOLD Layer       Quarantine Table
                  |
                  v
          Analytics-Ready Data
```

### Bronze Layer

Purpose: Preserve ingested source data with minimal transformation.

Implementation:

- Incremental ingestion using Databricks Auto Loader.
- Explicit source schema.
- CSV source configuration.
- Delta Lake storage.
- Checkpoint and schema tracking.
- Batch and file-level ingestion metadata.

Target table:

`ecommerce.bronze.product_catalogue_raw`

### Silver Layer

Purpose: Transform, standardize, deduplicate, and validate source data.

Implementation:

- Reusable PySpark transformation logic.
- Required-field validation.
- Price and rating validation.
- Duplicate product handling.
- Conflicting duplicate detection.
- Quality status and rejection reasons.
- Invalid record quarantine.
- Idempotent Delta MERGE operations.

Target table:

`ecommerce.silver.product_catalogue`

### Gold Layer

Purpose: Provide analytics-ready product catalogue data.

Implementation:

- Reads validated Silver data.
- Processes records associated with the current batch.
- Uses Delta MERGE for idempotent product updates.
- Removes previously published products when they become invalid in a subsequent batch.

Target table:

`ecommerce.gold.product_catalogue`

## 4. Data Quality Framework

The Silver pipeline validates product catalogue records before publishing them to Gold.

### Validation rules

- Product ID must not be null.
- Product title must not be empty.
- Final price must be present and non-negative.
- Currency must be present.
- Category must be present.
- Rating must be within the valid range of 0–5.

Invalid records receive:

- `quality_status = INVALID`
- `quality_reason` containing the applicable rejection reasons.

Valid records receive:

- `quality_status = VALID`

Invalid records are stored separately for investigation.

Quarantine table:

`ecommerce.audit.product_catalogue_quarantine`

## 5. Audit Framework

The platform maintains batch-level pipeline execution metrics.

Audit table:

`ecommerce.audit.pipeline_batch_audit`

Tracked information includes:

- Batch ID
- Processing layer
- Source table
- Target table
- Input record count
- Valid record count
- Invalid record count
- Processed record count
- Audit recording timestamp

Audit records use Delta MERGE based on:

`batch_id + layer`

This prevents repeated executions of the same batch and layer from creating duplicate audit entries.

## 6. Repository Structure

The repository is organized to support independently owned data engineering workloads.

```text
ecommerce_data_platform/
│
├── ingestion/
│   ├── databricks.yml
│   ├── resources/
│   ├── notebooks/
│   │   ├── bronze/
│   │   ├── silver/
│   │   └── gold/
│   │
│   ├── src/
│   │   └── ecommerce_ingestion/
│   │
│   └── tests/
│
├── streaming/
│   └── (planned)
│
├── cdc/
│   └── (planned)
│
├── analytics/
│   └── (planned)
│
├── shared/
│   └── (shared components and standards)
│
└── README.md
```

The four workload areas represent the intended team ownership model:

| Team | Responsibility | Bundle |
|---|---|---|
| Team 1 | API and batch ingestion | `ecommerce_ingestion_bundle` |
| Team 2 | Real-time event streaming | `ecommerce_streaming_bundle` |
| Team 3 | OLTP and CDC ingestion | `ecommerce_cdc_bundle` |
| Team 4 | Transformations and analytics | `ecommerce_analytics_bundle` |

The ingestion workload is the implemented component. The remaining workloads represent planned project expansion.

## 7. Deployment and Execution

The ingestion workload uses Databricks Asset Bundles for deployment.

The intended deployment targets are:

- DEV
- STAGING
- PROD

### Execution workflow

1. Maintain source code in the Git-backed Databricks workspace.
2. Commit and push changes to GitHub.
3. Deploy the ingestion Bundle to the selected target.
4. Execute the Databricks workflow.
5. Monitor job execution and audit metrics.
6. Validate Bronze, Silver, and Gold outputs.

Bundle name:

`ecommerce_ingestion_bundle`

## 8. Validation Results

The implemented pipeline has been successfully executed and validated.

### Layer validation

| Layer | Total Records | Unique Products |
|---|---:|---:|
| Bronze | 1,000 | 1,000 |
| Silver | 1,000 | 1,000 |
| Gold | 1,000 | 1,000 |

### Data quality validation

| Check | Result |
|---|---:|
| Quarantined records | 1 |
| Invalid Silver records | 1 |
| Gold records with null product IDs | 0 |

The quarantined record was intentionally introduced to test validation and quarantine behavior.

### Audit validation

- Bronze audit writes verified.
- Silver audit writes verified.
- Gold audit writes verified.
- Duplicate audit records eliminated.
- Repeated Silver execution verified to maintain a single audit record per batch and layer.

### Pipeline execution

The end-to-end Databricks job completed successfully.

## 9. Engineering Principles

The project emphasizes the following practices:

- Modular and reusable Python components.
- Configuration-driven ingestion.
- Explicit schema management.
- Separation of ingestion, transformation, and orchestration.
- Delta Lake MERGE for idempotent processing.
- Structured data quality validation.
- Invalid-record quarantine.
- Batch-level observability and audit logging.
- Git-based source control.
- Environment-aware deployment through Databricks Asset Bundles.

## 10. Future Enhancements

The following capabilities are planned and are not yet represented as completed implementations:

- Real-time ingestion using Azure Event Hubs.
- OLTP change data capture (CDC).
- Advanced incremental processing and recovery.
- Gold-layer analytical models and business metrics.
- Cross-Bundle orchestration and dependencies.
- CI/CD automation using GitHub Actions.
- Automated deployment across DEV, STAGING, and PROD.
- Expanded automated testing and monitoring.
- Centralized governance and access controls.

## 11. Project Status

**Current implementation:** E-commerce product catalogue ingestion and Medallion processing.

**Completed:** Bronze ingestion, Silver transformations, Gold processing, data quality validation, quarantine handling, audit logging, idempotency checks, and successful end-to-end execution.

**Next development phase:** Real-time streaming, CDC, analytics, and CI/CD.

---

**Project:** E-Commerce Data Engineering Platform  
**Cloud platform:** Azure Databricks  
**Architecture:** Medallion (Bronze / Silver / Gold)  
**Repository:** ecommerce_data_platform
