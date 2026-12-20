# New Zealand EV & Charging Infrastructure Analysis

## 1. Project Overview

This project implements an end-to-end data engineering and
analytics solution to evaluate electric vehicle adoption and
charging infrastructure across New Zealand.

The primary business objectives are:

- Assess whether existing charging infrastructure is sufficient.
- Understand whether infrastructure growth is keeping pace
  with electric vehicle adoption.
- Identify regions with potential charging infrastructure gaps.
- Build a reusable, auditable and scalable data pipeline.

## 2. Technology Stack

| Technology | Purpose |
|---|---|
| AWS S3 | Source file storage |
| Snowflake | Cloud data warehouse and data processing |
| dbt | Data transformation, snapshots and testing |
| Python UDF | Custom CSV structural validation |
| SQL | Ingestion, validation and analytical modelling |
| Tableau | Interactive dashboard and business insights |
| GitHub | Version control and documentation |

## 3. Solution Architecture

```mermaid
flowchart TD
    A[AWS S3 - Source Files] --> B[Snowflake External Stage]
    B --> C[File Registration and Structural Validation]
    C --> D[Landing - RAW Tables]
    D --> E[Business Data Quality Validation]
    E --> F[ODS - SCD Type 2 and Incremental Models]
    F --> G[Staging Views]
    G --> H[MARTS - Dimensions and Facts]
    H --> I[Tableau Dashboard]
    J[Configuration and Manifest] -.-> C
    J -.-> E
    C -.-> K[Audit and Rejected Records]
    E -.-> K
    F -.-> K
```

The architecture separates ingestion, validation, historical tracking,
transformation and reporting to improve maintainability and troubleshooting.
The diagram represents logical processing stages.

## 4. Source Datasets

| Dataset | Format | Source Records |
|---|---|---:|
| Vehicle registrations | CSV | 549,665 |
| Charging stations | JSON | 634 |
| Territorial authorities | CSV | 68 |

The vehicle dataset includes electric vehicles, plug-in
petrol hybrids and conventional petrol hybrids.

The territorial authority dataset provides geographical
reference information for regional analysis.

## 5. Data Ingestion Framework

Source files are stored in AWS S3 and accessed through a Snowflake external
stage using a storage integration. The custom dbt `copy_into` materialization
loads existing LANDING tables rather than recreating them.

The ingestion framework supports:

- Metadata-driven source configuration and filename validation.
- CSV and JSON processing using Snowflake COPY INTO.
- Automatic file registration through `ev_register_files`.
- File version identification using source name, filename and `METADATA$FILE_CONTENT_KEY`.
- Vehicle CSV structural validation before COPY INTO.
- Source-to-target reconciliation and duplicate processing controls.
- Recovery checks for loaded but unprocessed deliveries.
- Configurable rejection thresholds.

The manifest is automatically populated from staged file profiling, including
row counts, distinct identifiers, plug-in counts where applicable, and the
snapshot date extracted from the filename. This is a technical reconciliation
baseline, not independent proof of source-system completeness.

Raw values and ingestion metadata are retained in LANDING before business
transformations. Charging station JSON is stored as Snowflake VARIANT.
The materialization processes one new delivery per source at a time and
replaces landing contents for a new delivery. Completed file versions are skipped.
COPY uses `PURGE=FALSE`; automated physical S3 archival is not implemented in
the reviewed ingestion workflow.

The assessment supports on-demand execution. Scheduled daily execution is a
proposed production extension.

## 6. Configuration Framework

| Table | Responsibility |
|---|---|
| INGESTION_CONFIG | Source settings, file formats, delivery schedules and rejection policies |
| FILE_MANIFEST | File versions, snapshot dates and source profiling metrics |
| DQ_RULE_CONFIG | Intended business rule definitions and severity metadata |

Ingestion settings and rejection policies are read dynamically. Individual
business validation rules are currently implemented in reusable macros;
DQ_RULE_CONFIG is not yet a dynamically executed rule engine.

## 7. Data Quality Framework

### Structural Validation

For vehicle CSV files, `ev_csv_guard` uses the Python UDF `EV_CSV_LINE_V1`
to inspect source records before COPY INTO. It checks the ordered 40-column
contract, header, record boundaries, quoting, escape characters, field counts,
file identity and agreement with the native Snowflake parser.

Unsafe structural conditions block ingestion. Identifiable row-level alignment
issues can be recorded as rejects when the configured policy permits them.

### Business Validation

The `ev_quality` macro validates loaded deliveries and records approval decisions.
Implemented checks include:

- File identity, record count and row-number reconciliation.
- Missing and duplicate business identifiers (record rejections).
- Vehicle registration year format (four-digit numeric value).
- Invalid territorial authority geography using TRY_TO_GEOGRAPHY.
- Missing charging station operational dates (warnings).
- Combined structural and business rejection counts.

Plug-in counts are measured and recorded for reconciliation. Allowed motive
power categories, registration year range and independent plug-in count
mismatch enforcement are not implemented as rejection/blocking rules in the
reviewed quality macro.

### Rejection Policy

| Source | Maximum Rejection | Partial Load |
|---|---:|---|
| Vehicles | 5% | Allowed |
| Charging stations | 0% | Not allowed |
| Territorial authorities | 0% | Not allowed |

The quality decision is PASSED, PARTIAL_SUCCESS or BLOCKED. A batch is blocked
if critical reconciliation fails, no valid records remain or the rejection
policy is exceeded. Approved vehicle records can proceed within the configured
threshold. Quality audit writes are reconciled within a Snowflake transaction;
structural rejects recorded before COPY are outside that transaction.

## 8. Audit and Monitoring

The AUDIT schema contains three audit tables.

| Table | Responsibility |
|---|---|
| INGESTION_AUDIT | File ingestion attempts and processing status |
| FILE_QUALITY_AUDIT | File-level validation and reconciliation results |
| REJECTED_RECORDS | Record-level failures and resolution tracking |

Audit information includes file identifiers, execution
timestamps, expected and observed counts, rejection reasons
and processing status.

Rejected records can be investigated using source filenames,
row numbers, error categories and resolution information.

The `ev_check_expected_deliveries` macro checks active DAILY feeds after their
configured Pacific/Auckland deadline, logs missing deliveries and fails the
monitoring operation if any are missing. Sequential reruns avoid duplicate
missing-file entries for the same source and delivery date. The missing-file
correction has not yet been runtime-tested.

Notification and resolution tracking fields provide a foundation for further
operational automation. Actual email delivery and scheduled monitoring are
future enhancements.

## 9. Data Warehouse Modelling

### Landing Layer

Preserves raw source records and ingestion metadata.

- RAW_VEHICLES
- RAW_CHARGING_STATIONS
- RAW_TERRITORIAL_AUTHORITY

### Staging Layer

Provides data cleansing, standardisation, type conversion
and preparation for downstream processing.

- STG_VEHICLES
- STG_CHARGING_STATIONS
- STG_TERRITORIAL_AUTHORITY

### Operational Data Store (ODS)

| Table | Processing strategy | Business key | Change detection |
|---|---|---|---|
| ODS_VEHICLES | SCD Type 2 snapshot | ENTITY_ID | 39 business attributes |
| ODS_CHARGING_STATIONS | SCD Type 2 snapshot | ENTITY_ID | JSON PAYLOAD |
| ODS_TERRITORIAL_AUTHORITY | Incremental delete+insert (SCD Type 1-like) | TA2026_V1_00 | Incoming matching keys |

The two snapshots use dbt's check strategy and validity timestamps to distinguish
current records from historical versions. Hard delete invalidation is disabled.
Territorial authority maintains the latest received values for matching keys;
it does not maintain snapshot history or automatically remove absent keys.

The reusable `ev_history_input` macro selects approved, unprocessed deliveries,
excludes rejected records and reconciles input counts and unique entity IDs
before snapshot processing. Completion post-hooks update ODS_PROCESSED_AT
in the ingestion audit. Additional post-write ODS reconciliation is a future
improvement.

### Analytical Marts

The MARTS schema contains dimensions and fact tables
optimised for analytical reporting.

#### Dimensions

- DIM_VEHICLE
- DIM_CHARGING_STATION
- DIM_TERRITORIAL_AUTHORITY
- DIM_DATE

#### Facts

| Fact Table | Purpose |
|---|---|
| FACT_VEHICLE_REGISTRATION | Vehicle-level registration analysis |
| FACT_CHARGING_INFRASTRUCTURE | Charging station analysis |
| FACT_REGIONAL_EV_SUMMARY | Regional adoption and infrastructure metrics |
| FACT_ANNUAL_EV_SUMMARY | Historical adoption and infrastructure trends |
| FACT_NATIONAL_EV_SUMMARY | National dashboard KPIs |

## 10. Security and Access Management

Role-based access control separates administrative,
transformation and reporting responsibilities.

| Role | Responsibility |
|---|---|
| ACCOUNTADMIN | Initial environment and security configuration |
| EV_DBT_DEV | Pipeline execution and transformation |
| EV_TABLEAU_READONLY | Read-only access to analytical marts |

Snowflake storage integration provides controlled access
to AWS S3 without embedding AWS access keys in SQL scripts.

Environment-specific settings must be configured separately
during deployment.

## 11. Repository Structure

```text
nz-ev-analytics/
├── analyses/
├── macros/
├── models/
├── seeds/
├── snapshots/
├── snowflake/
├── tableau/
├── tests/
├── .gitignore
├── dbt_project.yml
└── README.md
```

## 12. Deployment and Execution

### Prerequisites

- AWS account and S3 bucket.
- Source datasets.
- Snowflake account.
- dbt environment connected to Snowflake.
- Tableau Desktop for dashboard access.

### Snowflake Setup

The snowflake directory contains numbered deployment
and validation scripts.

| Script | Purpose |
|---|---|
| 01_environment_setup.sql | Database, warehouse and schemas |
| 02_rbac_setup.sql | Roles and access permissions |
| 03_storage_integration.sql | AWS S3 storage integration |
| 04_external_stage_and_file_formats.sql | External stage and file formats |
| 05_landing_tables.sql | Raw landing tables |
| 06_configuration_tables.sql | Configuration tables |
| 07_audit_tables.sql | Audit and rejection tables |
| 08_csv_parsing_function.sql | Custom CSV validation function |
| 09_configuration_seed_data.sql | Initial configuration records |
| 10_validation_queries.sql | End-to-end verification |

Review environment-specific placeholders before executing
the deployment scripts.

Configure the AWS IAM role and trust relationship using
the Snowflake storage integration details before attempting
external stage access.

Execute setup scripts 01 through 09 in dependency order.

The scripts are deployment templates reconstructed from
the assessment environment. A complete clean-environment
deployment has not yet been independently validated.

### dbt Execution

Configure the Snowflake connection with database `NZ_EV_ANALYTICS_DEV`,
warehouse `EV_WH_DEV`, role `EV_DBT_DEV` and target schema `LANDING`.
Upload the source files to the configured S3 `sources/` location.

Validate the connection and project:

```bash
dbt debug
dbt parse
```

Optional delivery monitoring (for configured DAILY feeds):

```bash
dbt run-operation ev_check_expected_deliveries
```

Execute the pipeline in separate steps so a failed quality operation prevents
subsequent processing:

```bash
# Discover and register files, validate CSV structure and load LANDING
dbt run --select path:models/landing

# Approve loaded deliveries
dbt run-operation ev_quality

# Historical ODS processing
dbt snapshot

# Incremental reference data
dbt run --select ods_territorial_authority

# Staging and analytical marts
dbt run --select path:models/staging
dbt run --select path:models/marts

# Data validation
dbt test
```

Stop on any failed command. Do not use full refresh for ingestion or historical
processing. File registration and CSV validation are invoked by the ingestion
materialization; they do not require separate manual commands. A standard
`dbt build` alone does not invoke the standalone quality operation.

The commands above are a code-reviewed proposed execution sequence; the final
staging/marts dependencies and clean-environment execution have not yet been
independently verified. Run `10_validation_queries.sql` after pipeline execution.

### Tableau

Open the workbook provided in the tableau directory.

Configure the Snowflake connection if required and use
the analytical MARTS schema as the reporting layer.

## 13. Data Validation Results

The following counts represent the final assessment
dataset after validation and cleanup.

| Table | Records |
|---|---:|
| RAW_VEHICLES | 549,665 |
| ODS_VEHICLES | 549,661 |
| ODS_CHARGING_STATIONS | 634 |
| ODS_TERRITORIAL_AUTHORITY | 68 |
| DIM_TERRITORIAL_AUTHORITY | 67 |
| FACT_VEHICLE_REGISTRATION | 549,661 |
| FACT_CHARGING_INFRASTRUCTURE | 634 |
| FACT_REGIONAL_EV_SUMMARY | 67 |
| FACT_ANNUAL_EV_SUMMARY | 12 |
| FACT_NATIONAL_EV_SUMMARY | 1 |

These are assessment baseline counts and will change
when new source datasets are processed.

## 14. Tableau Dashboard

The dashboard presents national, regional and historical
electric vehicle adoption and charging infrastructure metrics.

### National KPIs

| Metric | Value |
|---|---:|
| Total hybrid and electric vehicles | 549,661 |
| Battery electric vehicles | 101,721 |
| Plug-in hybrid vehicles | 47,141 |
| Conventional hybrid vehicles | 400,799 |
| Total plug-in vehicles | 148,862 |
| Recorded charging stations | 634 |
| Plug-in vehicles per station | 234.8 |

Plug-in vehicles include battery electric vehicles and
plug-in hybrids. Conventional hybrids are excluded from
charging infrastructure demand calculations.

### Key Business Insights

#### Is charging infrastructure sufficient?

There are approximately 235 plug-in vehicles per recorded
charging station, indicating potential infrastructure pressure.

#### Is infrastructure keeping pace with EV adoption?

The historical vehicles-per-station ratio increased from
approximately 113 in 2020 to 253 in 2025.

This suggests that recorded charging infrastructure growth
has not kept pace with vehicle adoption.

#### Are charging stations in the right places?

Palmerston North, Auckland and Dunedin show the highest
displayed infrastructure pressure and should be prioritised
for further assessment.

## 15. Data Limitations

- 91 charging stations have missing operational dates.
- One charging station has a future operational date.
- These 92 stations are excluded from historical analysis.
- National station totals include all 634 recorded stations.
- Historical analysis therefore uses a different station
  denominator from the national dashboard KPI.
- Station counts do not represent individual charger capacity.
- Charger utilisation, charging speed, accessibility and
  geographical coverage are required to assess actual
  infrastructure sufficiency.
- Vehicles per station is an indicative pressure metric,
  not a definitive infrastructure adequacy benchmark.
- Historical registration trends are based on the supplied
  vehicle dataset and its registration year information.

## 16. Future Improvements

For a production implementation, the following enhancements
are recommended:

- Automated daily scheduling and orchestration.
- Schedule and runtime-test the existing source arrival and SLA monitoring macro.
- Automate physical S3 archival after successful processing.
- Execute business rules dynamically from DQ_RULE_CONFIG.
- Obtain independent source-system control totals and checksums.
- Validate new files before replacing landing contents.
- Add post-write ODS reconciliation and stronger concurrency controls.
- Automated failure notifications and retry mechanisms.
- Enhanced rejected-record reprocessing.
- CI/CD deployment across DEV, TEST and PROD.
- Additional automated data quality and regression tests.
- Performance and warehouse cost optimisation.
- Centralised operational monitoring.
- Secure environment-specific configuration management.
- Charger capacity and utilisation analysis.
- Geospatial analysis of infrastructure accessibility.

## 17. Conclusion

The solution demonstrates an end-to-end data engineering
workflow covering cloud storage, ingestion, data quality,
historical tracking, analytical modelling and visualisation.

The resulting dashboard provides an evidence-based view
of electric vehicle adoption and potential charging
infrastructure pressure across New Zealand.
