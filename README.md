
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
| AWS S3 | Source file storage and archival |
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
    B --> C[File and Structural Validation]
    C --> D[Landing - RAW Tables]
    D --> E[Business Data Quality Validation]
    E --> F[Staging Views]
    F --> G[ODS - SCD Type 2 Snapshots]
    G --> H[MARTS - Dimensions and Facts]
    H --> I[Tableau Dashboard]
    J[Configuration Tables] -.-> C
    J -.-> E
    C -.-> K[Audit and Rejected Records]
    E -.-> K
    D -.-> L[File Archival Workflow]
```

The architecture separates ingestion, validation,
transformation, historical tracking and reporting to improve
maintainability and troubleshooting.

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

Source files are stored in AWS S3 and accessed through a
Snowflake external stage using a storage integration.

The ingestion framework supports:

- Metadata-driven source configuration.
- Source-specific filename validation.
- CSV and JSON file processing.
- File identification and ingestion tracking.
- Structural validation before business validation.
- Source-to-target reconciliation.
- Duplicate file processing controls.
- File archival tracking.
- Configurable rejection thresholds.

Raw source values are retained in the landing layer before
business transformations and data type conversions.

JSON charging station records are stored using Snowflake's
VARIANT data type.

The current assessment supports on-demand execution.
Scheduled daily execution is a proposed production extension.

## 6. Configuration Framework

The CONFIG schema contains three configuration tables.

| Table | Responsibility |
|---|---|
| INGESTION_CONFIG | Source settings, file formats and rejection thresholds |
| FILE_MANIFEST | Expected record counts and reconciliation metrics |
| DQ_RULE_CONFIG | Configurable data quality rules and severity |

This approach separates configuration from processing logic
and reduces the need for hardcoded source-specific settings.

## 7. Data Quality Framework

Data quality validation is separated into two stages.

### Structural Validation

A custom Python UDF, EV_CSV_LINE_V1, inspects CSV records
and returns structured validation information.

Validation includes:

- Invalid record boundaries.
- Malformed quotation marks.
- Ambiguous escape characters.
- CSV syntax errors.
- Observed column counts.
- Header information for column validation.

### Business Validation

Business data quality checks include:

- Expected record count reconciliation.
- Required and unique identifiers.
- Valid vehicle registration years.
- Allowed motive power categories.
- Plug-in vehicle count reconciliation.
- Missing charging station operational dates.

### Rejection Policy

| Source | Maximum Rejection | Partial Load |
|---|---:|---|
| Vehicles | 5% | Allowed |
| Charging stations | 0% | Not allowed |
| Territorial authorities | 0% | Not allowed |

The framework distinguishes critical failures, individual
record rejections, warnings and reconciliation gaps.

Valid vehicle records can proceed when the configured
rejection threshold is satisfied and no blocking rule fails.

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

Notification and resolution tracking fields provide a
foundation for further operational automation.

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

Maintains current and historical source records using
dbt snapshots and Slowly Changing Dimension Type 2.

- ODS_VEHICLES
- ODS_CHARGING_STATIONS
- ODS_TERRITORIAL_AUTHORITY

Historical tracking uses dbt validity timestamps to
distinguish current records from previous versions.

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

Configure the Snowflake connection and appropriate
execution role in the dbt environment.

Upload the source files to the configured S3 location.

Validate the dbt project:

```bash
dbt debug
dbt parse
```

Execute the configured ingestion workflow before building
downstream models and snapshots.

```bash
dbt build
```

The ingestion workflow must be executed using the relevant
project ingestion entry point. A standard dbt build alone
should not be assumed to perform every ingestion or
archival operation.

Run the validation queries after pipeline execution.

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
- Source file arrival monitoring and SLA management.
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
