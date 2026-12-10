# Air Quality Monitoring Pipeline

An end-to-end automated data engineering and analytics project that collects air quality observations from OpenAQ and precipitation data from Open-Meteo, processes and stores the data using Google Cloud Platform, transforms it using dbt, and delivers interactive insights through Power BI.

The pipeline supports incremental data ingestion, automated orchestration using Apache Airflow, data quality validation, and location-level environmental analysis.

## Project Architecture

```mermaid
flowchart TD
    A["OpenAQ API"] --> C["Python Incremental Extraction"]
    B["Open-Meteo API"] --> D["Python Precipitation Extraction"]

    C --> E["Apache Airflow"]
    D --> E

    E --> F["Google Cloud Storage"]
    F --> G["BigQuery Raw Tables"]

    G --> H["dbt Staging Models"]
    H --> I["dbt Mart Models"]

    I --> J["Power BI Dashboard"]

    H --> K["Data Quality Checks"]
    I --> K
```

## Technology Stack

| Category | Technologies |
|---|---|
| Programming | Python, SQL |
| Data Sources | OpenAQ API, Open-Meteo API |
| Data Processing | Pandas, Python Requests |
| Orchestration | Apache Airflow, Docker |
| Cloud Storage | Google Cloud Storage |
| Data Warehouse | Google BigQuery |
| Data Transformation | dbt Core |
| Data Visualization | Power BI |
| Version Control | Git, GitHub |

## Pipeline Workflow

The pipeline automates the extraction, ingestion, transformation, and validation of environmental data.

### 1. Data Extraction

- Extracts daily and hourly air quality observations from the OpenAQ API.
- Retrieves precipitation data from the Open-Meteo API using ERA5 historical weather data.
- Uses incremental extraction logic to retrieve newly available records.
- Maintains separate extraction processes for air quality and precipitation data.

### 2. Workflow Orchestration using Apache Airflow

The pipeline is orchestrated using Apache Airflow running in a local Docker environment.

**DAG:** `air_quality_incremental_pipeline`

**Schedule:** Daily at 1:00 PM IST

The DAG consists of the following tasks:

1. `extract_openaq_incremental` – Extracts daily and hourly air quality data.
2. `extract_precipitation_incremental` – Extracts precipitation data.
3. `load_openaq_days` – Loads daily OpenAQ records.
4. `load_openaq_hours` – Loads hourly OpenAQ records.
5. `load_precipitation` – Loads precipitation records.
6. `dbt_run` – Executes dbt transformations.
7. `dbt_test` – Executes dbt data quality tests.

OpenAQ and precipitation extraction run independently. Their corresponding loading tasks execute after extraction, and all three loading tasks must complete before dbt transformations begin.

### 3. Cloud Storage

Google Cloud Storage is used as the cloud storage layer for extracted data before ingestion into BigQuery.

**Bucket:** `air-quality-monitoring-raw-data`

### 4. Data Warehouse – BigQuery

Google BigQuery acts as the central data warehouse.

**GCP Project:** `air-quality-monitoring-513017`

**Dataset:** `air_quality`

Extracted air quality and precipitation data are loaded into BigQuery, where they are prepared for downstream transformations.

### 5. Data Transformation using dbt

dbt Core is used to clean, validate, and transform raw data into analytical models.

**dbt Project:** `air_quality_dbt`

The project contains 15 models, organized into two layers.

**Staging Models (7)**

| Model | Description |
|---|---|
| `stg_locations` | Prepares location information |
| `stg_location_grid_cells` | Prepares location-to-grid mappings |
| `stg_location_precip_daily` | Prepares daily location precipitation data |
| `stg_openaq_days` | Prepares daily air quality observations |
| `stg_openaq_hours` | Prepares hourly air quality observations |
| `stg_openmeteo_precip_daily` | Prepares daily precipitation observations |
| `stg_sensors` | Prepares sensor information |

**Mart Models (8)**

| Model | Description |
|---|---|
| `dim_date` | Date dimension |
| `dim_locations` | Location dimension |
| `dim_sensors` | Sensor dimension |
| `fct_air_quality_daily` | Daily air quality fact table |
| `fct_air_quality_hourly` | Hourly air quality fact table |
| `fct_air_quality_hourly_90d` | Recent 90-day hourly air quality data |
| `fct_data_quality` | Consolidated data quality metrics |
| `fct_location_daily` | Location-level daily air quality and precipitation analysis |

**Data Quality**

The dbt transformation layer includes checks and logic for:

- Duplicate and structural validation.
- Daily and hourly data completeness.
- Physically implausible measurement detection.
- Parameter-specific plausible value ranges using a CSV seed.
- Missing and invalid observations.
- Location-level precipitation data validation.
- Referential and relationship validation across analytical models.

Implausible measurements are flagged with quality indicators and reasons instead of being silently treated as valid observations.

The 90-day hourly fact table is used by Power BI to keep dashboard analysis manageable.

## Power BI Dashboard

The interactive dashboard contains four analytical pages.

### 1. Overview
- Overall air quality monitoring summary.
- Location and city-level comparisons.
- Geographic distribution of monitoring locations.
- Monthly air quality trends.

![Air Quality Overview](docs/images/air_quality_overview.png)

### 2. Patterns
- Monthly pollution patterns.
- Hourly pollution variations.
- Comparison of pollution levels across locations.
- Identification of high-pollution periods.

![Pollution Patterns](docs/images/pollution_pattern.png)

### 3. Drivers
- Relationship between precipitation and particulate matter.
- Wind-related pollution patterns.
- Gas parameter analysis.
- PM2.5 and PM10 comparison.

![Environmental Drivers](docs/images/drivers.png)

### 4. Data Trust
- Data completeness and availability.
- Measurement quality monitoring.
- Implausible observation tracking.
- Data limitations and monitoring reliability.

![Data Trust](docs/images/data_trust.png)

The dashboard includes a PM2.5/PM10 selector and uses data validity rules to ensure that analytical comparisons are based on sufficiently complete observations.

**Dashboard File:** `Power BI/Air_Quality_Monitoring_Dashboard.pbix`

## Repository Structure

```text
air-quality-pipeline/
│
├── airflow/
│   └── dags/
│       └── air_quality_dag.py
│
├── config/
│   ├── grid_cells.csv
│   ├── locations.csv
│   ├── location_grid_cells.csv
│   ├── pollution_sensors.csv
│   └── weather_sensors.csv
│
├── dbt/
│   └── air_quality_dbt/
│       ├── analyses/
│       ├── macros/
│       ├── models/
│       │   ├── staging/
│       │   └── marts/
│       ├── seeds/
│       ├── snapshots/
│       ├── tests/
│       ├── dbt_project.yml
│       └── README.md
│├── docs/
│   └── images/
│       ├── air_quality_overview.png
│       ├── pollution_pattern.png
│       ├── drivers.png
│       └── data_trust.png
├── data/
│
├── notebooks/
│
├── Power BI/
│   └── Air_Quality_Monitoring_Dashboard.pbix
│
├── src/
│   ├── build_config.py
│   ├── build_grid_cells.py
│   ├── config.py
│   ├── create_raw_tables.py
│   ├── extract_openaq_days.py
│   ├── extract_openaq_hours.py
│   ├── extract_openaq_incremental.py
│   ├── extract_precip.py
│   ├── extract_precip_incremental.py
│   ├── gcp_setup.py
│   ├── load_config_tables.py
│   ├── load_incremental_to_bigquery.py
│   ├── load_to_bigquery.py
│   ├── openaq_client.py
│   └── schemas.py
│
├── tests/
│   └── test_create_raw_tables.py
│
├── .env.example
├── .gitignore
└── README.md
```

## Project Highlights

- Integrated two external APIs for air quality and precipitation data.
- Implemented incremental data extraction and ingestion.
- Automated pipeline execution using Apache Airflow.
- Used Google Cloud Storage and BigQuery for cloud-based data management.
- Built a modular dbt transformation architecture with 15 models.
- Implemented data quality checks and physically implausible measurement detection.
- Integrated air quality and precipitation data for location-level analysis.
- Developed a four-page interactive Power BI dashboard.

## Future Enhancements

- Expand automated monitoring and failure alerting.
- Improve pipeline observability and execution monitoring.
- Extend environmental analysis with additional weather parameters.
- Optimize cloud storage and BigQuery processing costs.

## Security

- Credentials and sensitive configuration files are excluded using `.gitignore`.
- Environment variables are managed through `.env`.
- `.env.example` provides a template without exposing actual credentials.
- Service account keys and other secret files are not included in the repository.

## Author

**Pratiksha Tidke**

GitHub: [PratikshaTidke](https://github.com/PratikshaTidke)