# Real-Time Crime Data Analysis

## 1. Project Overview

A Big Data pipeline for processing and analyzing Los Angeles crime records using Apache Kafka, Apache NiFi, Apache Spark Structured Streaming, and PostgreSQL.

The project processes a dataset containing 20,000 crime records from Los Angeles.

## 2. Technologies

- Apache Kafka 4.1.2
- Apache NiFi 2.7.2
- Apache Spark 4.0.1
- PostgreSQL 17
- Docker Compose
- Python 3.12

## 3. Project Pipeline

CSV Dataset
  -> Kafka topic: crime_events
  -> NiFi (cleaning and transformation)
  -> Kafka topic: crime_clean
  -> Spark Structured Streaming
  -> PostgreSQL
  -> SQL Analysis and KPIs

## 4. Project Structure

- data/: Original dataset and cleaned JSONL sample
- producer/: Python Kafka producer and Dockerfile
- nifi/: Exported NiFi flow
- jobs/: Spark processing jobs and schemas
- sql/: Database schema, loading, analysis, KPI, and testing scripts
- spark/: Spark test file
- member6/: Database documentation and report
- docker-compose.yml: Docker services configuration
- .env: Environment variables and credentials

## 5. Requirements

- Docker Desktop with WSL2/Linux containers
- At least 8 GB RAM recommended
- Ports 9092, 8443, 7077, 8080, 8081, and 5432 available

## 6. Setup and Start Services

1. Extract the project folder.
2. Make sure the .env file exists in the project root.
3. Open PowerShell in the project folder.
4. Start the infrastructure:

   docker compose up -d kafka nifi postgres spark-master spark-worker

5. Open the services:
   - NiFi: https://localhost:8443/nifi
   - Spark Master UI: http://localhost:8080
   - Spark Worker UI: http://localhost:8081

6. Import the exported NiFi flow from:

   nifi/NiFi_Flow (1).json

7. Configure and enable the NiFi controller services, then start the processors.

8. Confirm that the flow consumes from crime_events, cleans the records, and publishes them to crime_clean.

## 7. Run the Data Producer

After the NiFi flow is ready, run:

   docker compose run --rm producer

The producer reads data/Crime_Data_20000.csv and publishes records to Kafka topic crime_events.

## 8. Prepare Spark (one time)

The custom Spark image already includes psycopg2-binary, which is required by the Spark job to write aggregation results to PostgreSQL. No manual installation is required.

## 9. Run Spark Streaming

After NiFi has processed and published the cleaned records, run:

   docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --conf spark.jars.ivy=/tmp/spark-ivy --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 /opt/spark/jobs/crime_windows.py

The Spark job reads from crime_clean and writes window aggregation results to PostgreSQL.

The job uses availableNow mode. It processes the records available when it starts, then stops.

Wait until NiFi has finished processing the available messages before starting Spark.

## 10. PostgreSQL Database

Database: bigdata
Username: bigdata
Password: Set in the root .env file.

### 10.1 Create Streaming Aggregation Tables

Run:

   Get-Content .\sql\01_create_tables.sql -Raw | docker exec -i postgres psql -U bigdata -d bigdata

This creates:
- crime_by_type_window
- crime_by_area_window
- crime_by_hour_window

### 10.2 Create the Normalized Database Schema

Run:

   Get-Content .\sql\03_crimes_schema.sql -Raw | docker exec -i postgres psql -U bigdata -d bigdata

The normalized database contains:

- stg_crimes: Staging table for the original CSV data.
- dim_area: Crime area information.
- dim_crime_type: Crime descriptions and categories.
- dim_premise: Premise/location descriptions.
- dim_weapon: Weapon descriptions.
- dim_status: Crime status descriptions.
- dim_victim_profile: Victim demographic profiles.
- crimes: Main crime records and references to dimension tables.
- crime_related_codes: Additional related crime codes.

### 10.3 Load the CSV Dataset into the Staging Table

The PostgreSQL container cannot directly access the local Windows data folder. Copy the CSV into the container, then load it (piping the file through PowerShell adds a stray line ending and makes COPY fail):

   docker cp .\data\Crime_Data_20000.csv postgres:/tmp/Crime_Data_20000.csv
   docker exec -i postgres psql -U bigdata -d bigdata -c "\copy stg_crimes FROM '/tmp/Crime_Data_20000.csv' WITH (FORMAT csv, HEADER true)"

This loads the original 20,000 records into stg_crimes.

### 10.4 Load the Normalized Data

Run:

   Get-Content .\sql\04_load_normalized.sql -Raw | docker exec -i postgres psql -U bigdata -d bigdata

This transforms the staging records and loads the dimension tables, crimes table, and related crime codes.

Victim ages outside the valid range are treated as unknown. Age 0 is also treated as unknown.

### 10.5 Run Analysis Queries

Run:

   Get-Content .\sql\02_analysis_queries.sql -Raw | docker exec -i postgres psql -U bigdata -d bigdata

### 10.6 Run KPI Queries

Run:

   Get-Content .\sql\05_kpis.sql -Raw | docker exec -i postgres psql -U bigdata -d bigdata

The KPI queries analyze:
- Total crime records
- Top crime types
- Crime distribution by area
- Crime distribution by hour
- Crime status distribution
- Victim demographics
- Weapon usage
- Crime locations and premises
- Crime records by year

### 10.7 Run Database Tests

Run:

   Get-Content .\sql\06_tests.sql -Raw | docker exec -i postgres psql -U bigdata -d bigdata

The eight database tests verify:

1. No duplicate crime records.
2. No missing dimension references.
3. No orphan related codes.
4. Invalid victim age and crime time values are rejected.
5. UPDATE successfully changes a crime status inside a transaction.
6. DELETE CASCADE removes a crime and its related codes.
7. Invalid foreign keys and duplicate dr_no values are rejected.
8. UPSERT updates existing window results, while invalid hours and negative totals are rejected.

All temporary test operations are rolled back. Post-test verification confirmed that crimes still contains 20,000 rows and crime_related_codes still contains 21,718 rows.

## 11. SQL Scripts

| File | Purpose |
|---|---|
| 01_create_tables.sql | Creates streaming aggregation tables |
| 02_analysis_queries.sql | General SQL analysis queries |
| 03_crimes_schema.sql | Creates the normalized database schema |
| 04_load_normalized.sql | Loads and transforms staging data |
| 05_kpis.sql | Calculates project KPIs |
| 06_tests.sql | Performs database integrity tests |

## 12. Processing Results

The source dataset contains 20,000 records.

The cleaning flow excludes records with missing or zero latitude/longitude values.

Final verified results:

- Original staging records: 20,000
- Records with valid coordinates processed by Spark: 19,902
- Records excluded due to invalid coordinates: 98
- Records with missing DR_NO: 0
- Data retention rate: 99.51%

All three Spark aggregation tables contain a total of 19,902 processed records.
Additional verified KPIs from the normalized database:

| KPI | Count | Rate |
|---|---:|---:|
| Records with valid geographic coordinates | 19,902 | — |
| Arrests (AA + JA) | 2,109 | 10.55% |
| Cleared cases (AA + JA + AO + JO) | 4,740 | 23.70% |

The arrest and clearance rates use all 20,000 normalized crime records as the denominator.

The normalized crimes table contains all 20,000 source records, including records excluded from the streaming analysis.

## 13. Important Notes

- Keep the root .env file private and share credentials only with authorized team members.
- Do not run the producer before the NiFi flow is ready.
- The cleaned JSONL file in data/ is a sample/intermediate output, not the original source dataset.
- The Spark job uses PostgreSQL upserts to update existing window results.
- The Spark job uses a checkpoint directory to track streaming progress.
- Do not delete the checkpoint directory unless you intentionally want to replay the stream.
- Do not use docker compose down -v unless you intentionally want to delete persistent data volumes.

## 14. Team Handover

The project folder contains the source dataset, Kafka producer, exported NiFi flow, Spark processing jobs, PostgreSQL schema and SQL scripts, Docker configuration, and database documentation required to run and review the project.