# Airline Flight Data Engineering Project

An end-to-end data engineering project built on **Databricks** using PySpark, Delta Lake, and SQL. The project transforms raw airline operational data into clean, reliable, and business-ready datasets through the Medallion Architecture (Bronze, Silver, and Gold).

## 

## 1\. Project Overview

The objective of this project is to design and implement an end-to-end data engineering pipeline for airline flight data.

The solution covers the complete data lifecycle, including source data assessment, ingestion, data quality management, transformation, business-level aggregations, SQL analytics, dashboard reporting, and workflow orchestration.

The pipeline follows a structured Medallion Architecture to ensure data traceability, consistency, and usability for analytical purposes.

## 

## 2\. Dataset

The project uses a 2015 US airline flight dataset consisting of three CSV files:

|Dataset|Description|Source Records|
|-|-|-:|
|airlines.csv|Airline codes and names|14|
|airports.csv|Airport details and geographical information|328|
|flights.csv|Flight schedules and operational records|1,048,575|

**Data Relationships:**

* `AIRLINE` connects flight records with airline reference data.
* `ORIGIN\_AIRPORT` connects flights with origin airport information.
* `DESTINATION\_AIRPORT` connects flights with destination airport information.

The flights dataset serves as the primary fact dataset, while airlines and airports provide reference information.

## 

## 3\. Technology Stack

* **Platform:** Databricks
* **Processing:** PySpark
* **Query Language:** SQL / Spark SQL
* **Storage Format:** Delta Lake
* **Architecture:** Medallion Architecture
* **Analytics:** Databricks SQL
* **Visualization:** Databricks AI/BI Dashboard
* **Orchestration:** Databricks Workflows / Jobs

## 

## 4\. Solution Architecture

The project follows the Medallion Architecture, implementing an end-to-end data engineering pipeline in Databricks.

### Data Processing Flow

**Raw CSV Files → Bronze Layer → Data Validation \& Cleaning → Silver Layer → Business Transformations → Gold Layer → SQL Analytics → Dashboard**

### Architecture Components

|Component|Description|
|-|-|
|Raw Data|Original airlines, airports, and flights CSV files|
|Bronze Layer|Raw data ingestion into Delta tables with metadata|
|Data Validation \& Cleaning|Identification and treatment of data quality issues|
|Silver Layer|Cleaned and standardized Delta tables|
|Business Transformations|Data joins, aggregations, and business metric calculations|
|Gold Layer|Business-ready analytical tables|
|SQL Analytics|Queries for airline, airport, route, and daily flight analysis|
|Dashboard|Visual reporting of key operational metrics|

## 

## 5\. Bronze Layer – Data Ingestion

The three source CSV files were ingested into Databricks and stored as Delta tables.

**Key implementation details:**

* Preserved source records during ingestion.
* Added `ingestion\_timestamp` and `source\_file` metadata columns.
* Created separate Bronze tables for airlines, airports, and flights.

|Bronze Table|Records|Columns|
|-|-:|-:|
|bronze\_airlines|14|4|
|bronze\_airports|328|9|
|bronze\_flights|1,048,575|33|

## 

## 6\. Silver Layer – Data Quality \& Cleaning

The Silver layer focuses on improving data reliability while preserving valid operational information.

**Major data quality issues addressed:**

* Missing and incomplete values.
* Duplicate records.
* Inconsistent airline codes and categories.
* Incorrect data types and invalid records.
* Missing reference information.
* Inconsistent date and time values.

**Key engineering decisions:**

* Standardized airline codes, including `as` to `AS`.
* Converted relevant fields to appropriate data types.
* Removed invalid records and duplicate composite-key records.
* Recovered missing reference information where reliable evidence was available.
* Derived `FLIGHT\_DATE` from available date components.
* Preserved negative delays because they represent early flights.
* Preserved valid `2400` time values.
* Retained operational NULL values where they were meaningful, rather than automatically replacing them with zero.

Incomplete flight dates were retained as NULL in Silver and excluded only from the daily Gold aggregation.

|Silver Table|Records|Columns|
|-|-:|-:|
|silver\_airlines|14|4|
|silver\_airports|322|9|
|silver\_flights|1,048,338|35|

## 

## 7\. Gold Layer – Business Transformations

The Gold layer contains four business-ready analytical tables created using PySpark transformations, joins, and aggregations.

|Gold Table|Records|Business Purpose|
|-|-:|-|
|gold\_airline\_performance|14|Airline-level operational performance|
|gold\_airport\_performance|322|Airport-level activity and performance|
|gold\_route\_performance|4,298|Route-level operational analysis|
|gold\_daily\_flight\_summary|71|Daily flight activity and trends|

**Key metrics include:**

* Total, completed, cancelled, and diverted flights.
* Average departure and arrival delays.
* On-time arrival percentage.
* Cancellation rate.
* Airline, airport, and route activity.
* Daily flight volume and operational trends.

**Business metric definitions:**

* On-time arrival: `ARRIVAL\_DELAY <= 15` minutes.
* Completed flights: `CANCELLED = 0`; this includes diverted flights.
* Airport activity: Origin events plus destination events.
* 

## 

## 8\. SQL Analytics

A Databricks SQL query collection named `Flight\_Performance\_SQL\_Analytics` was created to explore the Gold layer.

The analytical queries cover four main areas:

1. Airline Performance
2. Airport Performance
3. Route Performance
4. Daily Flight Trends

These queries support the analysis of flight volumes, delays, cancellations, on-time performance, and operational trends.



## 

## 9\. Dashboard – Flight Operations Dashboard

A published Databricks dashboard named **Flight Operations Dashboard** presents the key findings from the Gold layer.

**Key Performance Indicators:**

|KPI|Result|
|-|-:|
|Total Flights|1,023,050|
|Cancellation Rate|3.87%|
|On-Time Arrival|78.08%|

The dashboard includes visual analysis of:

* Top 10 Airlines by Flight Volume.
* Top 10 Busiest Airports.
* Top 10 Busiest Routes.
* Daily Flight Volume Trend.

## 

## 10\. Workflow Orchestration

A Databricks Job named **Flight Operations ETL Pipeline** was configured to organize and execute the data processing workflow.

The job contains six tasks:

|Task|Description|Dependency|
|-|-|-|
|Bronze\_Ingestion|Ingest source data|None|
|Silver\_Cleaning|Clean and validate data|Bronze\_Ingestion|
|Gold\_Airline|Build airline performance|Silver\_Cleaning|
|Gold\_Airport|Build airport performance|Silver\_Cleaning|
|Gold\_Route|Build route performance|Silver\_Cleaning|
|Gold\_Daily|Build daily flight summary|Silver\_Cleaning|

The four Gold tasks run independently after the Silver task completes.

All six tasks completed successfully during the recorded execution.

## 

## 11\. Key Business Insights

The Gold datasets provide several operational insights:

* Southwest Airlines (WN) recorded the highest flight volume, with 221,493 flights.
* Alaska Airlines (AS) achieved the highest on-time arrival percentage at 86.51%.
* Frontier Airlines (F9) recorded the lowest on-time arrival percentage at 63.26%.
* Atlanta (ATL) had the highest airport activity, with 133,318 origin and destination events.
* JFK to LAX was the busiest route, with 2,524 flights.
* March 9 recorded the highest daily flight volume, with 16,416 flights.

*Note: Route comparisons such as busiest and best-performing routes are based on the top 20 busiest routes where specified.*

## 

## 12\. Final Validation

The final table counts were checked in Databricks SQL.

|Layer|Table|Final Records|
|-|-|-:|
|Bronze|bronze\_airlines|14|
|Bronze|bronze\_airports|328|
|Bronze|bronze\_flights|1,048,575|
|Silver|silver\_airlines|14|
|Silver|silver\_airports|322|
|Silver|silver\_flights|1,048,338|
|Gold|gold\_airline\_performance|14|
|Gold|gold\_airport\_performance|322|
|Gold|gold\_route\_performance|4,298|
|Gold|gold\_daily\_flight\_summary|71|

## 

## 13\. Project Outcomes

This project demonstrates the implementation of an end-to-end Databricks data engineering solution, including:

* Source data assessment and ingestion.
* Bronze, Silver, and Gold layer implementation.
* Data quality analysis and explainable cleaning decisions.
* PySpark-based business transformations.
* Analytical SQL queries.
* Databricks dashboard development.
* Workflow orchestration and final validation.

The resulting Gold datasets provide structured and business-ready information for airline operational analysis.

\---

**Project:** Airline Flight Data Engineering

**Platform:** Databricks

**Architecture:** Medallion Architecture

**Processing:** PySpark and SQL

