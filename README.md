# Global Retail Supply Chain & Inventory Intelligence Platform

An end-to-end retail data engineering platform built with **Microsoft Fabric**, combining real-time event processing and scheduled batch analytics through a Lambda-style architecture.

The platform simulates retail and supply-chain events through a custom Python Flask application, ingests them into Microsoft Fabric using HTTP and Eventstream, processes the data with Spark Structured Streaming, and makes the resulting datasets available for both historical reporting and real-time operational intelligence.

The batch path uses **dbt, SCD Type 2 snapshots, dynamic Jinja macros, a Gold Star Schema, a semantic model, and an ontology**. The streaming path uses **Eventhouse, KQL, Real-Time Dashboards, and Activator**. Microsoft Fabric Data Factory orchestrates the scheduled batch workflow, while Fabric Deployment Pipelines support promotion across Development, QA, and Production.

---

## Table of Contents

- [Architecture](#architecture)
- [Project Goals](#project-goals)
- [End-to-End Data Flow](#end-to-end-data-flow)
- [1. Event Generation: Flask Web Application](#1-event-generation-flask-web-application)
- [2. Streaming Ingestion: Fabric Eventstream](#2-streaming-ingestion-fabric-eventstream)
- [3. Stream Processing: Spark Structured Streaming](#3-stream-processing-spark-structured-streaming)
- [4. Batch Processing: Daily Reporting](#4-batch-processing-daily-reporting)
- [5. Streaming Analytics: Real-Time Operations](#5-streaming-analytics-real-time-operations)
- [6. Semantic Model and Ontology](#6-semantic-model-and-ontology)
- [7. Orchestration, Scheduling, and Failure Handling](#7-orchestration-scheduling-and-failure-handling)
- [8. Deployment and Environment Promotion](#8-deployment-and-environment-promotion)
- [Engineering Considerations](#engineering-considerations)
- [Repository Structure](#repository-structure)
- [Technology Stack](#technology-stack)

---

## Architecture

The platform follows a Lambda-style design: a shared ingestion and processing foundation feeds two paths with different purposes.

- **Batch layer — Daily Reporting:** builds tested, historically aware analytical models for business reporting.
- **Speed layer — Real-Time Operations:** analyzes operational events with Eventhouse and KQL, then surfaces live indicators and rule-based notifications.

The architecture diagram below represents the overall system and the relationship between its components.

![Global Retail Supply Chain and Inventory Intelligence Platform architecture](https://raw.githubusercontent.com/rafiulislam7351-hash/Retail_Streaming_ELT-Pipeline/main/Architecture-diagram.png)

### Architecture at a glance

| Layer | Main components | Responsibility |
|---|---|---|
| Event generation | Python, Flask, Faker | Generate simulated retail events and expose them through an HTTP API |
| Ingestion | HTTP, Microsoft Fabric Eventstream | Receive and route streaming events |
| Streaming storage | Eventhouse | Persist and expose incoming event data for streaming workloads |
| Stream processing | Fabric Notebook, Spark Structured Streaming | Parse, validate, clean, and transform event data |
| Lakehouse processing | OneLake, Delta tables, Bronze and Silver | Maintain raw and processed data layers |
| Batch analytics | dbt, Jinja, SQL | Test, transform, and model data for daily reporting |
| Historical tracking | dbt snapshots, SCD Type 2 | Preserve changes to business entities over time |
| Analytical serving | Gold Star Schema, semantic model, DAX | Provide a reusable model for business analysis |
| AI context | Microsoft Fabric Ontology | Describe business entities and their relationships for AI-oriented experiences |
| Real-time serving | Eventhouse, KQL, Real-Time Dashboards | Analyze operational KPIs as events arrive |
| Alerting | Microsoft Fabric Activator | Evaluate configured conditions and trigger notifications |
| Orchestration | Microsoft Fabric Data Factory | Schedule and coordinate batch execution and failure handling |
| Deployment | Microsoft Fabric Deployment Pipelines | Promote supported Fabric artifacts across DEV, QA, and PROD |

---

## Project Goals

The project demonstrates how to:

1. Generate realistic retail and supply-chain events using a custom application.
2. ingest events into Microsoft Fabric through an HTTP-based streaming connection.
3. Process and validate streaming data with Spark Structured Streaming.
4. Maintain Bronze and Silver data layers and prepare a consolidated Silver One Big Table (OBT).
5. Build a tested, historical batch transformation layer with dbt.
6. Track changes to important business entities using SCD Type 2 snapshots.
7. Generate dimensional models using reusable, configuration-driven Jinja macros.
8. Serve business metrics through a semantic model and ontology.
9. Monitor operational KPIs with Eventhouse, KQL, and Real-Time Dashboards.
10. Trigger notifications through Activator rules and orchestrate scheduled workloads.
11. Promote Fabric artifacts through Development, QA, and Production environments.

---

## End-to-End Data Flow

```text
Python Flask Web Application
          |
          | HTTP request + API-key header
          v
Microsoft Fabric Eventstream
          |
          v
Eventhouse (streaming ingestion destination)
          |
          v
Fabric Notebook - Spark Structured Streaming
          |
          v
Bronze -> Silver (validated and transformed OBT)
          |
          +-------------------------------+
          |                               |
          v                               v
     BATCH PATH                       STREAMING PATH
     Daily Reporting                  Real-Time Operations
          |                               |
          v                               v
     dbt models                       Eventhouse data activity
          |                               |
          v                               v
     dbt tests                        Eventhouse tables
          |                               |
          v                               v
     SCD Type 2 snapshots             KQL queries
          |                               |
          v                               v
     Gold Star Schema                 Real-Time Dashboards
          |                               |
          v                               v
     Semantic Model                   Activator rules
          |                               |
          v                               v
     Fabric Ontology                  Notifications
          |
          v
     Daily Business Reporting
```

The two paths address different workloads: the batch path prepares consistent historical data for reporting, while the streaming path supports time-sensitive operational monitoring.

---

## 1. Event Generation: Flask Web Application

A custom **Python Flask Web Application** was developed to simulate retail and supply-chain events and expose them through an HTTP endpoint.

This approach provides a controllable event source for the streaming pipeline without depending on an external message broker.

### Implementation

- Developed a Flask application to generate simulated retail events.
- Exposed the generated data through an HTTP endpoint.
- Used environment variables for application configuration.
- Implemented API-key authentication through an HTTP request header.
- Used generated event data to exercise the ingestion and downstream processing flow.

### Successful Web Application Execution

![Successfully running Flask Web Application](https://raw.githubusercontent.com/rafiulislam7351-hash/Retail_Streaming_ELT-Pipeline/main/web-image.png)

The screenshot demonstrates that the custom application was running successfully.

---

## 2. Streaming Ingestion: Fabric Eventstream

Microsoft Fabric Eventstream was configured to receive events from the Flask application through HTTP requests.

### Ingestion flow

1. Created an Eventstream in Microsoft Fabric.
2. Configured the HTTP request source to connect to the Flask endpoint.
3. Supplied the API-key header required by the application.
4. Established the connection between the application and Eventstream.
5. Configured Eventhouse as the Eventstream destination.
6. Verified that events were successfully received and delivered.

**Streaming lineage:**

`Flask Web Application → HTTP Request → Fabric Eventstream → Eventhouse`

### Successful Eventstream Execution

![Successful Microsoft Fabric Eventstream configuration](https://raw.githubusercontent.com/rafiulislam7351-hash/Retail_Streaming_ELT-Pipeline/main/event_stream_success.png)

This establishes the event-ingestion path used by the rest of the streaming solution.

---

## 3. Stream Processing: Spark Structured Streaming

A Microsoft Fabric Notebook uses **Spark Structured Streaming** to process the incoming data.

The notebook is responsible for preparing the event data for downstream analytical workloads.

### Processing responsibilities

- Read incoming streaming data with Spark.
- Parse the event payloads and handle their schema.
- Validate required fields and expected data types.
- Apply cleaning and transformation logic.
- Prepare the processed records for analytical use.
- Create a consolidated **One Big Table (OBT)** in the Silver layer.

### Medallion data layers

| Layer | Role |
|---|---|
| Bronze | Retain the ingested raw data |
| Silver | Store cleaned, validated, and transformed data, including the OBT |
| Gold | Provide business-oriented analytical models for reporting |

The Silver OBT is an important hand-off point for the two downstream paths. The batch path uses it as a source for dbt transformations, while the real-time operational path uses the processed data in its Eventhouse workflow.

---

## 4. Batch Processing: Daily Reporting

The batch branch transforms the processed data into reliable, historically aware analytical models for daily reporting.

### 4.1 dbt transformations and testing

dbt is used to organize SQL transformations and apply data quality tests before the data is used by downstream analytical models.

The dbt implementation includes:

- Transformation models built on the processed Silver data.
- Data quality tests to check model outputs.
- Snapshots to preserve changes to selected business entities.
- Reusable macros and Jinja templates to reduce repetitive SQL.
- A Gold dimensional model for reporting.

### 4.2 SCD Type 2 snapshots

dbt snapshots are used to track historical changes for key business entities.

The implemented snapshot coverage includes:

- Customers
- Products
- Suppliers
- Stores
- Warehouses

The snapshots preserve historical versions of records so that analytical queries can account for how business attributes changed over time.

### Successful dbt Execution

![Successful dbt run](https://raw.githubusercontent.com/rafiulislam7351-hash/Retail_Streaming_ELT-Pipeline/main/dbt_run_success.png)

### 4.3 Reusable Jinja macros and dynamic SQL

Reusable dbt macros and Jinja templates reduce duplicated transformation logic.

A configuration-driven approach is used to generate dimension models and associated SQL logic. The fact model also uses dynamic Jinja logic to generate joins based on the configured dimensions.

This makes the transformation layer easier to maintain and extend when the dimensional configuration changes.

### 4.4 Gold Star Schema

The SCD Type 2 data is used to build the Gold dimensional layer.

The model follows a Star Schema design, with a central fact table connected to descriptive dimension tables.

The design includes:

- Fact and dimension tables.
- Surrogate keys for dimensional relationships.
- Historical validity information from SCD Type 2.
- Fact-to-dimension relationships for analytical queries.

The Gold layer becomes the trusted analytical foundation for the semantic model and daily reporting.

---

## 5. Streaming Analytics: Real-Time Operations

The streaming branch focuses on operational visibility rather than historical reporting.

The processed Silver OBT is used in the Eventhouse workflow to make the relevant operational data available for real-time analysis.

### 5.1 Eventhouse data activity

An Eventhouse data activity is used in the streaming workflow to work with the processed OBT data and make it available in Eventhouse for operational analytics.

![Eventhouse data activity](https://raw.githubusercontent.com/rafiulislam7351-hash/Retail_Streaming_ELT-Pipeline/main/eventhouseDataActivity.png)

### 5.2 KQL and Real-Time Dashboards

**Kusto Query Language (KQL)** is used to query and analyze the Eventhouse data.

The resulting queries support real-time KPI calculations and operational monitoring. These queries are used to build Microsoft Fabric Real-Time Dashboards.

The dashboards provide a view of changing operational conditions as new data becomes available.

### 5.3 Activator rules and notifications

Microsoft Fabric Activator is used to define rules that monitor selected conditions and trigger notifications when those conditions are met.

This adds an event-driven monitoring capability to the platform: operational users do not have to rely only on manually checking dashboards to identify configured exceptions.

---

## 6. Semantic Model and Ontology

### 6.1 Semantic Model

A Microsoft Fabric Semantic Model was created on top of the Gold dbt layer.

The semantic model provides a consistent analytical interface for reporting and business calculations.

Implementation includes:

- Relationships between fact and dimension tables.
- Verification of relationship cardinalities, including one-to-many relationships.
- More than **60 DAX measures** for business calculations.
- A reusable semantic layer for Power BI reporting.

### 6.2 Microsoft Fabric Ontology

An Ontology was created based on the semantic model to represent business entities and their relationships.

The ontology provides a structured business context that can support AI-oriented experiences and help AI agents interpret business concepts and relationships.

Together, the semantic model and ontology establish a foundation for consistent business metrics and future natural-language analytical experiences.

---

## 7. Orchestration, Scheduling, and Failure Handling

Microsoft Fabric Data Factory is used to orchestrate the batch reporting workflow.

The pipeline coordinates the required activities and is configured for scheduled daily execution.

### Orchestration responsibilities

- Coordinate the batch processing activities.
- Run the dbt transformation and validation workflow.
- Execute the required downstream activities in the intended order.
- Use error-handling paths to respond to activity failures.
- Trigger notifications when configured failure conditions occur.
- Schedule daily updates for the reporting workflow.

### Successful Fabric Data Factory Pipeline Execution

![Successful Fabric Data Factory pipeline execution](https://raw.githubusercontent.com/rafiulislam7351-hash/Retail_Streaming_ELT-Pipeline/main/FDF_pipeline.png)

The pipeline screenshot demonstrates a successful execution of the configured workflow.

---

## 8. Deployment and Environment Promotion

Microsoft Fabric Deployment Pipelines are used to promote supported Fabric artifacts through separate environments.

The deployment lifecycle is organized into:

```text
Development (DEV)  →  Quality Assurance (QA)  →  Production (PROD)
```

| Environment | Purpose |
|---|---|
| DEV | Develop and modify project artifacts |
| QA | Validate changes before production promotion |
| PROD | Host the production-stage artifacts |

This separation supports controlled deployment and validation between environments.

---

## Engineering Considerations

The platform's design also considers reliability and maintainability concerns that are important in data engineering systems.

| Concern | Design purpose |
|---|---|
| Idempotency | Avoid unintended duplicate effects when processing or retrying events |
| Schema evolution | Manage changes to incoming event structures |
| SCD Type 2 | Preserve historical changes to business entities |
| Backfill | Support reprocessing within the project's one-month retention constraint |
| Date-based partitioning | Organize data by date/day to support time-oriented access patterns |
| Data quality tests | Validate transformed data before downstream analytical use |
| Error handling | Surface pipeline failures through configured notification paths |

These concerns should be implemented and validated at the relevant ingestion, transformation, and orchestration stages; their presence in this design summary should not be interpreted as proof that every control is enabled in every component.

---

## Repository Structure

The repository separates source implementation, data-layer resources, and validation assets into subdirectories. The root README provides the overall architecture and links to the relevant folders.

```text
Retail_Streaming_ELT-Pipeline/
│
├── Source/
│   └── Source application and related implementation
│
├── silver/
│   └── Silver-layer resources
│
├── gold/
│   └── Gold-layer resources
│
├── Test_validation_against_goldSchema/
│   └── Gold-schema validation resources
│
├── Architecture-diagram.png
├── web-image.png
├── event_stream_success.png
├── dbt_run_success.png
├── eventhouseDataActivity.png
├── FDF_pipeline.png
│
└── README.md
```

- [Source](./Source/)
- [Silver layer](./silver/)
- [Gold layer](./gold/)
- [Gold schema validation](./Test_validation_against_goldSchema/)

The subdirectories contain the detailed implementation resources; this root document is intended as the entry point for understanding the complete platform.

---

## Technology Stack

| Area | Technologies |
|---|---|
| Programming | Python |
| Web application | Flask |
| Event generation | Faker |
| API integration | HTTP, API-key authentication |
| Streaming ingestion | Microsoft Fabric Eventstream |
| Streaming processing | Apache Spark, Spark Structured Streaming |
| Data platform | Microsoft Fabric, OneLake |
| Storage and table formats | Eventhouse, Delta tables |
| Data architecture | Lambda-style architecture, Medallion architecture |
| Batch transformation | dbt, SQL |
| SQL templating | Jinja, dbt macros, dynamic SQL |
| Historical tracking | dbt snapshots, SCD Type 2 |
| Data modeling | Star Schema, fact and dimension tables |
| Business intelligence | Fabric Semantic Model, Power BI, DAX |
| AI-oriented context | Microsoft Fabric Ontology |
| Real-time analytics | Eventhouse, KQL, Real-Time Dashboards |
| Monitoring | Microsoft Fabric Activator |
| Orchestration | Microsoft Fabric Data Factory |
| Deployment | Microsoft Fabric Deployment Pipelines |

---

## Final Outcome

The **Global Retail Supply Chain & Inventory Intelligence Platform** demonstrates an integrated approach to retail data engineering using Microsoft Fabric.

The batch branch provides tested, historically aware analytical data through dbt, SCD Type 2 snapshots, dynamic SQL generation, dimensional modeling, and a semantic model.

The streaming branch provides operational analytics through Eventhouse, KQL, Real-Time Dashboards, and Activator-based notifications.

Data Factory orchestration supports scheduled batch execution and configured failure handling, while Deployment Pipelines provide a path for promoting supported artifacts across DEV, QA, and PROD.

The result is a platform designed to turn simulated retail events into structured, validated, historically useful, and operationally actionable data.
