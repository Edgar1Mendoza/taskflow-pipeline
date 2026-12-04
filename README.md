# TaskFlow Data (`taskflow-data`)

Central data engineering and analytics repository for **TaskFlow**. This repository houses the event ingestion infrastructure, transformation pipelines (`dbt Core`), data quality checks, and user retention analytics.

## Context & Current Objective

While our acquisition funnel is performing well (~250 new workspaces/month), **30-day retention dropped from 68% in January to 61% in March**. Ahead of the upcoming *Board* meeting in two weeks, the data team's top priority is answering: **Why are users churning after their first month, and how do we stop it?**

### Sprint Objectives

* **Event Ingestion (S3 -> Redshift):** Load 6 months of historical product events (`JSON Lines` emitted via Kafka) from S3 into Amazon Redshift, resolving duplicates, corrupted timestamps, and malformed event definitions.
* **True Cohort Modeling:** Replace the basic MAU count with a cohort retention analysis grouped by signup week, joining subscription data (Redshift) with actual product activity (events).
* **Feature Correlation Analysis:** Identify which early product actions (Kanban boards, subtasks, automations, integrated task chat) correlate with higher long-term retention.
* **Observability & Data Quality:** Implement alerts to detect drops in critical event ingestion (e.g., `board_viewed`).

## Architecture & Tech Stack

The data ecosystem bridges application operations with the Data Warehouse:

* **Backend & App DB:** Django + PostgreSQL 14 (AWS RDS)
* **Streaming & Data Lake:** Apache Kafka (AWS MSK) -> **Amazon S3** (Raw events in `JSONL` format partitioned by date)
* **Processing / Ingestion:** Python 3.11 / PySpark (EMR) / Redshift `COPY`
* **Data Warehouse:** Amazon Redshift (User, subscription, and `raw_events` tables)
* **Transformation:** **dbt Core** (Dimensional modeling and analytical marts)
* **BI & Visualization:** Looker

## Data Sets

| Dataset | Raw CSV | Events (JSONL) |
| :--- | :--- | :--- |
| Subscriptions | [suscriptiones.csv](data/raw/suscripciones.csv) | — |
| Users | [usuarios.csv](data/raw/usuarios.csv) | — |
| Workspaces | [workspaces.csv](data/raw/workspaces.csv) | — |
| Product Events | — | [eventos_producto.jsonl](data/events/eventos_producto.jsonl) |
| Duplicate Events Sample | — | [eventos_duplicados_sample.jsonl](data/events/eventos_duplicados_sample.jsonl) |

```text
[App Backend (Django/PG)] ──(CDC/Sync)──┐
                                        ▼
[Kafka (MSK)] ──► [S3 Raw Events] ──► [Amazon Redshift] ──► [dbt Core] ──► [Looker]
                    (JSONL/day)          (Warehouse)          (Models)     (Dashboards)