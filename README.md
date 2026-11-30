# E-commerce Data Platform on Microsoft Fabric

> An end-to-end data engineering project: batch and real-time ingestion, a landing zone,
> medallion architecture, SCD Type 2, data quality, CI/CD and Power BI, built for a
> fictional client, **Meridian Retail**.

![Microsoft Fabric](https://img.shields.io/badge/Microsoft_Fabric-0078D4?logo=microsoft&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-00ADD4)
![Power BI](https://img.shields.io/badge/Power_BI-F2C811?logo=powerbi&logoColor=black)
![GitHub](https://img.shields.io/badge/GitHub-181717?logo=github&logoColor=white)
![Status](https://img.shields.io/badge/status-in_progress-orange)

---

## Overview

Meridian Retail is a large online marketplace. Its reports take days to produce, numbers differ
between teams, and nobody trusts the data. This project designs and builds a governed
**lakehouse on Microsoft Fabric** that ingests data from many sources and formats (including a
real-time stream), cleans and models it, and serves trusted analytics to business users.

> **Note:** Meridian Retail is a fictional client. The base data is the public
> [Olist Brazilian E-Commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
> on Kaggle (see the dataset page for its license terms), extended with a Python generator that
> simulates daily drops, address changes, dirty data, JSON feeds and streaming events.

## Architecture

```mermaid
flowchart LR
  subgraph SRC[Sources]
    A1[Olist CSV files]
    A2[Order Management DB]
    A3[Finance JSON]
    A4[Partner Parquet]
    A5[Excel files]
    A6[REST APIs]
  end
  A7[Order and click events]
  SRC --> L[(Landing<br/>raw files)]
  L --> B[(Bronze<br/>Delta)]
  B --> S[(Silver<br/>Delta)]
  S --> G[(Gold<br/>star schema)]
  G --> M[Direct Lake<br/>semantic model]
  M --> P[Power BI reports]
  A7 --> ES[Eventstream]
  ES --> EH[Eventhouse<br/>KQL]
  EH --> RTD[Real-time dashboard]
  ES --> L
```

**Core rule:** all raw data from every source lands first in the landing zone. Bronze reads only
from landing, never from a source system directly. Full details are in
[`docs/02-architecture.md`](docs/02-architecture.md).

## What this project demonstrates

| Skill area | Implementation |
|---|---|
| Multi-source ingestion | CSV, SQL, JSON, Parquet, Excel, XML, REST APIs and a real-time stream |
| Landing-first design | Immutable raw files, landing log, replayable loads |
| Medallion architecture | Bronze (as-is), Silver (clean and conformed), Gold (star schema) |
| Incremental loading | Watermarks, idempotent `MERGE`, metadata-driven pipelines |
| Slowly changing dimensions | SCD Type 2 for customers, Type 1 for products |
| Data quality | Rule engine, quarantine tables, payment reconciliation |
| Real-time analytics | Eventstream, Eventhouse (KQL), Spark Structured Streaming |
| Performance | Delta optimization, partitioning, V-Order, Direct Lake |
| Security | Workspace roles, row-level security, PII masking |
| DevOps | Git integration, branching, deployment pipelines (Dev, Test, Prod) |
| Observability | Audit tables, pipeline monitoring, failure alerts |

## Tech stack

| Layer | Technology |
|---|---|
| Platform | Microsoft Fabric (OneLake, Lakehouse, Data Factory, Spark, Eventstream, Eventhouse) |
| Languages | Python, PySpark, SQL, KQL, DAX |
| Storage format | Delta Lake (Parquet plus transaction log) |
| Orchestration | Fabric Data Factory pipelines |
| BI | Power BI, Direct Lake semantic model |
| Source control and CI/CD | GitHub, Fabric Git integration, Fabric deployment pipelines |

A full explanation of every tool and concept is in
[`docs/04-tech-stack-and-concepts.md`](docs/04-tech-stack-and-concepts.md).

## Data sources

| Source | Format | Mode |
|---|---|---|
| Olist orders, items, payments, reviews | CSV | Daily batch |
| Order Management database | SQL tables, extracted as Parquet | Incremental (watermark) |
| Finance settlement | Nested JSON | Daily batch |
| Partner product catalog | Parquet | Weekly |
| Marketing spend, seller onboarding | Excel | Monthly |
| Brazil states and FX rates | JSON via REST API | Scheduled pull |
| Carrier tracking (optional) | XML | Daily batch |
| Order lifecycle and click events | JSON events | Real-time stream |

## Repository structure

```
ecommerce-data-platform-fabric/
├── README.md
├── docs/
│   ├── 01-requirements.md
│   ├── 02-architecture.md
│   ├── 03-naming-conventions.md
│   └── 04-tech-stack-and-concepts.md
├── data-generator/     Python scripts that simulate the source systems
├── config/             Metadata (source list, load config) and data quality rules
├── tests/              Automated checks
└── fabric/             Fabric workspace items (synced by Fabric Git integration)
```

## Environments

| Environment | Engineering workspace | BI workspace |
|---|---|---|
| Dev | `ws-meridian-dev` | `ws-meridian-bi-dev` |
| Test | `ws-meridian-test` | `ws-meridian-bi-test` |
| Prod | `ws-meridian-prod` | `ws-meridian-bi-prod` |

Naming standards are in [`docs/03-naming-conventions.md`](docs/03-naming-conventions.md).

## Documentation

| Document | Contents |
|---|---|
| [01 Requirements](docs/01-requirements.md) | Client, goals, functional and non-functional requirements, success criteria |
| [02 Architecture](docs/02-architecture.md) | Layers, ingestion design, real-time design, environments, design decisions |
| [03 Naming conventions](docs/03-naming-conventions.md) | Standards for repos, workspaces, items, tables, columns and Git |
| [04 Tech stack and concepts](docs/04-tech-stack-and-concepts.md) | Every tool and concept used, and where it is applied |

## Roadmap

- [x] Phase 0: GitHub repo, Fabric workspace, four lakehouses, Git integration
- [ ] Phase 1: Source data and Python generator
- [ ] Phase 2: Landing zone and batch ingestion pipelines
- [ ] Phase 3: Bronze layer (metadata-driven loads)
- [ ] Phase 4: Silver layer (cleaning, data quality, SCD Type 2)
- [ ] Phase 5: Gold layer (star schema, aggregates)
- [ ] Phase 6: Real-time stream (Eventstream, Eventhouse, Structured Streaming)
- [ ] Phase 7: Semantic model and Power BI reports
- [ ] Phase 8: Security, performance tuning, monitoring
- [ ] Phase 9: CI/CD with deployment pipelines (Dev, Test, Prod)

## Prerequisites

- A Microsoft Fabric trial or paid capacity
- A GitHub account and Git
- Python 3.10 or later (for the data generator)
- A free Kaggle account (to download the Olist dataset)

## Author

**Your Name** · [LinkedIn](https://www.linkedin.com/) · [GitHub](https://github.com/)
