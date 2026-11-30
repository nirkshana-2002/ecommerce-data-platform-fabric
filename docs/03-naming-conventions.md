# 03 Naming conventions

| | |
|---|---|
| **Status** | Draft v1.0 |
| **Related documents** | [Requirements](01-requirements.md), [Architecture](02-architecture.md), [Tech stack and concepts](04-tech-stack-and-concepts.md) |

## General rules

1. Lowercase only, no spaces.
2. Use `snake_case` for code, tables and columns, and `kebab-case` for repos, workspaces and file names in documentation.
3. The **environment** is identified by the workspace name, never by the item name. A notebook called `nb_bronze_load_orders` has the same name in Dev, Test and Prod, so the same code works in every environment.
4. Names describe purpose, not people or dates.

## Source control

| Item | Convention | Example |
|---|---|---|
| Repository | lowercase kebab-case | `ecommerce-data-platform-fabric` |
| Long-lived branches | `main` (production-ready), `dev` (integration) | `main`, `dev` |
| Short-lived branches | `feature/<short-description>`, `fix/<short-description>` | `feature/landing-folders` |
| Commit messages | Conventional commits: `feat:`, `fix:`, `docs:`, `refactor:`, `test:`, `chore:` | `feat: add landing log table` |
| Pull requests | Title follows the commit convention | `docs: add architecture diagrams` |
| Git folders for Fabric | `fabric` for engineering, `fabric-bi` for BI | |

## Fabric workspaces and items

| Item | Convention | Example |
|---|---|---|
| Engineering workspace | `ws-<project>-<env>` | `ws-meridian-dev` |
| BI workspace | `ws-<project>-bi-<env>` | `ws-meridian-bi-dev` |
| Lakehouse | `lh_<layer>` | `lh_landing`, `lh_bronze`, `lh_silver`, `lh_gold`, `lh_serving` |
| Pipeline | `pl_<action>_<source>_<entity>` | `pl_ingest_olist_orders` |
| Master pipeline | `pl_master_<schedule>_<purpose>` | `pl_master_daily_load` |
| Notebook | `nb_<layer>_<purpose>` | `nb_bronze_load_orders`, `nb_silver_scd2_customer` |
| Utility notebook | `nb_util_<purpose>` | `nb_util_dq_checks` |
| Eventstream | `es_<purpose>` | `es_order_events` |
| Eventhouse | `eh_<purpose>` | `eh_realtime_orders` |
| KQL database | `kql_<purpose>` | `kql_order_events` |
| Environment (Spark libraries) | `env_<project>` | `env_meridian` |
| Semantic model | `sm_<project>_<domain>` | `sm_meridian_sales` |
| Report | `rpt_<topic>` | `rpt_sales_overview` |
| Real-time dashboard | `rtd_<topic>` | `rtd_live_orders` |
| Deployment pipeline | `dp_<project>_<scope>` | `dp_meridian_engineering`, `dp_meridian_bi` |

Pipeline `<action>` values: `ingest` (source to landing), `load` (landing to Bronze), `transform` (layer to layer), `publish` (Gold to serving), `master` (orchestrator).

## Landing files and folders

```
Files/landing/<source_system>/<entity>/ingest_date=YYYY-MM-DD/<original_file_name>
```

| Part | Convention | Example |
|---|---|---|
| `source_system` | snake_case, one per source | `olist_files`, `oms_sql`, `finance_settlement`, `partner_catalog`, `marketing_excel`, `ibge_api`, `fx_api`, `carrier_xml`, `events_stream` |
| `entity` | singular or plural as the source names it, snake_case | `orders`, `customers`, `rates` |
| Partition folder | `ingest_date=YYYY-MM-DD` (and `hour=HH` for streams) | `ingest_date=2018-07-15` |
| Generated file names | `<entity>_<YYYYMMDD>[T<HHMM>].<ext>` | `customers_20180715T0500.parquet` |
| Raw source file names | Kept exactly as delivered | `olist_orders_dataset.csv` |

## Tables

| Layer | Convention | Examples |
|---|---|---|
| Bronze | `brz_<entity>` | `brz_orders`, `brz_events` |
| Silver | `slv_<entity>` | `slv_orders`, `slv_customer` |
| Gold dimensions | `dim_<entity>` | `dim_customer`, `dim_date` |
| Gold facts | `fact_<entity>` | `fact_order_items` |
| Gold aggregates | `agg_<grain>` | `agg_daily_sales` |
| Reconciliation | `recon_<subject>` | `recon_payments` |
| Control | `ctl_<purpose>` | `ctl_landing_log`, `ctl_source_config` |
| Data quality | `dq_<purpose>` | `dq_results`, `dq_quarantine` |
| Audit | `audit_<purpose>` | `audit_pipeline_runs` |

## Columns

| Type | Convention | Example |
|---|---|---|
| General | `snake_case` | `order_id`, `purchase_ts` |
| Business keys | `<entity>_id` | `customer_id` |
| Surrogate keys | `<entity>_key` | `customer_key` |
| Timestamps | `<event>_ts`, dates `<event>_date` | `delivered_ts`, `order_date` |
| Flags | `is_<condition>` | `is_current` |
| Technical metadata | Leading underscore | `_source_system`, `_source_file`, `_ingest_ts`, `_batch_id`, `_load_type` |
| SCD Type 2 | `valid_from`, `valid_to`, `is_current` | |

## Python and notebooks

| Item | Convention | Example |
|---|---|---|
| Modules and functions | `snake_case` | `generate_daily_orders()` |
| Constants | `UPPER_SNAKE_CASE` | `LANDING_ROOT` |
| Classes | `PascalCase` | `LandingLogger` |
| Config files | `<purpose>.<ext>` in `config/` | `source_config.json`, `dq_rules.json` |
| Secrets | Environment variables or Fabric connections, never in code | `.env` is git-ignored |

## Documentation

| Item | Convention | Example |
|---|---|---|
| Docs files | `NN-topic.md` with a two-digit prefix | `01-requirements.md` |
| Diagrams | Mermaid blocks in the Markdown file | |
