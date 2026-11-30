# 04 Tech stack and concepts

| | |
|---|---|
| **Purpose** | Reference for every tool, language and concept used in this project, and where each one is applied |
| **Status** | Draft v1.0 |
| **Related documents** | [Requirements](01-requirements.md), [Architecture](02-architecture.md), [Naming conventions](03-naming-conventions.md) |

## 1. Platform and tools

| Tool | What it is | How it is used here |
|---|---|---|
| **Microsoft Fabric** | Unified analytics platform (storage, compute, orchestration, BI) | The whole project runs on it |
| **OneLake** | Single logical data lake for the whole Fabric tenant | Stores all lakehouse files and Delta tables |
| **Lakehouse** | Item combining files and Delta tables, with a SQL endpoint | One per layer: `lh_landing`, `lh_bronze`, `lh_silver`, `lh_gold` |
| **Fabric Data Factory pipelines** | Orchestration with Copy, Lookup, ForEach, Notebook, Web activities | Ingestion to landing, Bronze loads, master schedule |
| **Spark notebooks** | PySpark and Python notebooks on Fabric Spark | Bronze loads, Silver transformations, SCD2, data quality, Gold |
| **Environment** | Fabric item holding Spark libraries and settings | Adds `openpyxl` and `lxml` for Excel and XML |
| **Eventstream** | No-code real-time ingestion and routing | Receives events from the simulator, routes to Eventhouse and Spark |
| **Eventhouse and KQL database** | Real-time analytics store queried with KQL | Hot path for live order and payment metrics |
| **Real-time dashboard** | Dashboard over KQL queries | `rtd_live_orders` |
| **Activator** | Rule-based alerts on streaming or query data | Alert on spikes in failed payments |
| **SQL analytics endpoint** | Read-only T-SQL access to Delta tables | Ad-hoc checks and validation queries |
| **Semantic model (Direct Lake)** | Power BI model reading Delta tables directly from OneLake | `sm_meridian_sales` |
| **Power BI** | Reporting and dashboards | Five report pages in the BI workspace |
| **Git integration** | Syncs workspace items with a Git repo | Dev workspace to the `dev` branch |
| **Deployment pipelines** | Promotes items Dev to Test to Prod | One for engineering, one for BI |
| **GitHub** | Source control, pull requests | Repo, branching, reviews, documentation |
| **Azure SQL Database (or Fabric SQL database)** | Relational source | Order Management system simulation |

## 2. Languages and libraries

| Language or library | Used for |
|---|---|
| **Python** | Data generator, event simulator, API calls, helper utilities |
| **PySpark** | Distributed transformations, Delta reads and writes, streaming |
| **Spark SQL / T-SQL** | Silver and Gold logic, validation queries, `MERGE` statements |
| **KQL (Kusto Query Language)** | Real-time queries in Eventhouse |
| **DAX** | Measures and row-level security in the semantic model |
| **pandas, openpyxl** | Reading Excel files |
| **lxml or `xml.etree`** | Parsing XML files |
| **requests** | Calling REST APIs from notebooks when needed |
| **JSON and YAML/JSON config** | Metadata for pipelines and data quality rules |

## 3. Data formats

| Format | Where | Why |
|---|---|---|
| CSV | Olist files, landing | Common source format, no types |
| JSON | Settlement, APIs, events | Semi-structured, nested data |
| Parquet | Database extracts, partner catalog | Columnar, typed, compressed |
| XLSX | Marketing and seller files | Business-user format |
| XML | Carrier tracking | Legacy partner format |
| **Delta** | Bronze, Silver, Gold | Parquet files plus transaction log: ACID, `MERGE`, time travel |

## 4. Architecture concepts

### Medallion architecture
Data moves through layers of increasing quality: Bronze (raw records), Silver (clean, conformed), Gold (business models). Each layer has one job, so problems are easy to locate.
**Used for:** the structure of `lh_bronze`, `lh_silver`, `lh_gold`.

### Landing zone
A raw file area where data arrives unchanged before any processing. Files are immutable, so a load can always be replayed and audited.
**Used for:** `lh_landing`, with the rule that Bronze reads only from landing.

### Lakehouse
Combines the open file storage of a data lake with the table features (transactions, SQL) of a warehouse.
**Used for:** all four data layers.

### Batch vs streaming
Batch processes data in scheduled chunks, streaming processes events continuously.
**Used for:** daily files (batch) and order events (streaming).

### Hot path and cold path
Hot: low-latency store for live views. Cold: durable history for analysis and replay.
**Used for:** Eventhouse (hot) and landing then Bronze (cold) for events.

### Metadata-driven design
Pipelines read a config table describing sources and targets, so a new source needs a row, not a new pipeline.
**Used for:** `ctl_source_config` driving Lookup, ForEach and Copy.

## 5. Delta Lake concepts

| Concept | Meaning | Used for |
|---|---|---|
| **ACID transactions** | Writes are atomic and consistent, readers never see half-written data | Safe concurrent loads |
| **`MERGE`** | Upsert: insert new rows, update changed rows | Idempotent loads, SCD logic |
| **Time travel** | Query older table versions | Debugging, auditing, rollback |
| **Schema enforcement and evolution** | Reject mismatched writes, or add columns deliberately | Handling schema drift |
| **`OPTIMIZE`** | Compacts many small files into fewer large ones | Streaming small-file problem, Gold tables |
| **`VACUUM`** | Removes old unreferenced files | Storage hygiene |
| **V-Order** | Fabric write optimization for faster reads | Gold tables used by Direct Lake |
| **Partitioning** | Splits a table by a column, such as date | Large fact tables |

## 6. Ingestion concepts

| Concept | Meaning | Used for |
|---|---|---|
| **Full vs incremental load** | Reload everything vs load only what is new or changed | History load then daily increments |
| **Watermark** | Stored high-water mark (for example max `updated_at`) | Database incremental extract |
| **Idempotency** | Running a load twice gives the same result | Safe re-runs after failure |
| **Landing log** | Table recording each landed file and its status | Bronze picks up only new files |
| **Schema drift** | Source adds, removes or renames columns | Detected and logged during Bronze loads |
| **Change data capture (CDC)** | Capturing row-level changes at the source | Discussed as an alternative (Mirroring) |
| **Small-file problem** | Many tiny files slow reads | Streaming micro-batches, fixed with `OPTIMIZE` |

## 7. Modeling concepts

| Concept | Meaning | Used for |
|---|---|---|
| **Star schema** | Fact tables surrounded by dimension tables | Gold layer |
| **Grain** | What one row of a fact table represents | Stated for every fact table |
| **Surrogate key** | Generated key independent of the source | `customer_key` in dimensions |
| **Conformed dimension** | One shared dimension used by many facts | `dim_date`, `dim_customer` |
| **SCD Type 1** | Overwrite the old value | Product category corrections |
| **SCD Type 2** | Keep history with `valid_from`, `valid_to`, `is_current` | Customer address history |
| **Aggregate table** | Pre-summarized fact | `agg_daily_sales` |

## 8. Data quality and reliability

| Concept | Meaning | Used for |
|---|---|---|
| **Data quality rules** | Checks for completeness, uniqueness, validity, consistency, integrity | Silver layer rule engine |
| **Quarantine table** | Stores rejected rows with the failed rule | `dq_quarantine` |
| **Reconciliation** | Comparing totals between two systems | Payments vs settlement |
| **Audit logging** | Recording every run and its row counts | `audit_pipeline_runs` |
| **Retry and alerting** | Automatic retries, notification on failure | Pipeline activities |

## 9. Streaming concepts

| Concept | Meaning | Used for |
|---|---|---|
| **Event-time vs processing-time** | When something happened vs when it was processed | Event timestamps in Silver |
| **Watermark (streaming)** | How late data may arrive before it is dropped from state | Late event handling |
| **Checkpoint** | Saved streaming progress so a job resumes without duplication | Spark Structured Streaming jobs |
| **Micro-batch** | Streaming processed in short batches | Landing JSON file writes |
| **Deduplication** | Removing repeated events by `event_id` | Silver events |
| **Exactly-once vs at-least-once** | Delivery guarantees | Why Silver deduplicates |

## 10. BI concepts

| Concept | Meaning | Used for |
|---|---|---|
| **Direct Lake** | Model reads Delta files in OneLake without importing data | `sm_meridian_sales` |
| **Row-level security (RLS)** | Rows filtered by the user's role | Regional access |
| **Measures (DAX)** | Calculations evaluated at query time | Revenue, repeat rate, delay days |
| **Shortcut** | Pointer to data in another location, without copying | `lh_serving` pointing to Gold |
| **Thin report** | Report connected to an existing semantic model | Reports in the BI workspace |

## 11. Security and governance

| Concept | Used for |
|---|---|
| **Role-based access (workspace roles)** | Admin, Member, Contributor, Viewer assignments |
| **Least privilege** | BI users see Gold only |
| **PII masking** | Hiding customer identifiers outside engineering |
| **Secrets management** | Credentials kept in connections or a vault, never in code or Git |
| **Lineage and documentation** | Architecture docs, naming standards, decision log |

## 12. DevOps concepts

| Concept | Meaning | Used for |
|---|---|---|
| **Git branching** | Separate lines of work (`main`, `dev`, `feature/*`) | Safe development |
| **Pull request** | Reviewed merge into a protected branch | Gate for `main` |
| **Conventional commits** | Structured commit messages | Readable history |
| **Git integration** | Workspace items stored as files in Git | Version control of notebooks and pipelines |
| **Deployment pipeline** | Controlled promotion Dev, Test, Prod | CI/CD |
| **Environment parity** | Same item names in every environment | Portable code |
| **Deployment rules** | Environment-specific overrides (for example data source) | Repointing between environments |

## 13. Concept map by layer

| Stage | Main tools | Main concepts |
|---|---|---|
| Sources | Python generator, Azure SQL, REST APIs | Synthetic data, dirty data injection |
| Landing | Pipelines (Copy, REST), Lakehouse Files | Immutability, landing log, partitioned folders |
| Bronze | Notebooks, Delta | Append-only, metadata columns, schema drift |
| Silver | Notebooks, Delta `MERGE` | Deduplication, data quality, quarantine, SCD Type 2 |
| Gold | Notebooks, Delta | Star schema, grain, surrogate keys, `OPTIMIZE`, V-Order |
| Real-time | Eventstream, Eventhouse, Structured Streaming | Hot and cold paths, checkpoints, watermarks |
| Serving | Direct Lake model, Power BI | RLS, measures, shortcuts |
| Operations | Pipelines, Monitoring hub, Activator | Audit logging, alerts, retries |
| Release | GitHub, Git integration, deployment pipelines | Branching, pull requests, environment parity |
