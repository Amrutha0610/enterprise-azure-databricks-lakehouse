# Enterprise Azure Databricks Lakehouse

A Bronze, Silver and Gold lakehouse for a fictional retailer, built with PySpark and Delta Lake. It
loads daily change extracts incrementally and stays correct when data arrives late, twice, broken
or with a different schema.

> **Independent portfolio project.** All data is synthetic. The pipeline is developed and tested
> locally. The Azure Data Factory and Databricks definitions are included but **have not been
> deployed**.

## The problem

A retailer's customers, products, orders and order items live in separate systems. Each sends a
daily file of changes. Analysts need daily revenue they can trust, but in practice:

- the same event is sent twice, or arrives a day late, after newer changes to the same record;
- some rows are invalid, and some files are unreadable;
- source teams add and remove columns without notice;
- customers move country, and past sales should not move with them;
- a failed run must be safe to repeat.

## The solution

```mermaid
flowchart LR
    L[(Landing<br/>JSON and CSV)] --> B[Bronze<br/>raw, append-only]
    L -. broken file .-> R[Rejected files]
    B --> V{Validate}
    V -. bad rows .-> Q[Quarantine]
    V --> S[Silver<br/>deduplicated<br/>SCD1 and SCD2]
    S --> G[Gold<br/>3 marts]
    G --> C{Reconcile<br/>with Silver}
```

| Requirement | How it is met |
|---|---|
| Incremental loading | Delta change data feed with a saved version per consumer |
| CDC | Merges ordered by the source's own sequence number; deletes kept as tombstones |
| Duplicates and late data | The highest sequence wins, whatever the arrival order |
| History | Customers as SCD Type 2; sales use the customer's country at order time |
| Schema validation and evolution | New columns are accepted in Bronze; files missing required columns are rejected |
| Data quality | Rules per entity, quarantine with reasons, and a gate that stops a broken feed |
| Efficient Gold refresh | Only affected dates and customers are recomputed |
| Correctness | Gold must add up to Silver, or the run fails |
| Auditability | Every step, rule failure and rejected file is recorded in Delta tables |

[docs/architecture.md](docs/architecture.md) explains each decision and its trade-offs.

## Technology

Python 3.12, PySpark 3.5, Delta Lake 3.3, Spark SQL, pytest, Ruff and GitHub Actions. For Azure:
Data Factory, ADLS Gen2, and a Databricks job defined as a bundle.

## Quick start

You need Linux, macOS, or Windows with WSL2, plus Python 3.12, Java 17 and about 3 GB of free
memory. No cloud account is needed.

```bash
git clone https://github.com/Amrutha0610/enterprise-azure-databricks-lakehouse.git
cd enterprise-azure-databricks-lakehouse
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt && pip install --no-deps -e .

lakehouse generate --days 3 --breaking-file   # synthetic extracts with deliberate defects
lakehouse run                                 # Bronze, Silver, Gold
lakehouse query sql/analytics.sql             # business results
lakehouse query sql/operations.sql            # run history and data quality
```

The first run also downloads the Delta libraries. To see incremental loading, add a day and run
again:

```bash
lakehouse generate --days 4 --first-day 4
lakehouse run
```

`make install`, `make demo` and `make test` wrap the same steps.

## Example output

This is real output from the commands above: three days loaded together, then a fourth day loaded
incrementally. The data is synthetic, so the figures say nothing about a real business.

```text
Daily net revenue with the change from the previous day
+----------+-----------+--------+
|order_date|net_revenue|change  |
+----------+-----------+--------+
|2025-01-06|224789.17  |NULL    |
|2025-01-07|221856.23  |-2932.94|
|2025-01-08|217390.91  |-4465.32|
|2025-01-09|245749.46  |28358.55|
+----------+-----------+--------+

Customer value by segment
+--------------+---------+-----------+---------------+----------------+
|segment       |customers|net_revenue|avg_order_value|repeat_customers|
+--------------+---------+-----------+---------------+----------------+
|consumer      |70       |338944.74  |1669.68        |54              |
|enterprise    |61       |289375.27  |1598.76        |51              |
|small_business|56       |278786.25  |1611.48        |48              |
|UNKNOWN       |2        |2679.51    |893.17         |1               |
+--------------+---------+-----------+---------------+----------------+

Files rejected because they break the contract
+--------+-----------------------------------------+----------------------------------+
|entity  |source_file                              |reason                            |
+--------+-----------------------------------------+----------------------------------+
|products|products/2025-01-08/products_breaking.csv|missing required columns: category|
+--------+-----------------------------------------+----------------------------------+

Customers with the longest change history
+-----------+--------+-----------------+
|customer_id|versions|countries        |
+-----------+--------+-----------------+
|C00031     |3       |DE > IN > DE     |
|C00036     |3       |GB > GB > deleted|
|C00005     |2       |AU > DE          |
|C00016     |2       |IN > AU          |
|C00024     |2       |IN > AU          |
+-----------+--------+-----------------+
```

- The `UNKNOWN` segment holds customers who were deleted after ordering. Their sales still count.
- The fourth run touched all four dates, because orders from earlier days changed status or arrived
  late. Refreshing only affected dates pays off once there is more history than recent activity; at
  this size it is no faster than a full rebuild.

## Tests

```bash
pytest tests/unit     # seconds, no Spark
pytest tests/spark    # a few minutes, local Spark
```

There are 41 tests: 17 unit tests and 24 that run Spark. The checks that matter most:

- **Independent result:** revenue per day is also computed from the raw files in plain Python, and
  Gold must match it to the cent.
- **Incremental equals full:** after several incremental runs, every Gold table must equal a
  rebuild from scratch.
- **Crash recovery:** with all watermarks deleted, a rerun must give the same tables.
- **Order independence:** customer history must be the same for ordered and shuffled arrival.
- **Known defects:** the number of quarantined rows must equal the number injected.

## Configuration

Settings come from `src/lakehouse/conf/<env>.yml`. Environment variables override them, and command
line arguments override both. See [.env.example](.env.example).

| Variable | Purpose | Local default |
|---|---|---|
| `LAKEHOUSE_ENV` | `local` or `azure` | `local` |
| `LAKEHOUSE_LANDING` | Landing zone path or `abfss://` URI | `data/landing` |
| `LAKEHOUSE_ROOT` | Lakehouse path or `abfss://` URI | `data/lakehouse` |
| `LAKEHOUSE_DRIVER_MEMORY` | Spark driver memory | `1536m` |

The project needs no passwords or keys. On Azure, connections use managed identities.

## Project structure

```text
├── src/lakehouse/
│   ├── contracts.py      columns, types, rules and keys per entity
│   ├── bronze.py         file discovery, schema checks, raw load
│   ├── quality.py        row validation, quarantine, quality gate
│   ├── silver.py         SCD1 and SCD2 merges
│   ├── gold.py           marts, incremental refresh, reconciliation
│   ├── delta_io.py       change feed reads and watermarks
│   ├── audit.py          run and rule history
│   ├── pipeline.py       runs the layers; table maintenance
│   ├── queries.py        runs SQL files on the tables
│   ├── datagen.py        synthetic source systems
│   ├── spark.py          session for local or Databricks
│   ├── config.py         settings, with conf/*.yml
│   └── cli.py            command line
├── tests/unit/           configuration, generator, Azure files
├── tests/spark/          layer behaviour and end-to-end runs
├── sql/                  analytics, operations, table registration
├── azure/data_factory/   pipeline, datasets, connections, trigger
├── databricks/           job definition, used by databricks.yml
├── docs/                 architecture, Azure deployment, runbook
└── .github/workflows/    lint and tests
```

## Documentation

- [Architecture and design decisions](docs/architecture.md)
- [Azure deployment and costs](docs/azure_deployment.md)
- [Runbook and troubleshooting](docs/runbook.md)

## Limitations

- The Azure definitions have only been checked statically.
- Tested on small synthetic data on one machine. Performance at scale has not been measured.
- Landing files are treated as immutable: changing a loaded file has no effect.
- `updated_at` is assumed to increase with `change_seq`. If it does not, customer history can have
  inverted intervals.
- One pipeline run at a time. The Databricks job enforces this; local runs do not.
- `ops` tables grow without a retention policy.

## Possible improvements

- Databricks Auto Loader for landing zones with very many files
- Infrastructure as code for the Azure resources
- Alerts on gate failures and on unusual row counts
- Salted or keyed hashing of email addresses, with the key in Azure Key Vault
- A Power BI model on the Gold tables
