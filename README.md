# FIDC Receivables Lakehouse

[![CI](https://github.com/tecozu/fidc-receivables-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/tecozu/fidc-receivables-lakehouse/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.11%2B-blue)
![dbt](https://img.shields.io/badge/dbt-1.10%2B-orange)
![DuckDB](https://img.shields.io/badge/DuckDB-local%20warehouse-yellow)
![Spark](https://img.shields.io/badge/PySpark-quality%20gate-e25a1c)
![Databricks](https://img.shields.io/badge/Databricks-Lakeflow%20%2B%20Bundles-ff3621)

A daily valuation pipeline for a **receivables investment fund**. It ingests the
files a fund administrator delivers each business day, keeps an event ledger of
every installment, and produces a daily snapshot of present value, loss provisions
and net portfolio value for each fund. Every step is idempotent, reproducible and tested.

> **FIDC** (*Fundo de Investimento em Direitos Creditórios*) is the Brazilian
> structure for securitizing receivables. It is roughly comparable to a
> trade-receivables / ABS fund. The fund buys invoices, bills and loans at a discount
> and has to value its portfolio every business day.

All data is **synthetic**. A seeded generator simulates realistic portfolios:
late payments, partial settlements, defaults, cancellations, and deliberately broken
rows that test the quality gate.

![Fund overview dashboard, one fund at a time (synthetic data)](docs/images/dashboard-overview.png)

## Architecture

![Architecture: from the administrator's file to the dashboard](docs/images/architecture-draw.png)

Solid arrows are the daily flow. The dashed red path is the rows the quality gate rejects, which
feed the data-quality report. The dotted arrow is the parity check between the local engine and
Databricks. The administrator is simulated in this demo.

| Layer | What happens | Key design choice |
|---|---|---|
| **Bronze** (`spark_pipeline.py`) | Read every file with the layout configured for its fund, keeping each row as text with the file it came from, and fingerprint each file with its SHA-256 | Nothing is rejected at the door, so a rule can change and the silver tables can be rebuilt from bronze without asking the administrator to resend |
| **Silver** (`spark_rules.py`) | Apply the quality gate: taxpayer-ID checksums, value and date rules, keys, duplicates. Accepted rows are typed; rejected rows keep their reason and original row | The rules are native Spark column expressions with no Python UDF, and they are written **once**: the Databricks pipeline and the local runner (`ingest.py`) call the same functions |
| **Staging** (`dbt/models/staging`) | Keep only the latest version of each file, deduplicate installments and payments by their keys, normalize IDs | A corrected file re-sent under the same name **supersedes** the old one, with no manual cleanup, and a payment re-sent under a new name is never counted twice |
| **Ledger** (`fct_installment_events`) | Every acquisition, payment and cancellation becomes an event with a `balance_delta` | The outstanding balance on any date is `sum(balance_delta)`, so past dates can be rebuilt exactly |
| **Valuation** (`int_installment_*`) | Implied discount rate, present value on a 252 business-day basis, loss-provision bucket by days overdue | The B3 exchange calendar is precomputed with a running business-day counter, so business days between two dates is a subtraction and not a correlated subquery |
| **Snapshot** (`fct_daily_portfolio`) | One row per open installment per day | Incremental `delete+insert` on `as_of_date`: rerunning a date **replaces** its snapshot, which makes reprocessing safe |

The dbt part of this graph is drawn from the project's manifest, so it follows the models.
To refresh it after a change: `dbt parse --project-dir dbt --profiles-dir dbt`, then
`python scripts/draw_lineage.py`.

![Data lineage, from landing files to the dashboard](docs/images/lineage.svg)

**Keys.** The grain is the installment (*parcela*). An acquisition row is keyed by the
administrator's installment number (*nosso número*), and a payment points to it through
that number, which is how a payment writes the installment off the portfolio. A payment
is keyed by a transaction ID that the administrator supplies, or that the pipeline
derives as a hash when the file has none. Keys are unique per fund. The full field list,
rules and known limits are in [`docs/data-contract.md`](docs/data-contract.md).

## Design decisions

- **Quality rules exist once, in Spark.** A pandas copy of the rules and a parity test between the two
  were built first, then deleted: the test had found three real divergences (NULL handling, float vs
  decimal, `trim` vs `strip`). Two copies cost more than they were worth, and native Spark plus dbt is
  the usual pattern on Databricks.
- **Bronze rejects nothing.** Every row lands as text. Rules can change and silver can be rebuilt
  without asking the administrator to resend files.
- **Money is decimal, never float.** Parity between DuckDB and Databricks found 30 one-cent
  differences caused by rounding doubles; amounts are now `decimal(18,2)`.
- **Reruns replace, never duplicate.** The snapshot is an incremental `delete+insert` on `as_of_date`,
  so reprocessing a day is safe.
- **`file_id` is a content hash.** A corrected file re-sent under the same name is a new version, and
  dbt keeps the latest by `ingested_at`.
- **One set of tables per fund.** A new fund is a registry entry, not new code; the trade-off is that
  dbt unions the per-fund tables through one macro.

## Adding a fund

1. Add it to `src/fidc_lakehouse/funds.yaml` with a layout per event. Use an existing layout
   (`csv_br_v1`, `csv_br_v2`) or register a new one in `layouts.py` if the administrator's
   format differs.
2. Add its provision policy to `dbt/seeds/funds.csv` and its code to the default `funds`
   list in `dbt/dbt_project.yml`. A test fails if these three lists disagree.
3. Deploy (`databricks bundle deploy`). The pipeline creates the fund's bronze and silver
   tables, empty until its first file arrives, and dbt reads them.
4. The administrator drops files in `<landing>/<FUND>/<event>/`.

No code changes: every table is created in a loop over the fund list.

## Quickstart

Prerequisites: Python 3.11+ and **Java 17 or 21** (Spark runs on the JVM; on macOS,
`brew install openjdk@21`).

```bash
git clone https://github.com/tecozu/fidc-receivables-lakehouse && cd fidc-receivables-lakehouse
uv venv && uv pip install -e ".[dev]"     # or: python -m venv .venv && pip install -e ".[dev]"
fidc demo                                 # generate Q1-2026 data and backfill every business day
```

The demo generates the synthetic files, loads them through the Spark rules and builds one snapshot
per business day, then runs the dbt tests. Then explore the warehouse:

```bash
duckdb data/warehouse.duckdb "select * from marts.rpt_fund_daily_summary order by as_of_date desc limit 4"
```

Other commands:

```bash
fidc generate --start 2026-01-02 --end 2026-03-31   # write landing files only
fidc ingest --up-to 2026-01-31                      # load pending files (idempotent)
fidc run --as-of 2026-03-31                         # daily run: ingest + dbt build for one date
fidc backfill --start 2026-01-02 --end 2026-03-31   # rebuild every business day, then test
```

## Running on Databricks

The same code runs on Databricks. A [Declarative Automation Bundle](databricks.yml)
describes everything, so `databricks bundle deploy` makes the workspace match this folder.

| Piece | Where | What it does |
|---|---|---|
| Schemas and landing volume | `resources/schemas.yml` | Bronze, silver, meta and landing, in Unity Catalog |
| Ingestion pipeline | `resources/pipeline.yml`, `pipelines/` | Lakeflow pipeline: Auto Loader into bronze, the Spark rules into silver, **one set of tables per fund**, so a fund with no files yet, or with a bad header, blocks no other fund. A runtime failure in one fund's table does not stop the other funds' tables (tested, see "Failure isolation") |
| Daily job `fidc_daily` | `resources/jobs.yml` | Checks that `as_of_date` is a business day (a weekend or holiday skips the rest and still succeeds), delivers the day's files, runs `ingest`, then `dbt build`. dbt only starts if ingestion succeeded. The weekday schedule ships **paused** |
| Backfill job `fidc_backfill` | `resources/jobs.yml`, `jobs/make_dates.py` | Builds the lineage once, reads the business days from `dim_calendar`, builds one snapshot per day in a sequential loop, then runs every test |
| Dashboard `FIDC daily valuation` | `resources/dashboard.yml`, `dashboards/fidc.lvdash.json` | AI/BI dashboard with a fund selector: VP (present value), PDD (loss provision), VPL (net asset value), receivables by age and due month, payments received, and a data-quality page. Defined as code in the bundle |

**The fund administrator is simulated.** The generated files wait in an `archive` volume, and
the `deliver_files` task (`jobs/deliver_files.py`) copies those dated up to `as_of_date` into
the landing volume, skipping files already there. In production the administrator sends files
straight to landing and this step would be removed.

dbt reads the per-fund tables through one macro (`dbt/macros/silver.sql`), so the models
are the same on DuckDB and on Databricks.

**Status.** The pipeline and both jobs are deployed and verified. The daily job checks the
calendar (a weekend or holiday skips the rest and still succeeds), delivers the day's files,
ingests and builds. The backfill rebuilt the whole first quarter (61 business days) in about
47 minutes and passed the full test suite. Governance (column masks, grants) is not built;
see "What would change in production" below and "Next steps".

**What would change in production.** The data here is synthetic. With real data, taxpayer IDs
(`debtor_doc`, `seller_doc`, `counterparty_doc`) would get Unity Catalog column masks and a `pii`
tag, analysts would be granted `SELECT` on the marts schema only, and nobody outside the
engineering group would read bronze, silver or the rejected rows (`payload` holds whole raw rows).
The job identity that runs dbt must be allowed to see the real values, or aggregates such as
`count(distinct debtor_doc)` would count masked ones.

**Parity between engines.** `scripts/check_parity.py` compares `rpt_fund_daily_summary` from
DuckDB and from Databricks row by row (counts exactly, money to one cent, ratios with a small
relative tolerance). For the 61 days of the sample quarter, all 122 rows match. Its first
run found 30 differences: the provision was rounded to cents in floating point, and the two
engines round a half-cent differently. Money is now `decimal(18,2)` from the rounding on.

## Failure isolation

Tested on Databricks (dev): the silver view `alpha_acquisitions` was made to fail at execution time
(a temporary `assert_true` that is always false, removed afterwards).

- The failing view was retried and then marked `FAILED`. Every other flow of the update, including
  all of BETA's tables and ALPHA's other tables, finished `COMPLETED`. The failed table kept its
  previous rows.
- The **update as a whole** ended `FAILED` ("failed more than 2 times"), and a failed update is
  retried automatically.
- So isolation holds **per table**, not per run. Because `fidc_daily` starts dbt only if ingestion
  succeeds, one fund's failure would hold back dbt for every fund. That follows from the job's
  design and was not run as a job.
- Not covered: a failure in a fund's streaming (bronze) table, and a healthy fund that is still
  running when the update gives up. Here BETA's last flows finished about 20 s before the update
  was marked failed, after ALPHA's first failure.

## Valuation logic

An installment with face value `F`, bought for price `P` with `n` business days to
maturity, implies an annual rate (Brazilian 252-day convention):

$$ r = \left(\frac{F}{P}\right)^{252/n} - 1 $$

On each reference date the **outstanding amount** (face minus partial payments) is
discounted at `r` over the remaining business days. Overdue installments are carried
at their outstanding amount. A **loss provision** is then applied by days-overdue bucket.
The bucket table is a versioned policy (`valid_from`/`valid_to`) inspired by Brazilian
Central Bank Resolution 2682, and each fund can follow a different policy.

```
net value = present value − present value × provision rate(days overdue, fund policy, date)
```

## Data quality

| Where | Check |
|---|---|
| Silver (Spark rules) | header must match the layout (whole file rejected otherwise), CPF/CNPJ mod-11 checksums, positive face value, `0 < price ≤ face`, valid dates, `due > acquisition`, required keys, installment number, duplicates within a file (exact copies keep one row; rows that share an installment or transaction ID but differ are all rejected) |
| dbt generic tests | uniqueness/not-null on keys, accepted values, referential integrity, `non_negative`, row-level `expression_is_true` contracts |
| dbt singular tests | **ledger reconciliation**: every snapshot's outstanding equals the ledger balance on that date · **pricing round-trip**: on the purchase date PV equals the price paid · **completeness**: no business day missing from the daily series |
| Monitoring models | `rpt_ingestion_quality` (rejection rate and reasons per file), `rpt_orphan_settlements` (payments for installments the fund does not hold; warn-level test) |

The reconciliation test caught a real bug during development. The daily run
refreshed only the snapshot model, so snapshots were computed from a ledger that
was frozen at the first build. The daily run now rebuilds the snapshot's full
lineage (`+fct_daily_portfolio`), and the intermediate models are ephemeral, so
the reference date can never be baked into a stale view.

## Project layout

```
src/fidc_lakehouse/
  funds.yaml                 fund registry -> layout per event type
  layouts.py                 file layouts (add one to onboard a new administrator)
  spark_rules.py             the quality gate as native Spark expressions
  spark_pipeline.py          bronze -> silver tables, rejected rows, file ledger (shared logic)
  ingest.py                  local runner: Spark in local mode, results loaded into DuckDB
  landing.py                 finding the landing files
  generate.py                seeded synthetic data (Faker), with injected errors
  business_calendar.py       B3 holidays (Easter-based rules) and business-day math
  pipeline.py / cli.py       daily run, backfill, demo
pipelines/                   Lakeflow pipeline code (bronze and silver tables, one set per fund)
resources/                   bundle resources: schemas, pipeline, jobs, dashboard
jobs/                        notebooks the jobs run: check_calendar, deliver_files, make_dates
dashboards/                  the AI/BI dashboard as code (.lvdash.json)
scripts/                     check_parity (DuckDB vs Databricks), draw_lineage, build_wheel, check_prod_sql
databricks.yml               bundle definition and deployment targets
docs/
  data-contract.md           fields, keys and rules of the landing files
  images/                    architecture, lineage and dashboard pictures used in this README
dbt/
  seeds/                     funds, provision policy, B3 holidays
  models/staging|intermediate|marts
  macros/pricing.sql         252-day rate and present value
  tests/                     reconciliation, pricing round-trip, completeness
tests/                       pytest: rules (input -> expected verdict), local runner, generator, calendar
```

## Next steps

This is a complete study and portfolio project: it runs end to end on Databricks and on a laptop.
It is not built for production. What would come next, roughly in order:

- **Deployment.** A `prod` target and a GitHub Actions workflow that deploys it. `databricks bundle
  validate` needs credentials, so CI would need a secret (a token, or a service principal with OIDC on
  a paid workspace). The dbt marts schema would also need a target prefix, so dev and prod never write
  to the same tables.
- **Governance.** Column masks and a `pii` tag for taxpayer IDs, `SELECT` grants on the marts only, and
  no analyst access to bronze, silver or the rejected rows.
- **Alerts.** Email on job failure, and an alert on the rejection rate.
- **Scheduling.** Turn on the weekday schedule of `fidc_daily`, which ships paused.
- **Failure isolation at the job level.** Today one fund's failure fails the whole ingestion update, so
  `fidc_daily` does not start dbt for any fund (see "Failure isolation"). One pipeline per fund, or a
  dbt run that skips the failed fund, would fix that.
- **Per-fund incremental models**, so one fund can be recalculated alone.
- **Renegotiation events** (term extension with a provision floor).

## License

MIT
