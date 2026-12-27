# FIDC Receivables Lakehouse

Daily valuation pipeline for a receivables fund: PySpark, dbt, DuckDB (local and CI), Databricks. Synthetic data.

## Commands
- `uv venv && uv pip install -e ".[dev]"` (Java 17 or 21 for Spark)
- `fidc demo`
- Before pushing: `ruff check .`, `ruff format --check .`, `pytest`

## Layout
`src/fidc_lakehouse/`, `pipelines/`, `jobs/`, `resources/`, `dbt/`, `docs/data-contract.md`.

## Rules
- Quality rules exist once, in Spark (`spark_rules.py`).
- Money is decimal, never float.
- Reruns replace, never duplicate.
