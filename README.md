# ITCS544 Multi-Source E-Commerce Anomaly & Fraud Warehouse

This repository implements an end-to-end data warehouse, OLAP benchmark suite, and multi-source fraud mining pipeline spanning **five complementary public datasets (seven pinned source files)** and **10,321,374 warehouse records** (from 113,122,765 scanned raw records).

## Datasets integrated

1. **REES46 Marketplace Clickstream (Oct + Nov 2019)** — `2019-Oct.csv.gz` + `2019-Nov.csv.gz`: 109,950,743 raw events scanned; deterministic 6.5% session-preserving sample (`7,149,352` events, `1,529,675` visits, `156,033` SCD Type 2 product versions across 61 days, preserving sessions crossing the Oct 31→Nov 1 boundary).
2. **ULB / Worldline Credit-Card Fraud** — `creditcard.csv`: `284,807` transactions, `492` frauds (2-day anonymized PCA baseline).
3. **IEEE-CIS / Vesta E-Commerce Fraud** — `ieee_train_transaction.csv` + `ieee_train_identity.csv`: `590,540` real-world CNP e-commerce transactions, `20,663` frauds, `144,233` identity/device records (`ProductCD`, `DeviceType`, `P_emaildomain`, `card1`–`card6`).
4. **Sparkov Credit-Card & Online Merchant** — `sparkov_transactions.parquet`: `1,296,675` calendar-dated transactions (`2019-01-01` to `2020-06-21`, including `139,179` rows overlapping REES46 Oct–Nov 2019 on conformed `dim_date`/`dim_time`), `7,506` frauds across `*_net` online and `*_pos` channels.
5. **OpenML 45955 Card Transdata** — `card_transdata.parquet`: `1,000,000` transactions, `87,403` frauds contrasting `online_order` vs. `used_chip` and `used_pin_number`.

## Quick live demo (works both with full DB and zero-download snapshot)

```bash
.venv/bin/python src/demo.py
.venv/bin/python src/demo.py --snapshot
.venv/bin/python src/demo.py --query 1
.venv/bin/python src/demo.py --query 6
.venv/bin/python src/demo.py --query 9
.venv/bin/python -m unittest discover -s tests -v
```

`src/demo.py` runs live SQL against `data/warehouse.duckdb` when present and automatically falls back to committed `results/` snapshots when run on a fresh `git clone` (no raw downloads required). See `docs/DEMO.md` for the full 8–10 minute live presentation guide and defense Q&A.

## Full end-to-end reproduction

```bash
.venv/bin/python src/run_pipeline.py
.venv/bin/python -m unittest discover -s tests -v
```

`src/run_pipeline.py` runs all 10 stages sequentially: `extract` → `stage` → `warehouse` → `features` → `benchmark` → `mine` → `audit_extra` → `evaluate` (bootstrap intervals, coalition Shapley attributions, and held-out actionable rule evaluation) → `figures` → `build_report`. Pass `--core-only` to stop after `mine.py`, or invoke individual scripts directly. An equivalent 10-task Airflow DAG is provided in `dags/final_pipeline.py`.

`src/extract.py` downloads any missing raw archives directly from the pinned publisher/mirror URLs (no Kaggle login required) and verifies all seven SHA-256 hashes. `src/stage.py` uses PySpark 3.5.7 when Java is present and automatically falls back to a schema-identical DuckDB staging pass when no local JVM is installed.

## Containerized execution (Docker / Docker Compose)

```bash
docker compose build
docker compose run --rm pipeline
docker compose --profile demo run --rm demo
docker compose --profile test run --rm test
```

## Report compilation

After `src/build_report.py` populates `report/main.tex` and `src/figures.py` writes the vector PDFs under `report/`, compile on any host with a TeX distribution (or Overleaf using the `report/` directory):

```bash
cd report && pdflatex -interaction=nonstopmode main.tex && pdflatex -interaction=nonstopmode main.tex
```
