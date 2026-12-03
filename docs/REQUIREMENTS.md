# Assignment coverage (Multi-Dataset Expansion)

This matrix distinguishes verified executed artifacts from items requiring external tooling (local TeX compilation) or team confirmation.

| Required item | Implemented evidence | Status |
|---|---|---|
| ≥5M raw records | `results/source_audit.json` and `results/warehouse_checks.json` record 109,950,743 REES46 raw rows (113,122,765 across all 5 sources) and 10,321,374 warehouse rows | Executed & verified |
| Multiple matched datasets | `docs/SOURCES.md`; `src/extract.py`; `src/stage.py`; `src/datasets.py` | Executed & verified |
| Multi-tier architecture | Raw → Parquet staging → DuckDB warehouse/marts → OLAP/features/models; `src/run_pipeline.py`; `dags/final_pipeline.py` | Executed & verified |
| ERD, conformed dimensions, and Bus Matrix | `report/erd.pdf`; `report/main.template.tex`; `sql/warehouse.sql` | Executed & verified |
| SCD Type 2 | Product versioning (151,579 products, 156,033 versions, 4,398 changed) and interval checks in `sql/warehouse.sql`, `src/warehouse.py` | Executed & verified |
| Automated ETL, deduplication, and anomaly audit | `src/run_pipeline.py` (10 stages) & `dags/final_pipeline.py`; source-key deduplication & reject tables in `sql/warehouse.sql`; row-level `quality_outlier_rows` and `quality_outlier_audit` (875,007 flagged, retained) | Executed & verified |
| Validation, imputation, and privacy | `src/stage.py`; train-only median imputers in `src/mine.py`; Sparkov PII stripping & SHA-256 hashing in staging | Executed & verified; source terms/course ethics approval require team confirmation |
| Before/after quality | `results/staging_quality.json`, `results/extra_quality.json`, `results/warehouse_checks.json`, and `Table I` in `report/main.tex` | Executed & verified |
| OLAP operations | `sql/q1`–`q9` cover roll-up, cube, drilldown (`GROUPING SETS`), pivot (`FILTER`), slice/dice, funnel, trend, and rank; `src/benchmark.py` verifies parity & 27 `EXPLAIN ANALYZE` plans | Executed & verified |
| Mining and feature engineering | `src/features.py`, `src/datasets.py`, `src/mine.py`; clustering (`MiniBatchKMeans`), `IsolationForest`, `LogisticRegression`, `RandomForest`, `HistGradientBoosting`, and baselines | Executed & verified |
| Tuning and cross-validation | Train-only 3-fold CV in `src/mine.py`; `results/model_tuning.csv` | Executed & verified |
| Evaluation diagnostics, SHAP & rules | `src/evaluate.py` produces bootstrap CIs (`fraud_bootstrap.json`), coalition Shapley values (`model_shap_summary.csv`), and held-out rule evaluation (`actionable_rules.csv`); `src/figures.py` emits all 11 plots including `shap_summary.pdf` | Executed & verified |
| Reproducibility and containerization | `Dockerfile`, `docker-compose.yml`, `requirements.txt`, `README.md`, `src/run_pipeline.py` (10-stage), `dags/final_pipeline.py` | Executed & verified (`itcs544-dw-dm:latest` built via `docker compose build`; `test` and `demo` containers pass) |
| Contract tests | `tests/test_contracts.py` | Executed & passing |
| Proposal, milestones, team assignments | `docs/PROJECT_PLAN.md`; `report/main.template.tex` | Assignment sheet specifies 2–3 students while draft lists 4–5 names; team must confirm final roster |
| Final report PDF compilation | `report/main.template.tex` & `report/main.tex` (with math formulations, Shapley, and actionable rules) | `report/main.tex` generated & linted; local PDF compilation requires TeX Live/MacTeX or Overleaf (no local `pdflatex` installed) |
