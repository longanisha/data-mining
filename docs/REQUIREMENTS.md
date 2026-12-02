# Assignment coverage (Multi-Dataset Expansion)

This matrix distinguishes code paths from historical generated artifacts. Raw inputs are not present in the checkout, so changes that require rebuilding the warehouse, rerunning models, regenerating figures, or compiling the report are implemented but not newly executed here.

| Required item | Implemented evidence | Status |
|---|---|---|
| ≥5M raw records | Existing `results/source_audit.json` and `results/warehouse_checks.json` record a previous run with 109,950,743 REES46 rows scanned and 10,321,374 warehouse rows | Previously measured; rerun after ETL changes |
| Multiple matched datasets | `SOURCES.md`; `src/extract.py`; `src/stage.py` | Implemented; prior-run source counts need refresh |
| Multi-tier architecture | Raw → staging → DuckDB warehouse/marts → OLAP/features/models; `src/run_pipeline.py`; `dags/phase2_pipeline.py` | Implemented |
| ERD, conformed dimensions, and Bus Matrix | `report/erd.pdf`; `report/main.template.tex`; `sql/warehouse.sql` | Implemented artifacts; report has not been regenerated |
| SCD Type 2 | Product versioning and interval checks in `sql/warehouse.sql`, `src/warehouse.py` | Implemented; prior-run counts in report need refresh |
| Automated ETL, deduplication, and anomaly audit | Airflow/sequential runners; stable-source-key deduplication and duplicate reject tables in `sql/warehouse.sql`; row-level `quality_outlier_rows` and summary `quality_outlier_audit` | Implemented for stable keys; run against raw data to measure counts |
| Validation, imputation, and privacy | `src/stage.py`; training-only imputers in `src/mine.py`; Sparkov PII stripping and hashing in staging | Implemented; source terms and course ethics approval require team confirmation |
| Before/after quality | `results/staging_quality.json`, `results/extra_quality.json`, `results/warehouse_checks.json` | Prior-run artifacts; refresh after deduplication changes |
| OLAP operations | `sql/q1`–`q9` cover roll-up, cube, drilldown, pivot, slice/dice, and related analyses; `src/benchmark.py` discovers all query files; `src/demo.py` accepts 1–9 | Nine-query SQL tested; timing, plan, and parity artifacts still need regeneration (checked-in snapshot covers five) |
| Mining and feature engineering | `src/features.py`, `src/mine.py`; clustering, Isolation Forest, logistic regression, Random Forest, HistGradientBoosting, and baselines | Implemented; checked-in scores predate new tuning |
| Tuning and cross-validation | Train-only three-fold logistic-regression search in `src/mine.py`; CV artifact output `results/model_tuning.csv` | Implemented; new empirical results require rerun |
| Evaluation diagnostics and interpretation | `src/figures.py` emits confusion matrices, loss curves, tuning/scaling/latency plots, and RF impurity-importance plots; `report/main.template.tex` references them | Generation code implemented; plots/report require a fresh full run; RF importance is not SHAP |
| Reproducibility and containerization | `Dockerfile`, `requirements.txt`, README reproduction commands, `src/run_pipeline.py` | Repository instructions/configuration present; clean Docker reproduction not verified in this review |
| Contract tests | `tests/test_contracts.py` | 5 tests pass in the current checkout |
| Proposal, milestones, team assignments | `docs/PROJECT_PLAN.md` | Draft scaffold and proposed work allocation use the member names supplied by the user; team approval and actual completion status remain unconfirmed; course-stated deadlines are recorded as past |
| Progress/final report, presentation, course submission | `report/main.template.tex`, `report/main.tex`, repository artifacts | Course deadlines supplied by the user: proposal 2026-09-01, progress report 2026-10-13, presentation 2026-11-17, final report/repository 2026-11-30 (all past). Submission, presentation/demo delivery, ethics approval, and instructor acceptance remain unverified |
