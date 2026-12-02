# Assignment coverage (Multi-Dataset Expansion)

| Required item | Implemented evidence | Status |
|---|---|---|
| ≥5M raw records | 109,950,743 REES46 Oct+Nov events scanned → 7,149,352 sampled clickstream events + 3,172,022 labeled fraud records (10,321,374 total warehouse rows) | Executed |
| Multiple matched datasets | 5 datasets (7 source files): REES46 Oct 2019, REES46 Nov 2019, ULB/Worldline, IEEE-CIS Vesta E-Commerce, Sparkov Card & Online Merchant, OpenML 45955 Card Transdata | Executed |
| Multi-tier architecture | Raw → Staging (PySpark primary / DuckDB fallback) → DuckDB 5-domain warehouse → OLAP/features/models | Executed locally |
| Full logical/physical ERD | `report/erd.pdf` (`erd.png`) and complete `sql/warehouse.sql` | Complete |
| Conformed dimensions & bus matrix | Shared `dim_source`, conformed `dim_date` (537 dates) & `dim_time` across REES46 and Sparkov; separated 1:1 fraud outcome tables | Complete |
| SCD Type 2 | 156,033 observed product versions across 151,579 products (4,398 multi-version products), temporal-pair interval validation | Executed |
| Automated ETL | Six-step Airflow DAG (`dags/phase2_pipeline.py`) and sequential runner (`src/run_pipeline.py`) | Updated |
| Validation/imputation/privacy | Explicit missingness flags; `Unknown` members; Sparkov PII stripped & `cc_num` SHA-256 hashed + Haversine distance | Executed |
| Before/after quality | `staging_quality.json`, `extra_quality.json`, `warehouse_checks.json` | Measured |
| Five complex OLAP queries | `q1`–`q5` across Oct–Nov 2019, 3 physical strategies, 45 timed SELECTs, query plans and SHA-256 parity hashes | Measured |
| Mining & feature engineering | 18 session features + Sparkov rolling 1h/24h velocity/z-score + IEEE-CIS CNP features + OpenML behavioral features | Executed |
| Multi-source fraud benchmarks | Isolation Forest, Logistic Regression, Random Forest, HistGradientBoosting, and naive baselines across all 4 labeled datasets + bootstrap CIs | Measured |
| Contract tests | `tests/test_contracts.py` (boundary, SCD tie-break, multi-source integrity/splits, OLAP parity) | Passing |
