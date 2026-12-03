# Live Demonstration & Defense Guide (8–10 Minutes)

`src/demo.py` automatically detects `data/warehouse.duckdb` for **Live Warehouse Mode** and seamlessly falls back to **Zero-Download Snapshot Mode** (using committed artifacts in `results/`) when run on a fresh `git clone`—or when invoked with `--snapshot`.

---

## Pre-Demo Verification Checklist (30 Seconds)

Run these commands before the presentation to confirm a clean environment:

```bash
# 1. Verify contract tests pass
.venv/bin/python -m unittest discover -s tests -v

# 2. Verify full live demo output
.venv/bin/python src/demo.py

# 3. Verify Docker Compose demo (if Docker is running)
docker compose --profile demo run --rm demo python src/demo.py --query 9
```

---

## Minute-by-Minute Live Presentation Script

### 1. Multi-Dataset Rationale & Architecture (0:00–1:30)
- **Files to open**: `report/sources_overview.pdf` (or top table in `docs/SOURCES.md`) and `report/erd.pdf`
- **Quick 5-source slide summary**:
  - **REES46 Oct+Nov 2019** (`109.95M` raw → `7.15M` sampled, `61` days): Unlabeled clickstream; SCD2 catalog + OLAP Q1–Q9 + session clustering/anomaly triage.
  - **ULB / Worldline** (`284,807` rows, `492` frauds, `2` days): Anonymized PCA baseline continuity.
  - **IEEE-CIS / Vesta** (`590,540` rows, `20,663` frauds, `~182` days): Real-world CNP e-commerce drift & device/email semantics.
  - **Sparkov Merchant** (`1,296,675` rows, `7,506` frauds, `2019-01`–`2020-06`): Overlaps Oct–Nov 2019 (`139,179` rows) on conformed `dim_date`/`dim_time`; `*_net` vs `*_pos` & rolling velocity.
  - **OpenML 45955** (`1,000,000` rows, `87,403` frauds): `online_order` vs `used_chip`/`used_pin_number` security controls & exact Shapley.
- **Talking points**:
  - Our Phase 2 prototype coupled unlabeled 1-month REES46 clickstreams with a 2-day anonymized ULB card dataset.
  - We expanded to **5 complementary datasets (7 SHA-256 pinned files, 113.12M raw rows → 10.32M warehouse rows)**:
    1. **REES46 Oct+Nov 2019** (`109.95M` raw → `7.15M` deterministic 6.5% session-sampled events across 61 days, fixing month-boundary truncation).
    2. **ULB / Worldline** (`284,807` rows, `492` frauds, 2-day PCA baseline).
    3. **IEEE-CIS / Vesta** (`590,540` rows, `20,663` frauds, 182-day real-world CNP e-commerce with `ProductCD`, device, email).
    4. **Sparkov Merchant** (`1,296,675` rows, `7,506` frauds, `2019-01`–`2020-06` overlapping Oct–Nov 2019 on conformed `dim_date`/`dim_time`, separating `*_net` online vs. `*_pos`).
    5. **OpenML 45955** (`1,000,000` rows, `87,403` frauds, `online_order` vs. chip/PIN behavioral flags).
  - Emphasize: **No synthetic cross-source user joins are fabricated**; fraud targets live in separated 1:1 outcome tables.

### 2. Live Warehouse, SCD Type 2 & Quality Gates (1:30–3:30)
- **Command to run live**:
  ```bash
  .venv/bin/python src/demo.py
  ```
- **What to point out in terminal output**:
  - **Section 1 (`dim_source` & `warehouse_checks.json`)**: `7,149,352` events, `1,529,675` visits, `156,033` product versions across `151,579` products, `0` orphan FKs, `0` SCD errors.
  - **Section 2 (SCD Type 2 & 1.5×IQR Outlier Audit)**: Point to the multi-version `dim_product` example showing non-overlapping `(effective_ts, expiry_ts)` intervals, and `875,007` extreme-amount outliers **flagged in `quality_outlier_audit` rather than deleted** because fraud often occurs in tail amounts.
  - Mention `results/extra_quality.json`: **7 sessions crossing Oct 31→Nov 1 midnight preserved intact**; **139,179 Sparkov rows overlapping REES46 Oct–Nov 2019**; Sparkov direct PII (`cc_num`, names, street, DOB) dropped during staging and replaced with SHA-256 `cardholder_hash` and Haversine `distance_km`.

### 3. Live OLAP Queries & Storage Strategy Trade-Offs (3:30–5:30)
- **Commands to run live**:
  ```bash
  .venv/bin/python src/demo.py --query 1
  .venv/bin/python src/demo.py --query 6
  .venv/bin/python src/demo.py --query 9
  ```
- **What to point out**:
  - All **9 OLAP queries** (`ROLLUP` Q1, funnel Q2, trend Q3, ranks Q4–Q5, `CUBE` Q6, `GROUPING SETS` drilldown Q7, conditional-aggregation `FILTER` pivot Q8, slice/dice Q9) achieve **exact SHA-256 parity** across `native`, `secondary_indexes`, and `date_partitioned_parquet`.
  - Contrast Q9 vs. Q6 (`results/q9_slice_dice_date_partitioned_parquet_plan.txt`): on narrow 2-day predicates, Hive date-partitioned Parquet prunes to `Scanning Files: 2/61` (`13.5 ms` vs. `18.9 ms` native), whereas on full 61-day `CUBE` (Q6) or `ROLLUP` (Q1), opening 61 ZSTD files makes Parquet slower (`582.6 ms` vs. `313.8 ms` native). Secondary ART indexes do not beat DuckDB's columnar vectorized scans on wide aggregates.

### 4. Fraud Benchmarks, Shapley Attributions & Business Rules (5:30–8:00)
- **Files / terminal sections to highlight**:
  - Sections 4–6 of `.venv/bin/python src/demo.py` plus figures `report/pr_multi.pdf`, `report/confusion_matrices.pdf`, `report/shap_summary.pdf`, and `report/model_loss_curves.pdf`.
- **Key insights**:
  - Supervised ensembles beat Isolation Forest (`AP 0.048–0.150`) and naive baselines across every dataset.
  - **Real-world temporal drift vs. simulation**: IEEE-CIS drops from validation AP `0.545` to test AP `0.443` over 182 days (and desktop with identity reaches `0.728` vs. `0.117` when device identity is missing), whereas Sparkov longitudinal rolling 1h/24h velocity and trailing-10 amount z-scores lift HistGradientBoosting to `0.965` AP (`0.980` on `*_net`).
  - **Shapley & Actionable Rules**: Point to `log1p_purchase_price_ratio`, `online_order`, `log1p_amount`, `C1`/`C5`/`C13`/`C14`, and `V14`/`V12` driving predictions, translating into held-out rules such as `V14 <= -3.0 AND V12 <= -2.5` (`96.2%` precision, `730.3x` lift) and `online_order == 1 AND ratio >= 4.0` (`90.3%` precision, `10.3x` lift).

### 5. Reproducibility, Containerization & Tests (8:00–9:30)
- **Show files & commands**:
  - Single-command pipeline: `python src/run_pipeline.py` (all 10 stages, PySpark primary with DuckDB fallback if Java is absent).
  - Airflow DAG: `dags/final_pipeline.py` (`itcs544_final_pipeline`).
  - Docker Compose: `docker compose --profile test run --rm test` (runs OpenJDK + PySpark + DuckDB + scikit-learn in container and passes all 6 contract tests).

---

## Anticipated Instructor Defense Q&A

1. **Q: Why not join REES46 clickstreams directly to ULB or IEEE-CIS by user?**
   - *A*: They are independent public releases from different platforms, countries, and years (ULB 2013, REES46 2019). Fabricating synthetic user links would violate data provenance. Instead, we conform shared calendar/time dimensions (`dim_date`, `dim_time`) between REES46 and Sparkov and isolate fraud targets in 1:1 outcome tables.
2. **Q: Why flag 1.5×IQR outliers instead of dropping them?**
   - *A*: Fraudulent transactions frequently appear in extreme amount tails. Deleting 875k IQR outliers would distort fraud prevalence and discard real signal; we audit them in `quality_outlier_audit` / `quality_outlier_rows` while retaining valid non-negative rows.
3. **Q: Why did `stage.py` fall back to DuckDB on macOS while Docker uses PySpark?**
   - *A*: `src/stage.py` checks `_java_available()` and executes PySpark 3.5.7 when a JVM is installed (as verified inside our `Dockerfile` with `default-jre-headless`), falling back to a schema-identical DuckDB staging pass on hosts without Java.
4. **Q: Why is IEEE-CIS AP (`0.443`) lower than Sparkov (`0.965`) or OpenML (`1.000`)?**
   - *A*: IEEE-CIS reflects real-world 182-day e-commerce concept drift and ~76% missing device identity (`DeviceType='Unknown'`), whereas Sparkov and OpenML are simulated/synthetic benchmarks with cleaner behavioral separations.
