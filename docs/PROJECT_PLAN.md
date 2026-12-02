# Project design and execution plan

This document records the repository-supported design and proposed completion plan. Research questions below are working questions inferred from the implemented analyses; the team should confirm them before treating this as an approved proposal. Milestones are relative and proposed, not evidence that a course checkpoint was submitted.

## Working research questions

1. How do session-level behavioral clusters and unsupervised anomaly scores describe unusual browsing behavior in the unlabeled REES46 October–November clickstream?
2. How do supervised fraud classifiers compare with simple amount/price-ratio and Isolation Forest baselines across the four labeled transaction datasets under chronological or stratified held-out evaluation?
3. For the calendar-dated Sparkov data, do prior-transaction velocity and amount-deviation features add predictive value for fraud detection?
4. How do native DuckDB, secondary indexes, and date-partitioned Parquet compare on the project's nine OLAP queries while preserving result parity?

## Data, grain, and provenance

The project integrates five public datasets from seven pinned source files. The sources, fields, row counts, label availability, acquisition URLs, and known provenance limitations are cataloged in [`SOURCES.md`](SOURCES.md). REES46 is unlabeled and session-sampled from two months; the other four domains are labeled fraud benchmarks. User identities are not linked across source systems. The warehouse keeps fraud outcomes separate from explanatory fact rows.

Before treating a source as approved for a particular use, the project team must verify its current license/terms and any course ethics-review requirements. A deterministic hash is pseudonymization, not anonymization: it remains linkable within the dataset and must be protected accordingly.

## Architecture and data-quality controls

The reproducible flow is raw source files → typed staging → DuckDB multi-domain warehouse/data marts → OLAP and feature generation → clustering, anomaly detection, and fraud evaluation. Airflow provides an ordered, manually triggered six-task DAG; `src/run_pipeline.py` is the lightweight sequential runner. The warehouse uses source-keyed deduplication for REES46 (`source_key, source_row`), IEEE-CIS (`transaction_id`), and Sparkov (`trans_num`). Sources without a stable transaction identifier are not deduplicated by matching all feature values, because identical values can represent distinct real events.

After warehouse construction, `quality_outlier_audit` applies the 1.5×IQR fence to REES46 price, ULB/IEEE/Sparkov amount, and the OpenML purchase-price ratio. Outliers are flagged and counted in `quality_outlier_rows` and summarized in `quality_outlier_audit`, not deleted: high-value or unusual transactions can be genuine fraud observations. Invalid records and duplicate-key rows are separately retained in reject tables for audit. The build writes row counts, duplicate counts, outlier counts, missingness, and referential-integrity checks to its quality artifacts.

## Warehouse and OLAP operations

The warehouse is a conformed multi-domain dimensional model with facts, dimensions, shared date/time dimensions where calendar dates exist, product SCD Type 2 history, generated surrogate keys, and separate 1:1 fraud outcome tables. The logical/physical ERD and Bus Matrix remain in the final report.

The SQL examples demonstrate `ROLLUP` (Q1), `CUBE` (Q6), hierarchical drilldown with `GROUPING SETS` (Q7), event-type pivoting by conditional aggregation (Q8), and date/event/category slice-and-dice (Q9). Q2–Q5 retain funnel, trend, ranking, and session-analysis examples. The benchmark runner measures every query under native, indexed, and date-partitioned Parquet strategies, checks row-result hashes for parity, and records query plans and timings.

## Mining and evaluation protocol

Session-level MiniBatchKMeans selects `k` using validation Silhouette; Isolation Forest is fit on the training period and uses a training-only score threshold. Unlabeled clickstream alert counts are workload estimates, not fraud metrics.

For labeled fraud, preprocessing is fit on training rows only. Logistic-regression `C` is selected among 0.1, 1, and 10 using three-fold cross-validation on training data (time-series folds for chronologically ordered sources; stratified folds for the stratified OpenML split). The validation set selects the operating threshold; the test set is reserved for final average precision, ROC-AUC, precision, recall, F1, and confusion-matrix measurements. Random Forest, HistGradientBoosting, and Isolation Forest retain fixed documented settings as comparison models. The run emits per-model training latency, logistic-regression CV scores, and measured fit times at 25%, 50%, and 100% of each training split; these scaling timings are single-host measurements, not cluster throughput claims.

## Privacy, ethics, and limitations

Public availability does not itself establish permission for every reuse. Confirm source terms and institution/course ethics requirements before submission. The Sparkov card number is hashed to support within-source grouping; deterministic hashes can remain linkable and are not a guarantee of anonymity. Direct names, street address, and date of birth are omitted from the staged analytical output. Avoid publishing row-level artifacts that could expose sensitive or identifying behavior. REES46 has no ground-truth fraud labels, and simulated datasets do not substitute for production validation.

The following course-stated deadlines were supplied by the user and have passed. Their listing does not establish that any deliverable was submitted or accepted. Additional dates below are proposed planning targets only.

| Milestone | Proposed deliverable | Proposed target date | Actual completion/submission |
|---|---|---|---|
| M1: proposal approval | Confirm research questions, source terms, ethics plan, schema, team roles, dates | 2026-09-01 (course-stated; past) | To be confirmed by team |
| M2: data and warehouse | Reproducible extraction/staging, quality audit, ERD, Bus Matrix, warehouse checks | 2026-09-22 (proposed planning date; past) | Repository has implementation artifacts; course submission status unknown |
| M3: progress review | ETL/cleaning metrics, nine OLAP timings/plans, initial EDA/mining results | 2026-10-13 (course-stated; past) | Repository has technical artifacts; checkpoint submission status unknown |
| M4: final experiments | Train-only tuning/CV, held-out metrics, diagnostics, runtime/scaling results | 2026-11-03 (proposed planning date; past) | Re-run and review generated results; completion status unknown |
| M5a: presentation | Presentation and demo | 2026-11-17 (course-stated; past) | Team must confirm submission/delivery |
| M5b: final delivery | Final report and repository | 2026-11-30 (course-stated; past) | Team must confirm submission and acceptance |

## Team responsibilities

This is a proposed work allocation requested by the user, not evidence that the team has approved or completed the assignments. It is organized by project workstream rather than assumed individual expertise. Student identifiers are omitted because they are not needed for this plan.

| Workstream | Assigned member(s) | Proposed responsibility | Due date |
|---|---|---|---|
| Data provenance, extraction, staging, and ethics review | Khon Cho Thar Byin | Proposed: document source terms and review extraction, staging, and ethics checklist | 2026-09-22 (proposed; past) |
| Warehouse model, ETL, and quality | Chuchan Ou | Proposed: review warehouse constraints, deduplication, and quality outputs | 2026-09-22 (proposed; past) |
| OLAP evaluation | Aye Myo Myat | Proposed: validate query behavior, parity, plans, and timing comparisons | 2026-10-13 (course-stated; past) |
| Mining and experiment analysis | Aung Ko Ko Min | Proposed: run baselines/CV, summarize held-out metrics, and review diagnostics | 2026-11-03 (proposed; past) |
| Report, presentation, and reproduction check | Aekyia (name as provided; full name to confirm) | Proposed: coordinate report/presentation assembly and clean reproduction check | 2026-11-17 presentation; 2026-11-30 report/repository (course-stated; past) |
