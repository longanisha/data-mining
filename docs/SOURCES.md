# Dataset provenance and permitted use

This multi-source analytical warehouse integrates **five complementary public datasets (seven pinned source files)** covering both large-scale multi-month e-commerce behavioral clickstreams and four distinct labeled transaction-fraud benchmarks.

## Quick Comparison (5 Sources)

| Dataset | Scale & Time Span | Labels & Key Features | Role in Warehouse & Mining |
|---|---|---|---|
| **REES46 Clickstream** | `109,950,743` raw → `7,149,352` sampled (`1,529,675` visits); `61` days (`2019-10-01`–`2019-11-30`) | **Unlabeled**; `view`/`cart`/`purchase`, `price`, `category_code`, `brand`, `user_session` | Core behavioral fact (`fact_event`), SCD Type 2 catalog (`156,033` versions), OLAP Q1–Q9, session clustering & anomaly triage |
| **ULB / Worldline Card** | `284,807` transactions; `~48 hours` (2 days) | **`492` frauds (`0.173%`)**; anonymized `V1`–`V28` PCA, `Time`, `Amount` | Phase 2 baseline continuity (`fact_card_transaction` + separated `card_outcome`) |
| **IEEE-CIS / Vesta E-Comm.** | `590,540` checkouts (`144,233` w/ identity); `~182 days` | **`20,663` frauds (`3.50%`)**; `ProductCD`, `DeviceType`/`Info`, email domains, `card1`–`card6`, `C/D/M/id/V` | Real-world CNP e-commerce temporal drift & device-identity subgroup benchmark (`fact_ieee_transaction`) |
| **Sparkov Merchant** | `1,296,675` transactions; `2019-01-01`–`2020-06-21` (`139,179` overlap Oct–Nov 2019) | **`7,506` frauds (`0.579%`)**; `*_net` online vs `*_pos`, `distance_km`, PII hashed | Conformed `dim_date`/`dim_time` partner to REES46; longitudinal `1h`/`24h` velocity & z-score benchmark (`fact_merchant_transaction`) |
| **OpenML 45955 Transdata** | `1,000,000` transactions; static behavioral snapshot | **`87,403` frauds (`8.74%`)**; `online_order`, `used_chip`, `used_pin_number`, `ratio_to_median_purchase_price` | Online-order vs. chip/PIN control contrast & exact $2^7$ Shapley attribution benchmark (`fact_card_behavior`) |

**Total:** `113,122,765` raw records scanned → `10,321,374` warehouse fact records across `6` governed `dim_source` entries (`0` fabricated cross-source user joins).

## 1. REES46 Marketplace Clickstream (October & November 2019)
- Publisher: REES46; official catalog https://data.rees46.com/ and https://rees46.com/en/datasets
- Direct files:
  - `2019-Oct.csv.gz`: https://data.rees46.com/datasets/marketplace/2019-Oct.csv.gz (42,448,764 raw events)
  - `2019-Nov.csv.gz`: https://data.rees46.com/datasets/marketplace/2019-Nov.csv.gz (67,501,979 raw events)
- Audited combined raw events: 109,950,743 across 61 consecutive days (October 1–November 30, 2019), addressing single-month session truncation.
- Project input: deterministic session-preserving 6.5% hash bucket sample (`crc32(user_id|user_session) % 1000 < 65`), 7,149,352 events (2,760,346 in October; 4,389,006 in November); 12 events missing user/session identifiers excluded before selection.
- Observed event types: `view` (104,335,509 raw), `cart` (3,955,446 raw), `purchase` (1,659,788 raw).
- Fields: `event_time`, `event_type`, `product_id`, `category_id`, `category_code`, `brand`, `price`, `user_id`, `user_session`. Unlabeled (`labels_available = false`).

## 2. ULB / Worldline Credit Card Fraud Detection (September 2013)
- Original dataset: https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud
- TensorFlow provenance mirror: https://www.tensorflow.org/tutorials/structured_data/imbalanced_data
- Direct file (`creditcard.csv`): https://storage.googleapis.com/download.tensorflow.org/data/creditcard.csv
- Audited: 284,807 transactions, 492 fraud labels (0.1727%), spanning ~2 days of anonymized European cardholder activity (`V1`–`V28` PCA components, elapsed `Time`, `Amount`, binary `Class`).

## 3. IEEE-CIS / Vesta E-Commerce Fraud Detection
- Original competition: IEEE-CIS / Vesta Corporation real-world online card-not-present (CNP) e-commerce transactions (https://www.kaggle.com/c/ieee-fraud-detection).
- Direct unauthenticated mirror:
  - `ieee_train_transaction.csv`: https://huggingface.co/datasets/aliceczr/ieee-fraud-detection/resolve/main/train_transaction.csv
  - `ieee_train_identity.csv`: https://huggingface.co/datasets/aliceczr/ieee-fraud-detection/resolve/main/train_identity.csv
- Audited: 590,540 labeled e-commerce transactions, 20,663 fraud labels (3.499%) spanning ~182 days (`TransactionDT` 86,400–15,811,131 s), with 144,233 joined device/identity records (`DeviceType`, `DeviceInfo`, `id_01`–`id_38`), `ProductCD` (`W`, `C`, `R`, `H`, `S`), card network/type (`card1`–`card6`), billing region (`addr1`–`addr2`), and purchaser/recipient email domains (`P_emaildomain`, `R_emaildomain`).

## 4. Sparkov Simulated Credit Card & Online-Merchant Transactions (2019–2020)
- Generator provenance: Brandon Harris, Sparkov Data Generation (https://github.com/namebrandon/Sparkov).
- Direct Parquet mirror (`sparkov_transactions.parquet`): https://huggingface.co/datasets/alenc123/credit-card-fraud/resolve/main/credit_card_transactions.parquet
- Audited: 1,296,675 calendar-dated transactions, 7,506 fraud labels (0.579%), spanning `2019-01-01` to `2020-06-21` (including 139,179 transactions directly overlapping REES46 Oct–Nov 2019 on the conformed `dim_date`/`dim_time` dimensions), across 983 cardholders, 693 merchants, and 14 categories explicitly separating online e-commerce (`shopping_net`, `misc_net`, `grocery_net` — 206,282 rows) from physical point-of-sale (`*_pos`).
- Privacy: direct PII (`cc_num`, `first`, `last`, `street`, `dob`) is dropped during staging; only SHA-256 `cardholder_hash`, city/state, and Haversine customer-to-merchant distance (`distance_km`) are retained.

## 5. OpenML 45955 Card Transdata (Online-Order vs. Chip/PIN Behavioral Benchmark)
- Provenance: OpenML ID 45955 (`Credit_Card_Fraud_` / `card_transdata.csv`, https://www.openml.org/d/45955).
- Direct Parquet download (`card_transdata.parquet`): https://openml.org/datasets/0004/45955/dataset_45955.pq
- Audited: 1,000,000 labeled transactions, 87,403 fraud labels (8.740%), explicitly capturing channel and card-security controls (`online_order`, `used_chip`, `used_pin_number`, `repeat_retailer`) alongside `distance_from_home`, `distance_from_last_transaction`, and `ratio_to_median_purchase_price`.

`results/source_audit.json` records exact byte counts, download URLs, and SHA-256 hashes for all seven raw files. Raw archives are excluded from distributable artifacts; rerun `src/extract.py` to reacquire and verify them. No cross-source entity/user linkage is fabricated across datasets.
