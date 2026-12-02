-- Executed analytical warehouse: DuckDB. Multi-source domains share conformed calendar/source dimensions without inventing cross-source user links.
CREATE TABLE dim_source(
    source_key INTEGER PRIMARY KEY,
    name VARCHAR,
    grain VARCHAR,
    labels_available BOOLEAN
);
INSERT INTO dim_source VALUES
    (1, 'REES46 October 2019', 'observed clickstream event', false),
    (2, 'ULB Worldline', 'anonymized card transaction (2-day PCA)', true),
    (3, 'REES46 November 2019', 'observed clickstream event', false),
    (4, 'IEEE-CIS Vesta E-Commerce', 'online CNP checkout transaction', true),
    (5, 'Sparkov Card & Online Merchant', 'calendar-dated merchant transaction', true),
    (6, 'OpenML 45955 Card Transdata', 'online vs chip/PIN behavioral transaction', true);

-- Stage clickstream events and quarantine any invalid records.
CREATE TEMP TABLE e_ranked AS
SELECT source_key, source_row, source_event_id, event_ts, event_type, product_id,
       coalesce(category_id, -1) AS category_id, category_code, brand, price,
       user_id, user_session, brand_missing, category_missing,
       row_number() OVER (PARTITION BY source_key, source_row ORDER BY source_event_id) AS source_rank
FROM read_parquet('data/staging/events/*.parquet')
WHERE is_valid;

CREATE TABLE rejected_events AS
SELECT * FROM read_parquet('data/staging/events/*.parquet') WHERE NOT is_valid;
CREATE TABLE rejected_duplicate_events AS SELECT * EXCLUDE (source_rank) FROM e_ranked WHERE source_rank > 1;
CREATE TEMP TABLE e AS SELECT * EXCLUDE (source_rank) FROM e_ranked WHERE source_rank = 1;

-- Stage calendar-dated Sparkov transactions to conform calendar dimensions.
CREATE TEMP TABLE sp_ranked AS
SELECT *, row_number() OVER (PARTITION BY trans_num ORDER BY unix_time, trans_ts) AS source_rank
FROM read_parquet('data/staging/sparkov/*.parquet') WHERE is_valid;
CREATE TABLE rejected_sparkov AS
SELECT * FROM read_parquet('data/staging/sparkov/*.parquet') WHERE NOT is_valid;
CREATE TABLE rejected_duplicate_sparkov AS SELECT * EXCLUDE (source_rank) FROM sp_ranked WHERE source_rank > 1;
CREATE TEMP TABLE sp AS SELECT * EXCLUDE (source_rank) FROM sp_ranked WHERE source_rank = 1;

-- Version product descriptive state in observed event order across Oct+Nov 2019.
CREATE TEMP TABLE changes AS
SELECT *,
       CASE WHEN lag(struct_pack(c:=category_id, n:=category_code, b:=brand)) OVER win1
            IS DISTINCT FROM struct_pack(c:=category_id, n:=category_code, b:=brand)
            THEN 1 ELSE 0 END AS change_flag
FROM e
WINDOW win1 AS (PARTITION BY product_id ORDER BY event_ts, source_event_id);

CREATE TEMP TABLE ev AS
SELECT *,
       sum(change_flag) OVER (PARTITION BY product_id ORDER BY event_ts, source_event_id ROWS UNBOUNDED PRECEDING)::BIGINT AS product_version
FROM changes;

CREATE TABLE dim_category_group(group_key BIGINT PRIMARY KEY, group_name VARCHAR UNIQUE);
INSERT INTO dim_category_group
SELECT row_number() OVER (ORDER BY g), g
FROM (SELECT DISTINCT split_part(category_code, '.', 1) AS g FROM ev);

CREATE TABLE dim_category(
    category_key BIGINT PRIMARY KEY,
    source_category_id BIGINT,
    category_code VARCHAR,
    group_key BIGINT REFERENCES dim_category_group(group_key)
);
INSERT INTO dim_category
SELECT row_number() OVER (ORDER BY category_id, category_code), category_id, category_code, g.group_key
FROM (SELECT DISTINCT category_id, category_code FROM ev) c
JOIN dim_category_group g ON g.group_name = split_part(c.category_code, '.', 1);

CREATE TABLE dim_brand(brand_key BIGINT PRIMARY KEY, brand_name VARCHAR UNIQUE);
INSERT INTO dim_brand
SELECT row_number() OVER (ORDER BY brand), brand
FROM (SELECT DISTINCT brand FROM ev);

CREATE TABLE dim_product(
    product_key BIGINT PRIMARY KEY,
    source_key INTEGER REFERENCES dim_source(source_key),
    product_id BIGINT,
    product_version BIGINT,
    category_key BIGINT REFERENCES dim_category(category_key),
    brand_key BIGINT REFERENCES dim_brand(brand_key),
    effective_ts TIMESTAMP,
    effective_event_id BIGINT,
    expiry_ts TIMESTAMP,
    expiry_event_id BIGINT,
    is_current BOOLEAN,
    UNIQUE(product_id, product_version)
);
INSERT INTO dim_product
WITH states AS (
    SELECT product_id, product_version, category_id, category_code, brand,
           min(event_ts) AS start_ts,
           arg_min(source_event_id, struct_pack(t:=event_ts, r:=source_event_id)) AS start_row,
           arg_min(source_key, struct_pack(t:=event_ts, r:=source_event_id)) AS first_source_key
    FROM ev
    GROUP BY product_id, product_version, category_id, category_code, brand
),
validity AS (
    SELECT *, lead(start_ts) OVER win2 AS end_ts, lead(start_row) OVER win2 AS end_row
    FROM states
    WINDOW win2 AS (PARTITION BY product_id ORDER BY product_version)
)
SELECT row_number() OVER (ORDER BY product_id, product_version),
       v.first_source_key, v.product_id, v.product_version, c.category_key, b.brand_key,
       v.start_ts, v.start_row, v.end_ts, v.end_row, v.end_ts IS NULL
FROM validity v
JOIN dim_category c ON v.category_id = c.source_category_id AND v.category_code = c.category_code
JOIN dim_brand b ON b.brand_name = v.brand;

CREATE TABLE dim_user(
    user_key BIGINT PRIMARY KEY,
    source_key INTEGER REFERENCES dim_source(source_key),
    user_id BIGINT UNIQUE
);
INSERT INTO dim_user
SELECT row_number() OVER (ORDER BY user_id), min(source_key), user_id
FROM ev
GROUP BY user_id;

CREATE TEMP TABLE gaps AS
SELECT *,
       epoch(event_ts - lag(event_ts) OVER win3) AS gap,
       CASE WHEN lag(product_id) OVER win3 = product_id
             AND lag(event_type) OVER win3 = event_type
             AND lag(event_ts) OVER win3 = event_ts THEN 1 ELSE 0 END AS repeated_same_second
FROM ev
WINDOW win3 AS (PARTITION BY user_id, user_session ORDER BY event_ts, source_event_id);

CREATE TEMP TABLE visits AS
SELECT *,
       sum(CASE WHEN gap IS NULL OR gap > 1800 THEN 1 ELSE 0 END)
           OVER (PARTITION BY user_id, user_session ORDER BY event_ts, source_event_id ROWS UNBOUNDED PRECEDING)::BIGINT AS visit_no
FROM gaps;

CREATE TABLE dim_session(
    session_key BIGINT PRIMARY KEY,
    user_key BIGINT REFERENCES dim_user(user_key),
    source_session_id VARCHAR,
    visit_no BIGINT,
    start_ts TIMESTAMP,
    end_ts TIMESTAMP,
    UNIQUE(user_key, source_session_id, visit_no)
);
INSERT INTO dim_session
SELECT row_number() OVER (ORDER BY v.user_id, v.user_session, v.visit_no),
       u.user_key, v.user_session, v.visit_no, min(v.event_ts), max(v.event_ts)
FROM visits v
JOIN dim_user u ON u.user_id = v.user_id
GROUP BY v.user_id, u.user_key, v.user_session, v.visit_no;

-- Conformed calendar and minute-of-day dimensions shared across clickstream and Sparkov merchant domains.
CREATE TABLE dim_date(
    date_key INTEGER PRIMARY KEY,
    calendar_date DATE UNIQUE,
    year INTEGER,
    month INTEGER,
    day INTEGER,
    iso_week INTEGER,
    weekday INTEGER
);
INSERT INTO dim_date
SELECT strftime(d, '%Y%m%d')::INTEGER, d, year(d), month(d), day(d), week(d), isodow(d)
FROM (
    SELECT DISTINCT event_ts::DATE AS d FROM ev
    UNION
    SELECT DISTINCT trans_ts::DATE AS d FROM sp
);

CREATE TABLE dim_time(time_key INTEGER PRIMARY KEY, hour INTEGER, minute INTEGER);
INSERT INTO dim_time SELECT i, i // 60, i % 60 FROM range(1440) t(i);

CREATE TABLE dim_event_type(event_type_key INTEGER PRIMARY KEY, event_type VARCHAR UNIQUE);
INSERT INTO dim_event_type VALUES (1, 'view'), (2, 'cart'), (3, 'purchase'), (4, 'remove_from_cart');

CREATE TABLE fact_event(
    source_event_id BIGINT PRIMARY KEY,
    source_key INTEGER REFERENCES dim_source(source_key),
    event_ts TIMESTAMP,
    event_date DATE,
    date_key INTEGER REFERENCES dim_date(date_key),
    time_key INTEGER REFERENCES dim_time(time_key),
    event_type_key INTEGER REFERENCES dim_event_type(event_type_key),
    product_key BIGINT REFERENCES dim_product(product_key),
    session_key BIGINT REFERENCES dim_session(session_key),
    price DECIMAL(18,2),
    brand_missing BOOLEAN,
    category_missing BOOLEAN,
    gap_seconds DOUBLE,
    repeated_same_second INTEGER,
    CHECK(price >= 0)
);
INSERT INTO fact_event
SELECT v.source_event_id, v.source_key, v.event_ts, v.event_ts::DATE,
       strftime(v.event_ts, '%Y%m%d')::INTEGER,
       hour(v.event_ts) * 60 + minute(v.event_ts),
       t.event_type_key, p.product_key, s.session_key,
       v.price, v.brand_missing, v.category_missing,
       CASE WHEN v.gap > 1800 THEN NULL ELSE v.gap END,
       v.repeated_same_second
FROM visits v
JOIN dim_product p USING (product_id, product_version)
JOIN dim_user u ON u.user_id = v.user_id
JOIN dim_session s ON s.user_key = u.user_key AND s.source_session_id = v.user_session AND s.visit_no = v.visit_no
JOIN dim_event_type t ON t.event_type = v.event_type;

-- Domain 2: ULB/Worldline anonymized 2-day card transactions.
CREATE TABLE dim_elapsed_period(period_key INTEGER PRIMARY KEY, relative_day INTEGER, hour_in_day INTEGER);
INSERT INTO dim_elapsed_period SELECT i + 1, i // 24, i % 24 FROM range(49) t(i);

CREATE TABLE fact_card_transaction(
    transaction_key BIGINT PRIMARY KEY,
    source_key INTEGER REFERENCES dim_source(source_key),
    elapsed_seconds DOUBLE,
    period_key INTEGER REFERENCES dim_elapsed_period(period_key),
    amount DOUBLE,
    pca_features DOUBLE[],
    CHECK(amount >= 0)
);
CREATE TABLE card_outcome(
    transaction_key BIGINT PRIMARY KEY REFERENCES fact_card_transaction(transaction_key),
    is_fraud INTEGER CHECK(is_fraud IN (0, 1))
);
CREATE TEMP TABLE card AS
SELECT row_number() OVER () AS transaction_key, *
FROM read_parquet('data/staging/ulb_card/*.parquet')
WHERE is_valid;

INSERT INTO fact_card_transaction
SELECT transaction_key, 2, elapsed_seconds, floor(elapsed_seconds / 3600)::INTEGER + 1, amount,
       [V1, V2, V3, V4, V5, V6, V7, V8, V9, V10, V11, V12, V13, V14,
        V15, V16, V17, V18, V19, V20, V21, V22, V23, V24, V25, V26, V27, V28]
FROM card;
INSERT INTO card_outcome SELECT transaction_key, is_fraud FROM card;

-- Domain 3: IEEE-CIS Vesta real-world e-commerce CNP transactions.
CREATE TEMP TABLE ie_ranked AS
SELECT *, row_number() OVER (PARTITION BY transaction_id ORDER BY transaction_id) AS source_rank
FROM read_parquet('data/staging/ieee/*.parquet') WHERE is_valid;
CREATE TABLE rejected_duplicate_ieee AS SELECT * EXCLUDE (source_rank) FROM ie_ranked WHERE source_rank > 1;
CREATE TEMP TABLE ie AS SELECT * EXCLUDE (source_rank) FROM ie_ranked WHERE source_rank = 1;

CREATE TABLE dim_device(
    device_key BIGINT PRIMARY KEY,
    device_type VARCHAR,
    device_info VARCHAR,
    UNIQUE(device_type, device_info)
);
INSERT INTO dim_device
SELECT row_number() OVER (ORDER BY device_type, device_info), device_type, device_info
FROM (SELECT DISTINCT device_type, device_info FROM ie);

CREATE TABLE dim_email_domain(
    email_domain_key BIGINT PRIMARY KEY,
    p_emaildomain VARCHAR,
    r_emaildomain VARCHAR,
    UNIQUE(p_emaildomain, r_emaildomain)
);
INSERT INTO dim_email_domain
SELECT row_number() OVER (ORDER BY p_emaildomain, r_emaildomain), p_emaildomain, r_emaildomain
FROM (SELECT DISTINCT p_emaildomain, r_emaildomain FROM ie);

CREATE TABLE dim_card_profile(
    card_profile_key BIGINT PRIMARY KEY,
    card_network VARCHAR,
    card_type VARCHAR,
    card1 BIGINT,
    card2 DOUBLE,
    card3 DOUBLE,
    card5 DOUBLE
);
INSERT INTO dim_card_profile
SELECT row_number() OVER (ORDER BY card_network, card_type, coalesce(card1, -1), coalesce(card2, -1), coalesce(card3, -1), coalesce(card5, -1)),
       card_network, card_type, card1, card2, card3, card5
FROM (
    SELECT DISTINCT card_network, card_type, card1, card2, card3, card5
    FROM ie
);

CREATE TABLE fact_ieee_transaction(
    transaction_key BIGINT PRIMARY KEY,
    source_key INTEGER REFERENCES dim_source(source_key),
    elapsed_seconds DOUBLE,
    relative_day INTEGER,
    hour_in_day INTEGER,
    product_cd VARCHAR,
    amount DOUBLE,
    card_profile_key BIGINT REFERENCES dim_card_profile(card_profile_key),
    device_key BIGINT REFERENCES dim_device(device_key),
    email_domain_key BIGINT REFERENCES dim_email_domain(email_domain_key),
    addr1 DOUBLE,
    addr2 DOUBLE,
    dist1 DOUBLE,
    dist2 DOUBLE,
    has_identity BOOLEAN,
    device_missing BOOLEAN,
    email_missing BOOLEAN,
    card_missing BOOLEAN,
    c_features DOUBLE[],
    d_features DOUBLE[],
    m_flags VARCHAR[],
    id_features DOUBLE[],
    v_features DOUBLE[],
    CHECK(amount >= 0)
);
CREATE TABLE ieee_outcome(
    transaction_key BIGINT PRIMARY KEY REFERENCES fact_ieee_transaction(transaction_key),
    is_fraud INTEGER CHECK(is_fraud IN (0, 1))
);
INSERT INTO fact_ieee_transaction
SELECT ie.transaction_id, 4, ie.elapsed_seconds,
       floor(ie.elapsed_seconds / 86400)::INTEGER,
       (floor(ie.elapsed_seconds / 3600)::INTEGER) % 24,
       ie.product_cd, ie.amount, cp.card_profile_key, dv.device_key, em.email_domain_key,
       ie.addr1, ie.addr2, ie.dist1, ie.dist2,
       ie.has_identity, ie.device_missing, ie.email_missing, ie.card_missing,
       [C1, C2, C3, C4, C5, C6, C7, C8, C9, C10, C11, C12, C13, C14],
       [D1, D2, D3, D4, D5, D6, D7, D8, D9, D10, D11, D12, D13, D14, D15],
       [M1, M2, M3, M4, M5, M6, M7, M8, M9],
       [id_01, id_02, id_03, id_04, id_05, id_06, id_07, id_08, id_09, id_10, id_11],
       [V95, V96, V97, V98, V99, V100, V101, V102, V103, V104, V105, V106, V107, V108, V109, V110,
        V111, V112, V113, V114, V115, V116, V117, V118, V119, V120, V121, V122, V123, V124, V125, V126,
        V127, V128, V129, V130, V131, V132, V133, V134, V135, V136, V137,
        V279, V280, V281, V282, V283, V284, V285, V286, V287, V288, V289, V290, V291, V292, V293, V294,
        V295, V296, V297, V298, V299, V300, V301, V302, V303, V304, V305, V306, V307, V308, V309, V310,
        V311, V312, V313, V314, V315, V316, V317, V318, V319, V320, V321]
FROM ie
JOIN dim_device dv ON dv.device_type = ie.device_type AND dv.device_info = ie.device_info
JOIN dim_email_domain em ON em.p_emaildomain = ie.p_emaildomain AND em.r_emaildomain = ie.r_emaildomain
JOIN dim_card_profile cp
  ON cp.card_network = ie.card_network
 AND cp.card_type = ie.card_type
 AND coalesce(cp.card1, -1) = coalesce(ie.card1, -1)
 AND coalesce(cp.card2, -1) = coalesce(ie.card2, -1)
 AND coalesce(cp.card3, -1) = coalesce(ie.card3, -1)
 AND coalesce(cp.card5, -1) = coalesce(ie.card5, -1);

INSERT INTO ieee_outcome SELECT transaction_id, is_fraud FROM ie;

-- Domain 4: Sparkov calendar-dated merchant & online-channel transactions (overlaps REES46 Oct-Nov 2019).
CREATE TABLE dim_merchant(
    merchant_key BIGINT PRIMARY KEY,
    merchant_name VARCHAR,
    category VARCHAR,
    is_online_channel BOOLEAN,
    UNIQUE(merchant_name, category)
);
INSERT INTO dim_merchant
SELECT row_number() OVER (ORDER BY merchant_name, category), merchant_name, category, is_online_channel
FROM (SELECT DISTINCT merchant_name, category, is_online_channel FROM sp);

CREATE TABLE dim_cardholder(
    cardholder_key BIGINT PRIMARY KEY,
    source_key INTEGER REFERENCES dim_source(source_key),
    cardholder_hash VARCHAR UNIQUE,
    gender VARCHAR,
    city VARCHAR,
    state VARCHAR,
    city_pop BIGINT
);
INSERT INTO dim_cardholder
SELECT row_number() OVER (ORDER BY cardholder_hash),
       5,
       cardholder_hash,
       arg_min(gender, trans_ts),
       arg_min(city, trans_ts),
       arg_min(state, trans_ts),
       arg_min(city_pop, trans_ts)
FROM sp
GROUP BY cardholder_hash;

CREATE TABLE fact_merchant_transaction(
    transaction_key BIGINT PRIMARY KEY,
    source_key INTEGER REFERENCES dim_source(source_key),
    source_trans_id VARCHAR UNIQUE,
    trans_ts TIMESTAMP,
    trans_date DATE,
    date_key INTEGER REFERENCES dim_date(date_key),
    time_key INTEGER REFERENCES dim_time(time_key),
    merchant_key BIGINT REFERENCES dim_merchant(merchant_key),
    cardholder_key BIGINT REFERENCES dim_cardholder(cardholder_key),
    amount DOUBLE,
    distance_km DOUBLE,
    is_online_channel BOOLEAN,
    unix_time BIGINT,
    CHECK(amount >= 0)
);
CREATE TABLE merchant_outcome(
    transaction_key BIGINT PRIMARY KEY REFERENCES fact_merchant_transaction(transaction_key),
    is_fraud INTEGER CHECK(is_fraud IN (0, 1))
);
CREATE TEMP TABLE sp_numbered AS
SELECT row_number() OVER (ORDER BY unix_time, trans_num) AS transaction_key, * FROM sp;

INSERT INTO fact_merchant_transaction
SELECT s.transaction_key, 5, s.trans_num, s.trans_ts, s.trans_ts::DATE,
       strftime(s.trans_ts, '%Y%m%d')::INTEGER,
       hour(s.trans_ts) * 60 + minute(s.trans_ts),
       m.merchant_key, ch.cardholder_key, s.amount, s.distance_km, s.is_online_channel, s.unix_time
FROM sp_numbered s
JOIN dim_merchant m ON m.merchant_name = s.merchant_name AND m.category = s.category
JOIN dim_cardholder ch ON ch.cardholder_hash = s.cardholder_hash;

INSERT INTO merchant_outcome SELECT transaction_key, is_fraud FROM sp_numbered;

-- Domain 5: OpenML 45955 online-order vs chip/PIN behavioral card transactions.
CREATE TABLE fact_card_behavior(
    transaction_key BIGINT PRIMARY KEY,
    source_key INTEGER REFERENCES dim_source(source_key),
    distance_from_home DOUBLE,
    distance_from_last_transaction DOUBLE,
    ratio_to_median_purchase_price DOUBLE,
    repeat_retailer INTEGER,
    used_chip INTEGER,
    used_pin_number INTEGER,
    online_order INTEGER
);
CREATE TABLE card_behavior_outcome(
    transaction_key BIGINT PRIMARY KEY REFERENCES fact_card_behavior(transaction_key),
    is_fraud INTEGER CHECK(is_fraud IN (0, 1))
);
CREATE TEMP TABLE cb AS
SELECT row_number() OVER () AS transaction_key, *
FROM read_parquet('data/staging/card_transdata/*.parquet')
WHERE is_valid;

INSERT INTO fact_card_behavior
SELECT transaction_key, 6, distance_from_home, distance_from_last_transaction,
       ratio_to_median_purchase_price, repeat_retailer, used_chip, used_pin_number, online_order
FROM cb;
INSERT INTO card_behavior_outcome SELECT transaction_key, is_fraud FROM cb;

-- Governance measure registry documenting source-specific definitions.
CREATE TABLE metadata_measure(measure VARCHAR, definition VARCHAR, source_key INTEGER REFERENCES dim_source(source_key));
INSERT INTO metadata_measure VALUES
    ('event_count', 'Count of observed Oct-Nov 2019 clickstream events; not unique orders', 1),
    ('purchase_event_value', 'Sum of observed purchase-event price across Oct-Nov 2019; settlement unavailable', 3),
    ('session_conversion', 'Visits containing >=1 purchase / visits in the explicitly stated cohort', 1),
    ('card_amount', 'ULB source transaction amount (Sept 2013); do not combine monetarily with e-commerce price', 2),
    ('fraud_label_ulb', 'ULB source Class: 1 fraud, 0 normal; not joined to clickstream', 2),
    ('ieee_amount', 'IEEE-CIS Vesta online transaction amount (USD); separate from REES46', 4),
    ('fraud_label_ieee', 'IEEE-CIS isFraud: 1 confirmed CNP fraud, 0 normal', 4),
    ('sparkov_amount', 'Sparkov simulated card transaction amount across *_net online and *_pos channels', 5),
    ('fraud_label_sparkov', 'Sparkov is_fraud label across calendar dates 2019-2020', 5),
    ('behavior_price_ratio', 'OpenML 45955 ratio_to_median_purchase_price for online vs chip/PIN behavior', 6),
    ('fraud_label_behavior', 'OpenML 45955 binary fraud label', 6);

-- Flag extreme numeric tails with the 1.5-IQR rule; retain all rows because fraud may be rare but valid.
CREATE TEMP TABLE quality_metric_values AS
SELECT 'rees46_price' AS source_name, source_event_id::VARCHAR AS record_key, price::DOUBLE AS value FROM fact_event
UNION ALL SELECT 'ulb_amount', transaction_key::VARCHAR, amount FROM fact_card_transaction
UNION ALL SELECT 'ieee_amount', transaction_key::VARCHAR, amount FROM fact_ieee_transaction
UNION ALL SELECT 'sparkov_amount', transaction_key::VARCHAR, amount FROM fact_merchant_transaction
UNION ALL SELECT 'card_transdata_ratio', transaction_key::VARCHAR, ratio_to_median_purchase_price FROM fact_card_behavior;

CREATE TEMP TABLE quality_metric_bounds AS
SELECT source_name, quantile_cont(value, 0.25) AS q1, quantile_cont(value, 0.75) AS q3
FROM quality_metric_values
WHERE value IS NOT NULL AND isfinite(value)
GROUP BY source_name;

CREATE TABLE quality_outlier_audit AS
SELECT v.source_name, b.q1, b.q3,
       b.q1 - 1.5 * (b.q3 - b.q1) AS lower_fence,
       b.q3 + 1.5 * (b.q3 - b.q1) AS upper_fence,
       count(*) FILTER (WHERE v.value < b.q1 - 1.5 * (b.q3 - b.q1)
                         OR v.value > b.q3 + 1.5 * (b.q3 - b.q1)) AS outlier_rows,
       count(*) AS examined_rows,
       '1.5*IQR; flagged for review, not removed' AS policy
FROM quality_metric_values v
JOIN quality_metric_bounds b USING (source_name)
WHERE v.value IS NOT NULL AND isfinite(v.value)
GROUP BY v.source_name, b.q1, b.q3;

CREATE TABLE quality_outlier_rows AS
SELECT v.source_name, v.record_key, v.value,
       b.q1 - 1.5 * (b.q3 - b.q1) AS lower_fence,
       b.q3 + 1.5 * (b.q3 - b.q1) AS upper_fence,
       '1.5*IQR; flagged for review, not removed' AS policy
FROM quality_metric_values v
JOIN quality_metric_bounds b USING (source_name)
WHERE v.value IS NOT NULL AND isfinite(v.value)
  AND (v.value < b.q1 - 1.5 * (b.q3 - b.q1)
       OR v.value > b.q3 + 1.5 * (b.q3 - b.q1));
