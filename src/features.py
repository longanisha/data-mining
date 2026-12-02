"""Build session feature mart, longitudinal Sparkov velocity features, and cross-source EDA summaries."""
import json
import os
import time
from pathlib import Path
import duckdb

ROOT = Path(__file__).resolve().parents[1]


def run() -> None:
    os.chdir(ROOT)
    t = time.perf_counter()
    c = duckdb.connect('data/warehouse.duckdb')
    c.execute("SET threads=2; SET memory_limit='3GB'; SET temp_directory='data/ducktmp';")

    # 1. Clickstream session feature mart (Oct + Nov 2019 temporal split).
    c.execute('''
        CREATE OR REPLACE TABLE session_features AS
        WITH base AS (
            SELECT f.session_key,
                   count(*) AS n_events,
                   count(DISTINCT p.product_id) AS n_products,
                   count(DISTINCT p.category_key) AS n_categories,
                   count(*) FILTER (WHERE event_type_key = 1) AS n_views,
                   count(*) FILTER (WHERE event_type_key = 2) AS carts,
                   count(*) FILTER (WHERE event_type_key = 3) AS purchases,
                   avg(price)::DOUBLE AS mean_price,
                   stddev_pop(price)::DOUBLE AS sd_price,
                   avg(gap_seconds) AS mean_gap,
                   stddev_pop(gap_seconds) AS sd_gap,
                   sum(repeated_same_second)::DOUBLE / count(*) AS repeat_rate,
                   avg(brand_missing::INT) AS missing_brand_rate,
                   avg(category_missing::INT) AS missing_category_rate
            FROM fact_event f
            JOIN dim_product p USING (product_key)
            GROUP BY f.session_key
        ),
        cats AS (
            SELECT session_key, category_key, count(*) AS n
            FROM fact_event
            JOIN dim_product USING (product_key)
            GROUP BY ALL
        ),
        ent AS (
            SELECT session_key,
                   -sum((n::DOUBLE / n_events) * ln(n::DOUBLE / n_events)) AS category_entropy
            FROM cats
            JOIN base USING (session_key)
            GROUP BY session_key
        )
        SELECT b.*, s.start_ts, s.end_ts,
               epoch(s.end_ts - s.start_ts) AS duration_seconds,
               greatest(n_events - 1, 0) * 60.0 / greatest(epoch(s.end_ts - s.start_ts), 1) AS events_per_minute,
               carts::DOUBLE / n_events AS cart_rate,
               purchases::DOUBLE / n_events AS purchase_rate,
               e.category_entropy,
               CASE
                   WHEN s.start_ts < '2019-11-10' AND s.end_ts < '2019-11-10' THEN 'train'
                   WHEN s.start_ts >= '2019-11-10' AND s.end_ts < '2019-11-18' THEN 'validation'
                   WHEN s.start_ts >= '2019-11-18' THEN 'test'
                   ELSE 'boundary_excluded'
               END AS split
        FROM base b
        JOIN dim_session s USING (session_key)
        JOIN ent e USING (session_key)
    ''')
    c.execute("COPY session_features TO 'data/session_features.parquet' (FORMAT PARQUET, COMPRESSION ZSTD)")

    # 2. Longitudinal Sparkov cardholder behavioral/velocity features (zero label leakage).
    c.execute('''
        CREATE OR REPLACE TABLE sparkov_features AS
        WITH base AS (
            SELECT f.transaction_key, f.trans_ts, f.trans_date, f.unix_time,
                   f.cardholder_key, f.merchant_key, f.amount, f.distance_km,
                   f.is_online_channel::INT AS is_online_channel,
                   hour(f.trans_ts) AS trans_hour,
                   isodow(f.trans_ts) AS trans_weekday,
                   ch.city_pop,
                   ch.gender,
                   m.category,
                   coalesce(f.unix_time - lag(f.unix_time) OVER w, 86400)::DOUBLE AS secs_since_prev_tx,
                   avg(f.amount) OVER (PARTITION BY f.cardholder_key ORDER BY f.unix_time, f.transaction_key ROWS BETWEEN 10 PRECEDING AND 1 PRECEDING) AS prev10_amt_mean,
                   stddev_pop(f.amount) OVER (PARTITION BY f.cardholder_key ORDER BY f.unix_time, f.transaction_key ROWS BETWEEN 10 PRECEDING AND 1 PRECEDING) AS prev10_amt_std,
                   count(*) OVER (PARTITION BY f.cardholder_key ORDER BY f.unix_time RANGE BETWEEN 3600 PRECEDING AND CURRENT ROW) AS tx_count_1h,
                   count(*) OVER (PARTITION BY f.cardholder_key ORDER BY f.unix_time RANGE BETWEEN 86400 PRECEDING AND CURRENT ROW) AS tx_count_24h,
                   o.is_fraud
            FROM fact_merchant_transaction f
            JOIN dim_cardholder ch USING (cardholder_key)
            JOIN dim_merchant m USING (merchant_key)
            JOIN merchant_outcome o USING (transaction_key)
            WINDOW w AS (PARTITION BY f.cardholder_key ORDER BY f.unix_time, f.transaction_key)
        )
        SELECT transaction_key, trans_ts, trans_date, unix_time,
               amount, distance_km, is_online_channel, trans_hour, trans_weekday,
               city_pop, gender, category, secs_since_prev_tx,
               coalesce(amount / greatest(prev10_amt_mean, 1.0), 1.0) AS amt_ratio_prev10,
               coalesce((amount - prev10_amt_mean) / greatest(prev10_amt_std, 1.0), 0.0) AS amt_z_prev10,
               tx_count_1h, tx_count_24h, is_fraud
        FROM base
        ORDER BY unix_time, transaction_key
    ''')
    c.execute("COPY sparkov_features TO 'data/sparkov_features.parquet' (FORMAT PARQUET, COMPRESSION ZSTD)")

    # 3. Export EDA and cross-source analytical CSVs.
    stats = c.sql('SELECT split, count(*) AS n, min(start_ts) AS earliest, max(end_ts) AS latest FROM session_features GROUP BY split ORDER BY split').df()
    stats.to_csv('results/session_splits.csv', index=False)
    c.sql('SELECT e.event_type, count(*) AS n FROM fact_event f JOIN dim_event_type e USING (event_type_key) GROUP BY 1 ORDER BY n DESC').df().to_csv('results/event_mix.csv', index=False)
    c.sql('SELECT event_date, count(*) AS events, count(*) FILTER (WHERE event_type_key = 3) AS purchases FROM fact_event GROUP BY 1 ORDER BY 1').df().to_csv('results/daily_events.csv', index=False)
    c.sql('SELECT p.relative_day, p.hour_in_day, count(*) AS transactions, sum(o.is_fraud) AS frauds FROM fact_card_transaction f JOIN dim_elapsed_period p USING (period_key) JOIN card_outcome o USING (transaction_key) GROUP BY 1, 2 ORDER BY 1, 2').df().to_csv('results/card_hourly.csv', index=False)

    c.sql('''
        SELECT f.product_cd, d.device_type, count(*) AS transactions, sum(o.is_fraud) AS frauds,
               avg(o.is_fraud::DOUBLE) AS fraud_rate, avg(f.amount) AS mean_amount
        FROM fact_ieee_transaction f
        JOIN dim_device d USING (device_key)
        JOIN ieee_outcome o USING (transaction_key)
        GROUP BY 1, 2
        ORDER BY transactions DESC
    ''').df().to_csv('results/ieee_product_fraud.csv', index=False)

    c.sql('''
        SELECT m.category, m.is_online_channel, count(*) AS transactions, sum(o.is_fraud) AS frauds,
               avg(o.is_fraud::DOUBLE) AS fraud_rate, avg(f.amount) AS mean_amount, avg(f.distance_km) AS mean_distance_km
        FROM fact_merchant_transaction f
        JOIN dim_merchant m USING (merchant_key)
        JOIN merchant_outcome o USING (transaction_key)
        GROUP BY 1, 2
        ORDER BY fraud_rate DESC
    ''').df().to_csv('results/sparkov_channel_fraud.csv', index=False)

    c.sql('''
        SELECT online_order, used_chip, used_pin_number, count(*) AS transactions,
               sum(o.is_fraud) AS frauds, avg(o.is_fraud::DOUBLE) AS fraud_rate
        FROM fact_card_behavior f
        JOIN card_behavior_outcome o USING (transaction_key)
        GROUP BY 1, 2, 3
        ORDER BY fraud_rate DESC
    ''').df().to_csv('results/card_behavior_channel.csv', index=False)

    c.sql('''
        SELECT s.source_key, s.name, s.grain, s.labels_available,
               CASE s.source_key
                   WHEN 1 THEN (SELECT count(*) FROM fact_event WHERE source_key = 1)
                   WHEN 2 THEN (SELECT count(*) FROM fact_card_transaction)
                   WHEN 3 THEN (SELECT count(*) FROM fact_event WHERE source_key = 3)
                   WHEN 4 THEN (SELECT count(*) FROM fact_ieee_transaction)
                   WHEN 5 THEN (SELECT count(*) FROM fact_merchant_transaction)
                   WHEN 6 THEN (SELECT count(*) FROM fact_card_behavior)
               END AS warehouse_rows,
               CASE s.source_key
                   WHEN 2 THEN (SELECT sum(is_fraud) FROM card_outcome)
                   WHEN 4 THEN (SELECT sum(is_fraud) FROM ieee_outcome)
                   WHEN 5 THEN (SELECT sum(is_fraud) FROM merchant_outcome)
                   WHEN 6 THEN (SELECT sum(is_fraud) FROM card_behavior_outcome)
                   ELSE NULL
               END AS fraud_rows
        FROM dim_source s
        ORDER BY s.source_key
    ''').df().to_csv('results/source_summary.csv', index=False)

    c.execute('CHECKPOINT')
    c.close()
    (ROOT / 'results/feature_run.json').write_text(
        json.dumps({'seconds': time.perf_counter() - t, 'splits': stats.to_dict('records')}, default=str, indent=2)
    )


if __name__ == '__main__':
    run()
