"""Extended data quality audit across all five warehouse domains."""
import json
import os
from pathlib import Path
import duckdb

ROOT = Path(__file__).resolve().parents[1]


def run() -> None:
    os.chdir(ROOT)
    c = duckdb.connect(str(ROOT / 'data/warehouse.duckdb'), read_only=True)
    c.execute("SET threads=2; SET memory_limit='2GB'")
    sql = {
        'exact_observed_repeat_rows': (
            "SELECT coalesce(sum(n - 1), 0) FROM ("
            "SELECT event_ts, event_type, product_id, category_id, category_code, brand, price, user_id, user_session, count(*) AS n "
            "FROM read_parquet('data/staging/events/*.parquet') GROUP BY ALL HAVING count(*) > 1)"
        ),
        'zero_price_events': 'SELECT count(*) FROM fact_event WHERE price = 0',
        'source_sessions': 'SELECT count(*) FROM (SELECT DISTINCT user_key, source_session_id FROM dim_session)',
        'boundary_crossing_oct_nov_sessions': (
            "SELECT count(*) FROM dim_session "
            "WHERE start_ts < TIMESTAMP '2019-11-01 00:00:00' AND end_ts >= TIMESTAMP '2019-11-01 00:00:00'"
        ),
        'scd_changed_products': 'SELECT count(*) FROM (SELECT product_id FROM dim_product GROUP BY 1 HAVING count(*) > 1)',
        'card_null_cells': 'SELECT count(*) FROM fact_card_transaction WHERE elapsed_seconds IS NULL OR amount IS NULL OR len(pca_features) <> 28 OR list_count(pca_features) <> 28',
        'card_negative_amount': 'SELECT count(*) FROM fact_card_transaction WHERE amount < 0',
        'card_zero_amount': 'SELECT count(*) FROM fact_card_transaction WHERE amount = 0',
        'card_feature_duplicate_rows': 'SELECT coalesce(sum(n - 1), 0) FROM (SELECT elapsed_seconds, amount, pca_features, count(*) AS n FROM fact_card_transaction GROUP BY ALL HAVING count(*) > 1)',
        'ieee_negative_amount': 'SELECT count(*) FROM fact_ieee_transaction WHERE amount < 0',
        'ieee_with_identity': 'SELECT count(*) FROM fact_ieee_transaction WHERE has_identity',
        'sparkov_negative_amount': 'SELECT count(*) FROM fact_merchant_transaction WHERE amount < 0',
        'sparkov_oct_nov_2019_overlap_rows': "SELECT count(*) FROM fact_merchant_transaction WHERE trans_date >= DATE '2019-10-01' AND trans_date < DATE '2019-12-01'",
        'behavior_nonfinite': 'SELECT count(*) FROM fact_card_behavior WHERE NOT isfinite(distance_from_home) OR NOT isfinite(ratio_to_median_purchase_price)',
        'mining_nonfinite': 'SELECT count(*) FROM session_features WHERE NOT isfinite(events_per_minute) OR NOT isfinite(category_entropy)',
    }
    out = {k: int(c.sql(v).fetchone()[0]) for k, v in sql.items()}
    c.close()
    (ROOT / 'results/extra_quality.json').write_text(json.dumps(out, indent=2))
    print(json.dumps(out, indent=2), flush=True)


if __name__ == '__main__':
    run()
