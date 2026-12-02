"""Transactional snapshot rebuild; preserves previous good database on failure."""
import json
import os
import time
from pathlib import Path
import duckdb

ROOT = Path(__file__).resolve().parents[1]


def validate(c: duckdb.DuckDBPyConnection) -> dict:
    checks = {
        'event_count': c.sql('SELECT count(*) FROM fact_event').fetchone()[0],
        'card_count': c.sql('SELECT count(*) FROM fact_card_transaction').fetchone()[0],
        'fraud_count': c.sql('SELECT sum(is_fraud) FROM card_outcome').fetchone()[0],
        'ieee_count': c.sql('SELECT count(*) FROM fact_ieee_transaction').fetchone()[0],
        'ieee_fraud_count': c.sql('SELECT sum(is_fraud) FROM ieee_outcome').fetchone()[0],
        'sparkov_count': c.sql('SELECT count(*) FROM fact_merchant_transaction').fetchone()[0],
        'sparkov_fraud_count': c.sql('SELECT sum(is_fraud) FROM merchant_outcome').fetchone()[0],
        'behavior_count': c.sql('SELECT count(*) FROM fact_card_behavior').fetchone()[0],
        'behavior_fraud_count': c.sql('SELECT sum(is_fraud) FROM card_behavior_outcome').fetchone()[0],
        'session_count': c.sql('SELECT count(*) FROM dim_session').fetchone()[0],
        'product_versions': c.sql('SELECT count(*) FROM dim_product').fetchone()[0],
        'products': c.sql('SELECT count(DISTINCT product_id) FROM dim_product').fetchone()[0],
        'date_count': c.sql('SELECT count(*) FROM dim_date').fetchone()[0],
        'orphan_product': c.sql('SELECT count(*) FROM fact_event f LEFT JOIN dim_product p USING(product_key) WHERE p.product_key IS NULL').fetchone()[0],
        'orphan_session': c.sql('SELECT count(*) FROM fact_event f LEFT JOIN dim_session s USING(session_key) WHERE s.session_key IS NULL').fetchone()[0],
        'orphan_ieee_dims': c.sql('SELECT count(*) FROM fact_ieee_transaction f LEFT JOIN dim_device d USING(device_key) LEFT JOIN dim_email_domain e USING(email_domain_key) LEFT JOIN dim_card_profile cp USING(card_profile_key) WHERE d.device_key IS NULL OR e.email_domain_key IS NULL OR cp.card_profile_key IS NULL').fetchone()[0],
        'orphan_sparkov_dims': c.sql('SELECT count(*) FROM fact_merchant_transaction f LEFT JOIN dim_merchant m USING(merchant_key) LEFT JOIN dim_cardholder ch USING(cardholder_key) LEFT JOIN dim_date d USING(date_key) WHERE m.merchant_key IS NULL OR ch.cardholder_key IS NULL OR d.date_key IS NULL').fetchone()[0],
        'duplicate_event_ids': c.sql('SELECT count(*) - count(DISTINCT source_event_id) FROM fact_event').fetchone()[0],
        'duplicate_event_rows_rejected': c.sql('SELECT count(*) FROM rejected_duplicate_events').fetchone()[0],
        'duplicate_ieee_rows_rejected': c.sql('SELECT count(*) FROM rejected_duplicate_ieee').fetchone()[0],
        'duplicate_ieee_frauds_rejected': c.sql('SELECT coalesce(sum(is_fraud), 0) FROM rejected_duplicate_ieee').fetchone()[0],
        'duplicate_sparkov_rows_rejected': c.sql('SELECT count(*) FROM rejected_duplicate_sparkov').fetchone()[0],
        'duplicate_sparkov_frauds_rejected': c.sql('SELECT coalesce(sum(is_fraud), 0) FROM rejected_duplicate_sparkov').fetchone()[0],
        'duplicate_source_rows_rejected': c.sql('SELECT (SELECT count(*) FROM rejected_duplicate_events) + (SELECT count(*) FROM rejected_duplicate_ieee) + (SELECT count(*) FROM rejected_duplicate_sparkov)').fetchone()[0],
        'outlier_source_count': c.sql('SELECT count(*) FROM quality_outlier_audit').fetchone()[0],
        'outlier_rows_flagged': c.sql('SELECT sum(outlier_rows) FROM quality_outlier_audit').fetchone()[0],
        'outlier_rows_persisted': c.sql('SELECT count(*) FROM quality_outlier_rows').fetchone()[0],
        'invalid_scd_assignment': c.sql(
            'SELECT count(*) FROM fact_event f JOIN dim_product p USING(product_key) '
            'WHERE (f.event_ts, f.source_event_id) < (p.effective_ts, p.effective_event_id) '
            'OR (p.expiry_ts IS NOT NULL AND (f.event_ts, f.source_event_id) >= (p.expiry_ts, p.expiry_event_id))'
        ).fetchone()[0],
        'current_version_errors': c.sql(
            'SELECT count(*) FROM (SELECT product_id FROM dim_product GROUP BY product_id HAVING count(*) FILTER(WHERE is_current) <> 1)'
        ).fetchone()[0],
        'repeated_same_second': c.sql('SELECT sum(repeated_same_second) FROM fact_event').fetchone()[0],
    }
    profile = json.loads((ROOT / 'results/staging_quality.json').read_text())
    assert checks['event_count'] == profile['valid_rows'] - checks['duplicate_event_rows_rejected']
    assert checks['card_count'] == 284807 and checks['fraud_count'] == 492
    assert checks['ieee_count'] == 590540 - checks['duplicate_ieee_rows_rejected']
    assert checks['ieee_fraud_count'] == 20663 - checks['duplicate_ieee_frauds_rejected']
    assert checks['sparkov_count'] == 1296675 - checks['duplicate_sparkov_rows_rejected']
    assert checks['sparkov_fraud_count'] == 7506 - checks['duplicate_sparkov_frauds_rejected']
    assert checks['behavior_count'] == 1000000 and checks['behavior_fraud_count'] == 87403
    for k in [
        'orphan_product', 'orphan_session', 'orphan_ieee_dims',
        'orphan_sparkov_dims', 'duplicate_event_ids',
        'invalid_scd_assignment', 'current_version_errors',
    ]:
        assert checks[k] == 0, f'{k} failed: {checks[k]}'
    assert checks['outlier_source_count'] == 5
    assert checks['outlier_rows_flagged'] == checks['outlier_rows_persisted']
    return checks


def run() -> None:
    os.chdir(ROOT)
    t = time.perf_counter()
    tmp = ROOT / 'data/warehouse.build.duckdb'
    tmp.unlink(missing_ok=True)
    c = duckdb.connect(str(tmp))
    c.execute("SET threads=2; SET memory_limit='3GB'; SET temp_directory='data/ducktmp';")
    c.execute((ROOT / 'sql/warehouse.sql').read_text())
    metrics = validate(c)
    metrics['database_build_seconds'] = time.perf_counter() - t
    c.execute('CHECKPOINT')
    c.close()
    (ROOT / 'data/warehouse.duckdb.wal').unlink(missing_ok=True)
    tmp.replace(ROOT / 'data/warehouse.duckdb')
    (ROOT / 'results/warehouse_checks.json').write_text(json.dumps(metrics, indent=2))
    print(json.dumps(metrics, indent=2), flush=True)


if __name__ == '__main__':
    run()
