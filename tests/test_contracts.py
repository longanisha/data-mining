"""Contract tests for session boundaries, SCD ordering, multi-source warehouse integrity, and query parity."""
import json
import re
import subprocess
import sys
import unittest
from pathlib import Path
import duckdb
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'src'))


class BoundaryContracts(unittest.TestCase):
    def test_exact_inactivity_boundary(self):
        c = duckdb.connect()
        r = c.sql(
            '''WITH e(t) AS (VALUES (0), (1800), (3601)),
               g AS (SELECT t, t - lag(t) OVER (ORDER BY t) AS gap FROM e)
               SELECT sum(CASE WHEN gap IS NULL OR gap > 1800 THEN 1 ELSE 0 END) OVER (ORDER BY t) FROM g'''
        ).fetchall()
        self.assertEqual(r, [(1,), (1,), (2,)])

    def test_scd_same_timestamp_tiebreak(self):
        c = duckdb.connect()
        r = c.sql(
            "SELECT (timestamp '2019-10-01', 10) < (timestamp '2019-10-01', 11), "
            "(timestamp '2019-10-01', 11) >= (timestamp '2019-10-01', 11)"
        ).fetchone()
        self.assertEqual(r, (True, True))

    def test_warehouse_and_model_contracts(self):
        w = json.loads((ROOT / 'results/warehouse_checks.json').read_text())
        self.assertGreaterEqual(w['event_count'], 5_000_000)
        self.assertEqual(w['card_count'], 284_807)
        self.assertEqual(w['ieee_count'], 590_540)
        self.assertEqual(w['sparkov_count'], 1_296_675)
        self.assertEqual(w['behavior_count'], 1_000_000)
        for key in [
            'orphan_product', 'orphan_session', 'orphan_ieee_dims',
            'orphan_sparkov_dims', 'duplicate_event_ids',
            'invalid_scd_assignment', 'current_version_errors',
        ]:
            self.assertEqual(w[key], 0, key)

        fb = json.loads((ROOT / 'results/fraud_benchmarks.json').read_text())['datasets']
        s_ulb = fb['ulb_card']['splits']
        self.assertLess(s_ulb['train']['max_elapsed'], s_ulb['validation']['min_elapsed'])
        self.assertLess(s_ulb['validation']['max_elapsed'], s_ulb['test']['min_elapsed'])
        self.assertEqual(sum(x['frauds'] for x in s_ulb.values()), 492)

        s_ieee = fb['ieee_cis']['splits']
        self.assertLess(s_ieee['train']['max_elapsed'], s_ieee['validation']['min_elapsed'])
        self.assertLess(s_ieee['validation']['max_elapsed'], s_ieee['test']['min_elapsed'])
        self.assertEqual(sum(x['frauds'] for x in s_ieee.values()), 20_663)

        s_sp = fb['sparkov_merchant']['splits']
        self.assertLess(s_sp['train']['latest'], s_sp['validation']['earliest'])
        self.assertLess(s_sp['validation']['latest'], s_sp['test']['earliest'])
        self.assertEqual(sum(x['frauds'] for x in s_sp.values()), 7_506)

        s_cb = fb['card_transdata']['splits']
        self.assertEqual(sum(x['frauds'] for x in s_cb.values()), 87_403)

    def test_query_result_parity(self):
        b = json.loads((ROOT / 'results/benchmarks.json').read_text())
        queries = {x['query'] for x in b}
        self.assertEqual(len(b), len(queries) * 3)
        for q in queries:
            self.assertEqual(len({x['result_sha256'] for x in b if x['query'] == q}), 1, q)

    def test_olap_operations_are_declared(self):
        queries = {path.stem: path.read_text() for path in (ROOT / 'sql').glob('q*.sql')}
        self.assertEqual(len(queries), 9)
        self.assertIn('CUBE', queries['q6_cube'].upper())
        self.assertIn('GROUPING SETS', queries['q7_drilldown'].upper())
        self.assertIn('FILTER (WHERE', queries['q8_event_type_pivot'])
        self.assertIn('event_type IN', queries['q9_slice_dice'])

        c = duckdb.connect()
        c.execute('CREATE TABLE fact_event(event_date DATE, date_key INTEGER, product_key INTEGER, event_type_key INTEGER, price DOUBLE, source_event_id INTEGER)')
        c.execute('CREATE TABLE dim_date(date_key INTEGER, iso_week INTEGER, year INTEGER, month INTEGER)')
        c.execute('CREATE TABLE dim_product(product_key INTEGER, product_id INTEGER, category_key INTEGER, brand_key INTEGER)')
        c.execute('CREATE TABLE dim_category(category_key INTEGER, category_code VARCHAR, group_key INTEGER)')
        c.execute('CREATE TABLE dim_category_group(group_key INTEGER, group_name VARCHAR)')
        c.execute('CREATE TABLE dim_event_type(event_type_key INTEGER, event_type VARCHAR)')
        c.execute("INSERT INTO fact_event VALUES (DATE '2019-11-17', 20191117, 1, 1, 1.0, 1), (DATE '2019-11-17', 20191117, 1, 3, 5.0, 2)")
        c.execute("INSERT INTO dim_date VALUES (20191117, 46, 2019, 11)")
        c.execute('INSERT INTO dim_product VALUES (1, 10, 1, 1)')
        c.execute("INSERT INTO dim_category VALUES (1, 'electronics.phone', 1)")
        c.execute("INSERT INTO dim_category_group VALUES (1, 'electronics')")
        c.execute("INSERT INTO dim_event_type VALUES (1, 'view'), (3, 'purchase')")
        for name in ('q6_cube', 'q7_drilldown', 'q8_event_type_pivot', 'q9_slice_dice'):
            with self.subTest(query=name):
                c.sql(queries[name]).fetchall()

        warehouse_sql = (ROOT / 'sql/warehouse.sql').read_text()
        for source_key in ('source_key, source_row', 'PARTITION BY transaction_id', 'PARTITION BY trans_num'):
            self.assertIn(source_key, warehouse_sql)
        outlier_start = warehouse_sql.index('CREATE TEMP TABLE quality_metric_values AS')
        outlier_sql = warehouse_sql[outlier_start:]
        for source, value in (
            ('fact_event', 'price'),
            ('fact_card_transaction', 'amount'),
            ('fact_ieee_transaction', 'amount'),
            ('fact_merchant_transaction', 'amount'),
            ('fact_card_behavior', 'ratio_to_median_purchase_price'),
        ):
            self.assertIn(f'FROM {source}', outlier_sql)
            self.assertIn(value, outlier_sql)
        c.execute('DELETE FROM fact_event')
        c.execute('CREATE TABLE fact_card_transaction(transaction_key INTEGER, amount DOUBLE)')
        c.execute('CREATE TABLE fact_ieee_transaction(transaction_key INTEGER, amount DOUBLE)')
        c.execute('CREATE TABLE fact_merchant_transaction(transaction_key INTEGER, amount DOUBLE)')
        c.execute('CREATE TABLE fact_card_behavior(transaction_key INTEGER, ratio_to_median_purchase_price DOUBLE)')
        c.execute('INSERT INTO fact_event(source_event_id, price) VALUES (1, 1), (2, 1), (3, 1), (4, 100)')
        c.execute('INSERT INTO fact_card_transaction VALUES (1, 1), (2, 1), (3, 1), (4, 100)')
        c.execute('INSERT INTO fact_ieee_transaction VALUES (1, 1), (2, 1), (3, 1), (4, 100)')
        c.execute('INSERT INTO fact_merchant_transaction VALUES (1, 1), (2, 1), (3, 1), (4, 100)')
        c.execute('INSERT INTO fact_card_behavior VALUES (1, 1), (2, 1), (3, 1), (4, 100)')
        for statement in duckdb.extract_statements(outlier_sql):
            c.execute(statement)
        self.assertEqual(c.sql('SELECT count(*) FROM quality_outlier_audit').fetchone()[0], 5)
        self.assertEqual(c.sql('SELECT sum(outlier_rows) FROM quality_outlier_audit').fetchone()[0], 5)
        self.assertEqual(c.sql('SELECT count(*) FROM quality_outlier_rows').fetchone()[0], 5)
        self.assertEqual(c.sql('SELECT count(record_key) FROM quality_outlier_rows').fetchone()[0], 5)
        c.close()

    def test_explainability_report_and_repro_artifacts(self):
        shap_df = pd.read_csv(ROOT / 'results/model_shap_summary.csv')
        self.assertEqual(set(shap_df['dataset']), {'ulb', 'ieee', 'sparkov', 'behavior'})
        self.assertTrue((shap_df['mean_abs_shap'] >= 0).all())

        rules_df = pd.read_csv(ROOT / 'results/actionable_rules.csv')
        self.assertEqual(
            set(rules_df['dataset']),
            {'ulb_card', 'ieee_cis', 'sparkov_merchant', 'card_transdata', 'rees46_clickstream'},
        )
        labeled_rules = rules_df[rules_df['precision'].notna()]
        self.assertGreaterEqual(len(labeled_rules), 8)
        self.assertTrue((labeled_rules['lift'] > 1.0).all())

        tex = (ROOT / 'report/main.tex').read_text()
        self.assertNotIn('@@', tex)
        self.assertNotIn('**', tex)
        tex_no_eq = re.sub(r'\\begin\{equation\}.*?\\end\{equation\}', '', tex, flags=re.S)
        for line in tex_no_eq.splitlines():
            stripped = re.sub(r'\\code\{[^}]*\}', '', line)
            stripped = re.sub(r'\\includegraphics(?:\[[^\]]*\])?\{[^}]*\}', '', stripped)
            stripped = re.sub(r'\\url\{[^}]*\}', '', stripped)
            stripped = re.sub(r'\$[^$]*\$', '', stripped)
            stripped = stripped.replace(r'\_', '')
            self.assertNotIn('_', stripped, f'Unescaped underscore in report/main.tex: {line}')

        for fig_name in [
            'eda.pdf', 'erd.pdf', 'benchmarks.pdf', 'pr_multi.pdf',
            'confusion_matrices.pdf', 'model_tuning.pdf', 'model_scaling.pdf',
            'mining_latency.pdf', 'feature_importance.pdf', 'model_loss_curves.pdf',
            'shap_summary.pdf',
        ]:
            self.assertTrue((ROOT / 'report' / fig_name).exists(), f'Missing figure: {fig_name}')

        self.assertTrue((ROOT / 'docker-compose.yml').exists())
        self.assertTrue((ROOT / 'dags/final_pipeline.py').exists())
        self.assertTrue((ROOT / 'src/datasets.py').exists())

        res = subprocess.run(
            [sys.executable, str(ROOT / 'src/demo.py'), '--snapshot', '--query', '9'],
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=True,
        )
        self.assertIn('SNAPSHOT DEMO MODE', res.stdout)
        self.assertIn('q9_slice_dice.sql', res.stdout)


if __name__ == '__main__':
    unittest.main()
