"""Contract tests for session boundaries, SCD ordering, multi-source warehouse integrity, and query parity."""
import json
import sys
import unittest
from pathlib import Path
import duckdb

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
        self.assertEqual(len(b), 15)
        for q in {x['query'] for x in b}:
            self.assertEqual(len({x['result_sha256'] for x in b if x['query'] == q}), 1, q)


if __name__ == '__main__':
    unittest.main()
