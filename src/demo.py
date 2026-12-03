"""Live demonstration runner supporting both live DuckDB queries and zero-download snapshot mode."""
import argparse
import json
import os
from pathlib import Path
import duckdb
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
R = ROOT / 'results'
DB_PATH = ROOT / 'data/warehouse.duckdb'


def _load_json(name: str):
    p = R / name
    return json.loads(p.read_text()) if p.exists() else None


def _banner(title: str) -> None:
    print(f'\n{"=" * 72}\n{title}\n{"=" * 72}')


def show_overview(con: duckdb.DuckDBPyConnection | None) -> None:
    _banner('1. MULTI-SOURCE WAREHOUSE GRAINS & AUDIT')
    if con is not None:
        print(con.sql('SELECT * FROM dim_source ORDER BY source_key').df().to_string(index=False))
    elif (R / 'source_summary.csv').exists():
        print(pd.read_csv(R / 'source_summary.csv').to_string(index=False))

    checks = _load_json('warehouse_checks.json')
    if checks:
        print('\nWAREHOUSE INTEGRITY CHECKS:')
        print(json.dumps(checks, indent=2))

    if con is not None:
        _banner('2. SCD TYPE 2 PRODUCT HISTORY & 1.5xIQR OUTLIER AUDIT')
        print(
            con.sql(
                'SELECT product_id, product_version, effective_ts, expiry_ts, is_current '
                'FROM dim_product '
                'WHERE product_id = (SELECT product_id FROM dim_product GROUP BY 1 HAVING count(*) > 1 ORDER BY 1 LIMIT 1) '
                'ORDER BY product_version'
            ).df().to_string(index=False)
        )
        print('\nOUTLIER AUDIT (FLAGGED FOR REVIEW, NOT DELETED):')
        print(con.sql('SELECT source_name, round(q1, 2) AS q1, round(q3, 2) AS q3, round(upper_fence, 2) AS upper_fence, outlier_rows, examined_rows FROM quality_outlier_audit ORDER BY source_name').df().to_string(index=False))
    else:
        extra = _load_json('extra_quality.json')
        if extra:
            _banner('2. EXTENDED QUALITY & BOUNDARY AUDIT (SNAPSHOT)')
            print(json.dumps(extra, indent=2))


def show_olap(con: duckdb.DuckDBPyConnection | None, query_num: int | None) -> None:
    benchmarks = _load_json('benchmarks.json')
    if query_num is not None:
        q_path = next((ROOT / 'sql').glob(f'q{query_num}_*.sql'))
        _banner(f'OLAP QUERY {query_num}: {q_path.name}')
        print(q_path.read_text().strip())
        if con is not None:
            print('\nLIVE DUCKDB RESULT (TOP 15 ROWS):')
            print(con.sql(q_path.read_text()).df().head(15).to_string(index=False))
        else:
            csv_path = R / f'{q_path.stem}.csv'
            if csv_path.exists():
                print('\nSNAPSHOT RESULT PREVIEW (TOP 15 ROWS):')
                print(pd.read_csv(csv_path).head(15).to_string(index=False))
            else:
                print(f'\n[Snapshot note: {csv_path.name} is omitted from Git; run `python src/run_pipeline.py` to execute live.]')
        if benchmarks:
            rows = [x for x in benchmarks if x['query'] == q_path.stem]
            print('\n3-STRATEGY BENCHMARK & SHA-256 PARITY:')
            print(pd.DataFrame(rows)[['strategy', 'median_seconds', 'rows', 'result_sha256']].to_string(index=False))
        return

    if benchmarks:
        _banner('3. OLAP BENCHMARKS ACROSS 3 STORAGE STRATEGIES (9 QUERIES)')
        bdf = pd.DataFrame(benchmarks)
        piv = (bdf.pivot(index='query', columns='strategy', values='median_seconds') * 1000).round(2)
        piv['rows'] = bdf.groupby('query')['rows'].first()
        piv['sha256_match'] = bdf.groupby('query')['result_sha256'].nunique().eq(1)
        print(piv[['native', 'secondary_indexes', 'date_partitioned_parquet', 'rows', 'sha256_match']].to_string())


def show_mining() -> None:
    fb = _load_json('fraud_benchmarks.json')
    if fb:
        _banner('4. MULTI-SOURCE LABELED FRAUD BENCHMARKS (TEST SPLIT)')
        rows = []
        for ds_key, ds_val in fb['datasets'].items():
            for m in ds_val['metrics']:
                rows.append({
                    'dataset': ds_key,
                    'model': m['model'],
                    'ap': round(m['test_average_precision'], 3),
                    'roc_auc': round(m['test_roc_auc'], 3),
                    'precision': round(m['test_precision'], 3),
                    'recall': round(m['test_recall'], 3),
                    'f1': round(m['test_f1'], 3),
                })
        print(pd.DataFrame(rows).to_string(index=False))

    shap_path = R / 'model_shap_summary.csv'
    if shap_path.exists():
        _banner('5. TOP COALITION SHAPLEY DRIVERS (BEST MODEL PER DATASET)')
        sdf = pd.read_csv(shap_path)
        top_shap = sdf.sort_values(['dataset', 'mean_abs_shap'], ascending=[True, False]).groupby('dataset').head(3)
        print(top_shap[['dataset', 'model', 'method', 'feature', 'mean_abs_shap', 'mean_shap_fraud', 'mean_shap_legit']].round(3).to_string(index=False))

    rules_path = R / 'actionable_rules.csv'
    if rules_path.exists():
        _banner('6. ACTIONABLE FRAUD & TRIAGE RULES (HELD-OUT TEST SPLITS)')
        rdf = pd.read_csv(rules_path)
        print(rdf[['dataset', 'rule_name', 'condition', 'flagged_rows', 'precision', 'recall', 'lift']].round(3).to_string(index=False))


def main() -> None:
    p = argparse.ArgumentParser(description='Interactive/CLI live demonstration for ITCS544 project.')
    p.add_argument('--query', type=int, choices=range(1, 10), help='Run and benchmark OLAP query 1..9.')
    p.add_argument('--snapshot', action='store_true', help='Force zero-download snapshot mode using committed results/.')
    a = p.parse_args()
    os.chdir(ROOT)

    use_live = (not a.snapshot) and DB_PATH.exists()
    mode_label = 'LIVE WAREHOUSE MODE (data/warehouse.duckdb)' if use_live else 'SNAPSHOT DEMO MODE (committed results/, zero downloads required)'
    print(f'ITCS544 DEMO | {mode_label}')

    con = duckdb.connect(str(DB_PATH), read_only=True) if use_live else None
    try:
        if a.query:
            show_overview(con)
            show_olap(con, a.query)
        else:
            show_overview(con)
            show_olap(con, None)
            show_mining()
    finally:
        if con is not None:
            con.close()


if __name__ == '__main__':
    main()
