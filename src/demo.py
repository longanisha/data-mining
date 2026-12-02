"""Read-only demonstration against the delivered multi-source database snapshot."""
import argparse
import json
import os
from pathlib import Path
import duckdb

ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument('--query', type=int, choices=range(1, 10))
    a = p.parse_args()
    os.chdir(ROOT)
    c = duckdb.connect('data/warehouse.duckdb', read_only=True)
    print('WAREHOUSE GRAINS:')
    print(c.sql('SELECT * FROM dim_source ORDER BY source_key').df().to_string(index=False))
    print('\nVALIDATION:')
    print((ROOT / 'results/warehouse_checks.json').read_text())
    if a.query:
        q = next((ROOT / 'sql').glob(f'q{a.query}_*.sql'))
        print('\n' + q.name)
        print(c.sql(q.read_text()).df().head(20).to_string(index=False))
    else:
        print('\nSCD HISTORY EXAMPLE:')
        print(
            c.sql(
                'SELECT product_id, product_version, effective_ts, expiry_ts, is_current '
                'FROM dim_product '
                'WHERE product_id = (SELECT product_id FROM dim_product GROUP BY 1 HAVING count(*) > 1 ORDER BY 1 LIMIT 1) '
                'ORDER BY product_version'
            ).df().to_string(index=False)
        )
        print('\nMULTI-SOURCE FRAUD BENCHMARKS:')
        fb = json.loads((ROOT / 'results/fraud_benchmarks.json').read_text())['datasets']
        for ds_key, ds_val in fb.items():
            print(f'--- {ds_key} ---')
            print(json.dumps(ds_val['metrics'], indent=2))
    c.close()


if __name__ == '__main__':
    main()
