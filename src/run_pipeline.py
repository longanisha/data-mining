"""Full sequential runner covering ETL, warehouse, OLAP benchmarks, mining, evaluation, figures, and report."""
import argparse
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CORE_STAGES = ['extract', 'stage', 'warehouse', 'features', 'benchmark', 'mine']
POST_STAGES = ['audit_extra', 'evaluate', 'figures', 'build_report']


def run(core_only: bool = False) -> None:
    env = os.environ.copy()
    env.update(
        PYSPARK_PYTHON=sys.executable,
        SPARK_LOCAL_IP='127.0.0.1',
        OMP_NUM_THREADS='2',
        OPENBLAS_NUM_THREADS='2',
        MKL_NUM_THREADS='2',
    )
    stages = CORE_STAGES if core_only else CORE_STAGES + POST_STAGES
    for name in stages:
        subprocess.run([sys.executable, str(ROOT / 'src' / f'{name}.py')], cwd=ROOT, env=env, check=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Run the ITCS544 end-to-end warehouse and mining pipeline.')
    parser.add_argument('--core-only', action='store_true', help='Stop after mine.py without running post-analysis or report generation.')
    args = parser.parse_args()
    run(core_only=args.core_only)
