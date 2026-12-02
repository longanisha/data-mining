"""Conditional uncertainty via stratified bootstrap on fixed test sets across all four fraud benchmarks."""
import json
from pathlib import Path
import joblib
import numpy as np
import pandas as pd
from sklearn.metrics import average_precision_score

ROOT = Path(__file__).resolve().parents[1]


def bootstrap_dataset(y: np.ndarray, test_scores: dict, replicates: int = 100) -> list[dict]:
    pos = np.where(y == 1)[0]
    neg = np.where(y == 0)[0]
    out = []
    for name, score in test_scores.items():
        rng = np.random.default_rng(544)
        aps = []
        for _ in range(replicates):
            ix = np.concatenate([rng.choice(pos, len(pos), replace=True), rng.choice(neg, len(neg), replace=True)])
            aps.append(average_precision_score(y[ix], score[ix]))
        lo, hi = np.quantile(aps, [0.025, 0.975])
        out.append({
            'model': name,
            'ap': float(average_precision_score(y, score)),
            'low_95': float(lo),
            'high_95': float(hi),
            'replicates': replicates,
        })
    return out


def run() -> None:
    bundles = joblib.load(ROOT / 'models/fraud_models.joblib')
    all_boot = {}
    for ds_name, bundle in bundles.items():
        all_boot[ds_name] = bootstrap_dataset(bundle['y_test'], bundle['test_scores'])

    ulb = bundles['ulb_card']
    pred = pd.DataFrame({
        'transaction_key': ulb['transaction_key_test'],
        'elapsed_seconds': ulb['elapsed_seconds_test'],
        'is_fraud': ulb['y_test'],
    })
    for name, score in ulb['test_scores'].items():
        pred[name] = score
    pred.to_parquet(ROOT / 'results/card_test_predictions.parquet', index=False)

    # Keep results/bootstrap.json for ULB compatibility alongside full multi-dataset results/fraud_bootstrap.json.
    ulb_compat = [x for x in all_boot['ulb_card'] if x['model'] in ('isolation_forest', 'logistic_regression', 'random_forest')]
    (ROOT / 'results/bootstrap.json').write_text(json.dumps(ulb_compat, indent=2))
    (ROOT / 'results/fraud_bootstrap.json').write_text(json.dumps(all_boot, indent=2))
    print(json.dumps(all_boot, indent=2), flush=True)


if __name__ == '__main__':
    run()
