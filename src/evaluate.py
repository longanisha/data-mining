"""Bootstrap uncertainty, Shapley feature attributions, and actionable business-rule evaluation."""
import json
import math
from pathlib import Path
import duckdb
import joblib
import numpy as np
import pandas as pd
from sklearn.metrics import average_precision_score

from datasets import (
    SEED,
    load_behavior_dataset,
    load_ieee_dataset,
    load_sparkov_dataset,
    load_ulb_dataset,
)

ROOT = Path(__file__).resolve().parents[1]


def bootstrap_dataset(y: np.ndarray, test_scores: dict, replicates: int = 100) -> list[dict]:
    pos = np.where(y == 1)[0]
    neg = np.where(y == 0)[0]
    out = []
    for name, score in test_scores.items():
        rng = np.random.default_rng(SEED)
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


def _stratified_sample_indices(y: np.ndarray, n_pos: int, n_neg: int, rng: np.random.Generator) -> np.ndarray:
    pos = np.where(y == 1)[0]
    neg = np.where(y == 0)[0]
    sel_pos = rng.choice(pos, min(n_pos, len(pos)), replace=False)
    sel_neg = rng.choice(neg, min(n_neg, len(neg)), replace=False)
    return np.concatenate([sel_pos, sel_neg])


def _exact_coalition_shapley(
    model,
    X_explain: np.ndarray,
    X_bg: np.ndarray,
    feature_names: list[str],
) -> pd.DataFrame:
    """Exact coalition Shapley values over all 2^d subsets for low-dimensional feature spaces."""
    n_inst, d = X_explain.shape
    n_bg = X_bg.shape[0]
    n_subsets = 1 << d
    masks = np.array([[(s >> j) & 1 for j in range(d)] for s in range(n_subsets)], dtype=bool)
    subset_sizes = masks.sum(axis=1)

    # Batch evaluate v(S) = E_bg[P(y=1 | x_S, X_bg_{-S})] across all instances, subsets, and backgrounds.
    probs = np.empty((n_inst, n_subsets), dtype=np.float64)
    for i in range(n_inst):
        x_i = X_explain[i]
        # Shape: (n_subsets, n_bg, d)
        X_batch = np.where(masks[:, None, :], x_i[None, None, :], X_bg[None, :, :]).reshape(n_subsets * n_bg, d)
        p_batch = model.predict_proba(X_batch)[:, 1].reshape(n_subsets, n_bg).mean(axis=1)
        probs[i] = p_batch

    fact = [math.factorial(k) for k in range(d + 1)]
    denom = float(fact[d])
    phi = np.zeros((n_inst, d), dtype=np.float64)
    for j in range(d):
        without_j = ~masks[:, j]
        for s_idx in np.where(without_j)[0]:
            k = int(subset_sizes[s_idx])
            weight = fact[k] * fact[d - k - 1] / denom
            s_with_j = s_idx | (1 << j)
            phi[:, j] += weight * (probs[:, s_with_j] - probs[:, s_idx])
    return phi


def _antithetic_coalition_shapley(
    model,
    X_explain: np.ndarray,
    X_bg: np.ndarray,
    group_indices: list[list[int]],
    n_pairs: int = 12,
    rng: np.random.Generator | None = None,
) -> np.ndarray:
    """Antithetic permutation Shapley estimator over grouped feature players."""
    rng = rng or np.random.default_rng(SEED)
    n_inst, d = X_explain.shape
    n_bg = X_bg.shape[0]
    n_players = len(group_indices)
    n_perms = n_pairs * 2

    # Build antithetic permutation list.
    perms = []
    for _ in range(n_pairs):
        p = rng.permutation(n_players)
        perms.append(p)
        perms.append(p[::-1])

    # Precompute cumulative player masks along each permutation: shape (n_perms, n_players + 1, d).
    step_masks = np.zeros((n_perms, n_players + 1, d), dtype=bool)
    for p_idx, perm in enumerate(perms):
        cur = np.zeros(d, dtype=bool)
        for pos, player in enumerate(perm, start=1):
            cur = cur.copy()
            cur[group_indices[player]] = True
            step_masks[p_idx, pos] = cur

    flat_masks = step_masks.reshape(n_perms * (n_players + 1), d)
    phi = np.zeros((n_inst, n_players), dtype=np.float64)

    for i in range(n_inst):
        x_i = X_explain[i]
        X_batch = np.where(flat_masks[:, None, :], x_i[None, None, :], X_bg[None, :, :]).reshape(-1, d)
        p_steps = model.predict_proba(X_batch)[:, 1].reshape(n_perms, n_players + 1, n_bg).mean(axis=2)
        for p_idx, perm in enumerate(perms):
            deltas = p_steps[p_idx, 1:] - p_steps[p_idx, :-1]
            phi[i, perm] += deltas
    phi /= float(n_perms)
    return phi


def compute_shapley_summary(bundles: dict, fb: dict) -> pd.DataFrame:
    """Compute Shapley attributions for the top validation-AP model on each labeled fraud benchmark."""
    con = duckdb.connect(str(ROOT / 'data/warehouse.duckdb'), read_only=True)
    con.execute("SET threads=2; SET memory_limit='3GB';")
    imp_df = pd.read_csv(ROOT / 'results/model_feature_importance.csv')
    loaders = {
        'ulb_card': ('ulb', lambda: load_ulb_dataset(con)),
        'ieee_cis': ('ieee', lambda: load_ieee_dataset(con)),
        'sparkov_merchant': ('sparkov', lambda: load_sparkov_dataset(ROOT / 'data/sparkov_features.parquet')),
        'card_transdata': ('behavior', lambda: load_behavior_dataset(con)),
    }

    rows = []
    rng = np.random.default_rng(SEED)
    for bm_key, (ds_key, loader) in loaders.items():
        data = loader()
        bundle = bundles[bm_key]
        candidates = [
            m for m in fb['datasets'][bm_key]['metrics']
            if not m['model'].endswith('baseline') and 'validation_average_precision' in m
        ]
        best_model_name = max(candidates, key=lambda m: m['validation_average_precision'])['model']
        model = bundle['models'][best_model_name]
        names = bundle.get('feature_names') or data['feature_names']

        X_imp = bundle['imputer'].transform(data['X_raw'])
        X = bundle['scaler'].transform(X_imp).astype('float32')
        X_tr, y_tr = X[data['tr']], data['y'][data['tr']]
        X_te, y_te = X[data['te']], data['y'][data['te']]

        bg_idx = _stratified_sample_indices(y_tr, 6, 6, rng)
        te_idx = _stratified_sample_indices(y_te, 40, 40, rng)
        X_bg = X_tr[bg_idx]
        X_explain = X_te[te_idx]
        y_explain = y_te[te_idx]

        if X.shape[1] <= 8:
            phi = _exact_coalition_shapley(model, X_explain, X_bg, names)
            player_names = names
            method = 'exact_coalition_shapley'
        else:
            top_feats = imp_df.loc[imp_df['dataset'].eq(ds_key)].nlargest(12, 'importance')['feature'].tolist()
            name_to_idx = {n: idx for idx, n in enumerate(names)}
            top_indices = [name_to_idx[f] for f in top_feats if f in name_to_idx]
            used = set(top_indices)
            rest_indices = [idx for idx in range(len(names)) if idx not in used]
            groups = [[idx] for idx in top_indices]
            player_names = [names[idx] for idx in top_indices]
            if rest_indices:
                groups.append(rest_indices)
                player_names.append('residual_other_features')
            phi = _antithetic_coalition_shapley(model, X_explain, X_bg, groups, n_pairs=10, rng=rng)
            method = 'antithetic_coalition_shapley'

        fraud_mask = y_explain == 1
        legit_mask = y_explain == 0
        for col_idx, feat_name in enumerate(player_names):
            if feat_name == 'residual_other_features':
                continue
            vals = phi[:, col_idx]
            rows.append({
                'dataset': ds_key,
                'benchmark': bm_key,
                'model': best_model_name,
                'method': method,
                'feature': feat_name,
                'mean_abs_shap': float(np.mean(np.abs(vals))),
                'mean_shap_fraud': float(np.mean(vals[fraud_mask])) if fraud_mask.any() else 0.0,
                'mean_shap_legit': float(np.mean(vals[legit_mask])) if legit_mask.any() else 0.0,
                'explained_rows': int(len(y_explain)),
                'background_rows': int(len(X_bg)),
            })
        del data, X, X_imp

    con.close()
    shap_df = pd.DataFrame(rows).sort_values(['dataset', 'mean_abs_shap'], ascending=[True, False])
    shap_df.to_csv(ROOT / 'results/model_shap_summary.csv', index=False)
    return shap_df


def _eval_rule(dataset: str, rule_name: str, condition_desc: str, action: str, mask: np.ndarray, y: np.ndarray) -> dict:
    n = int(len(y))
    total_frauds = int(y.sum())
    flagged_n = int(mask.sum())
    flagged_frauds = int(y[mask].sum()) if flagged_n > 0 else 0
    base_rate = float(total_frauds / n) if n > 0 else 0.0
    precision = float(flagged_frauds / flagged_n) if flagged_n > 0 else 0.0
    recall = float(flagged_frauds / total_frauds) if total_frauds > 0 else 0.0
    lift = float(precision / base_rate) if base_rate > 0 else 0.0
    return {
        'dataset': dataset,
        'rule_name': rule_name,
        'condition': condition_desc,
        'recommended_action': action,
        'test_rows': n,
        'flagged_rows': flagged_n,
        'flagged_share': float(flagged_n / n) if n > 0 else 0.0,
        'flagged_frauds': flagged_frauds,
        'precision': precision,
        'recall': recall,
        'base_prevalence': base_rate,
        'lift': lift,
    }


def evaluate_actionable_rules() -> list[dict]:
    """Evaluate interpretable fraud and session-triage rules on held-out test splits."""
    con = duckdb.connect(str(ROOT / 'data/warehouse.duckdb'), read_only=True)
    con.execute("SET threads=2; SET memory_limit='3GB';")
    rules = []

    # 1. ULB/Worldline held-out test split
    ulb = load_ulb_dataset(con)
    uf = ulb['frame'].loc[ulb['te']]
    uy = ulb['y'][ulb['te']]
    pca_te = np.stack(uf['pca_features'].to_numpy())
    v10 = pca_te[:, 9]
    v12 = pca_te[:, 11]
    v14 = pca_te[:, 13]
    rules.append(_eval_rule(
        'ulb_card', 'ulb_severe_pca_shift', 'V14 <= -3.0 AND V12 <= -2.5',
        'Immediate step-up / block review', (v14 <= -3.0) & (v12 <= -2.5), uy,
    ))
    rules.append(_eval_rule(
        'ulb_card', 'ulb_dual_component_alert', 'V14 <= -2.5 AND V10 <= -1.5',
        'High-priority card analyst queue', (v14 <= -2.5) & (v10 <= -1.5), uy,
    ))

    # 2. IEEE-CIS held-out test split
    ieee = load_ieee_dataset(con)
    ef = ieee['frame'].loc[ieee['te']]
    ey = ieee['y'][ieee['te']]
    rules.append(_eval_rule(
        'ieee_cis', 'ieee_mobile_product_c', "ProductCD == 'C' AND device_type == 'mobile'",
        'Require 3DS/OTP on mobile product C', (ef['product_cd'] == 'C').to_numpy() & (ef['device_type'] == 'mobile').to_numpy(), ey,
    ))
    rules.append(_eval_rule(
        'ieee_cis', 'ieee_high_c_velocity', 'C13 >= 20 AND C14 >= 10 AND ProductCD == C',
        'Hold checkout for velocity verification', (
            (np.stack(ef['c_features'].to_numpy())[:, 12] >= 20)
            & (np.stack(ef['c_features'].to_numpy())[:, 13] >= 10)
            & (ef['product_cd'] == 'C').to_numpy()
        ), ey,
    ))

    # 3. Sparkov held-out test split
    sp = load_sparkov_dataset(ROOT / 'data/sparkov_features.parquet')
    sf = sp['frame'].loc[sp['te']]
    sy = sp['y'][sp['te']]
    rules.append(_eval_rule(
        'sparkov_merchant', 'sparkov_online_amount_spike', 'is_online_channel == 1 AND amt_z_prev10 >= 2.5',
        'Trigger real-time CNP verification', (sf['is_online_channel'] == 1).to_numpy() & (sf['amt_z_prev10'] >= 2.5).to_numpy(), sy,
    ))
    rules.append(_eval_rule(
        'sparkov_merchant', 'sparkov_night_high_amount', '(trans_hour >= 22 OR trans_hour <= 3) AND amount >= 250',
        'Escalate overnight high-ticket charge', ((sf['trans_hour'] >= 22) | (sf['trans_hour'] <= 3)).to_numpy() & (sf['amount'] >= 250).to_numpy(), sy,
    ))

    # 4. OpenML 45955 held-out test split
    cb = load_behavior_dataset(con)
    cf = cb['frame'].loc[cb['te']]
    cy = cb['y'][cb['te']]
    rules.append(_eval_rule(
        'card_transdata', 'openml_online_no_chip_pin', 'online_order == 1 AND used_chip == 0 AND used_pin_number == 0',
        'Enforce MFA on card-not-present without PIN/chip',
        (cf['online_order'] == 1).to_numpy() & (cf['used_chip'] == 0).to_numpy() & (cf['used_pin_number'] == 0).to_numpy(), cy,
    ))
    rules.append(_eval_rule(
        'card_transdata', 'openml_online_price_ratio_4x', 'online_order == 1 AND ratio_to_median_purchase_price >= 4.0',
        'Hold high-ratio online order',
        (cf['online_order'] == 1).to_numpy() & (cf['ratio_to_median_purchase_price'] >= 4.0).to_numpy(), cy,
    ))

    con.close()

    # 5. REES46 unlabeled test session workload rules
    sess = pd.read_parquet(ROOT / 'data/session_scores.parquet')
    sess_te = sess.loc[sess['split'].eq('test')]
    n_sess = len(sess_te)
    for rname, cond, act, smask in [
        ('rees46_velocity_triage', 'events_per_minute > 12.0 (unlabeled test)', 'Bot / scraper rate-limit audit', (sess_te['events_per_minute'] > 12.0).to_numpy()),
        ('rees46_if_flagged', 'IsolationForest score >= train q99.5 (unlabeled test)', 'Behavioral anomaly review queue', sess_te['flagged'].to_numpy()),
        ('rees46_high_intent_cluster', 'Cluster == 1 (high purchase share, unlabeled test)', 'Checkout conversion protection', (sess_te['cluster'] == 1).to_numpy()),
    ]:
        flagged_n = int(smask.sum())
        rules.append({
            'dataset': 'rees46_clickstream',
            'rule_name': rname,
            'condition': cond,
            'recommended_action': act,
            'test_rows': int(n_sess),
            'flagged_rows': flagged_n,
            'flagged_share': float(flagged_n / n_sess) if n_sess > 0 else 0.0,
            'flagged_frauds': None,
            'precision': None,
            'recall': None,
            'base_prevalence': None,
            'lift': None,
        })

    pd.DataFrame(rules).to_csv(ROOT / 'results/actionable_rules.csv', index=False)
    (ROOT / 'results/actionable_rules.json').write_text(json.dumps(rules, indent=2))
    return rules


def run() -> None:
    bundles = joblib.load(ROOT / 'models/fraud_models.joblib')
    fb = json.loads((ROOT / 'results/fraud_benchmarks.json').read_text())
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

    shap_df = compute_shapley_summary(bundles, fb)
    rules = evaluate_actionable_rules()
    print(f'Bootstrap complete; Shapley rows={len(shap_df)}, actionable rules={len(rules)}', flush=True)


if __name__ == '__main__':
    run()
