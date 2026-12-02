"""Multi-source mining pipeline: session anomaly/clustering + 4-dataset labeled fraud benchmarks."""
import json
import os
import time
from pathlib import Path
import duckdb
import joblib
import numpy as np
import pandas as pd
from sklearn.cluster import MiniBatchKMeans
from sklearn.ensemble import HistGradientBoostingClassifier, IsolationForest, RandomForestClassifier
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    average_precision_score,
    confusion_matrix,
    f1_score,
    precision_recall_curve,
    precision_score,
    recall_score,
    roc_auc_score,
    silhouette_score,
)
from sklearn.model_selection import GridSearchCV, StratifiedKFold, StratifiedShuffleSplit, TimeSeriesSplit
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

ROOT = Path(__file__).resolve().parents[1]
SEED = 544
TUNING_ROWS: list[dict] = []
SCALE_ROWS: list[dict] = []
FEATURE_IMPORTANCE_ROWS: list[dict] = []
LOSS_ROWS: list[dict] = []

LOG_SESSION = [
    'n_events', 'n_products', 'n_categories', 'n_views', 'carts', 'purchases',
    'mean_price', 'sd_price', 'mean_gap', 'sd_gap', 'duration_seconds', 'events_per_minute',
]
RATE_SESSION = [
    'repeat_rate', 'missing_brand_rate', 'missing_category_rate',
    'cart_rate', 'purchase_rate', 'category_entropy',
]


def run_session_mining() -> dict:
    df = pd.read_parquet('data/session_features.parquet')
    raw = df[LOG_SESSION + RATE_SESSION].fillna(0).astype(float)
    raw[LOG_SESSION] = np.log1p(raw[LOG_SESSION])
    tr = df.split.eq('train').to_numpy()
    va = df.split.eq('validation').to_numpy()
    te = df.split.eq('test').to_numpy()

    scaler = StandardScaler().fit(raw.loc[tr])
    X = scaler.transform(raw).astype('float32')
    iso = IsolationForest(n_estimators=100, max_samples=256, random_state=SEED, n_jobs=2).fit(X[tr])
    score = -iso.score_samples(X)
    threshold = float(np.quantile(score[tr], 0.995))

    rng = np.random.default_rng(SEED)
    vi = rng.choice(np.where(va)[0], min(2000, int(va.sum())), replace=False)
    candidates = []
    models = {}
    for k in [3, 4, 5, 6]:
        m = MiniBatchKMeans(n_clusters=k, batch_size=4096, n_init=3, random_state=SEED).fit(X[tr])
        labels = m.predict(X[vi])
        sil = float(silhouette_score(X[vi], labels)) if len(np.unique(labels)) > 1 else -1.0
        candidates.append({'k': k, 'validation_silhouette': sil})
        models[k] = m

    best = max(candidates, key=lambda x: x['validation_silhouette'])
    km = models[best['k']]
    clusters = km.predict(X)
    ti = rng.choice(np.where(te)[0], min(2000, int(te.sum())), replace=False)
    test_sil = float(silhouette_score(X[ti], clusters[ti]))
    pd.DataFrame(candidates).to_csv('results/cluster_selection.csv', index=False)

    out = df[['session_key', 'split', 'n_events', 'n_products', 'duration_seconds', 'events_per_minute', 'purchases']].copy()
    out['cluster'] = clusters
    out['anomaly_score'] = score
    out['flagged'] = score >= threshold
    out.to_parquet('data/session_scores.parquet', index=False)

    df['cluster'] = clusters
    df['anomaly_score'] = score
    df['flagged'] = score >= threshold
    profiles = df.loc[te].groupby('cluster').agg(
        sessions=('session_key', 'size'),
        events=('n_events', 'mean'),
        products=('n_products', 'mean'),
        duration=('duration_seconds', 'mean'),
        purchase_rate=('purchase_rate', 'mean'),
        flag_rate=('flagged', 'mean'),
    )
    profiles.to_csv('results/cluster_profiles.csv')

    top = out.loc[te].nlargest(100, 'anomaly_score').copy()
    top['review_label'] = ''
    top['review_notes'] = ''
    top.to_csv('results/review_queue.csv', index=False)

    baseline_threshold = float(np.quantile(df.loc[tr, 'events_per_minute'], 0.995))
    metrics = {
        'features': LOG_SESSION + RATE_SESSION,
        'train_sessions': int(tr.sum()),
        'validation_sessions': int(va.sum()),
        'test_sessions': int(te.sum()),
        'if_threshold_train_q995': threshold,
        'test_flagged': int((score[te] >= threshold).sum()),
        'velocity_threshold_train_q995': baseline_threshold,
        'velocity_test_flagged': int((df.loc[te, 'events_per_minute'] > baseline_threshold).sum()),
        'selected_k': best['k'],
        'validation_silhouette': best['validation_silhouette'],
        'test_silhouette': test_sil,
        'silhouette_sample': len(ti),
        'no_fraud_labels': True,
    }
    joblib.dump(
        {
            'scaler': scaler,
            'isolation_forest': iso,
            'kmeans': km,
            'features': LOG_SESSION + RATE_SESSION,
            'log_features': LOG_SESSION,
            'threshold': threshold,
        },
        'models/session_models.joblib',
    )
    Path('results/session_mining.json').write_text(json.dumps(metrics, indent=2))
    print('Session mining:', metrics, flush=True)
    return metrics


def _best_f1_threshold(y_val: np.ndarray, val_scores: np.ndarray) -> float:
    p, r, thresholds = precision_recall_curve(y_val, val_scores)
    if len(thresholds) == 0:
        return float(np.median(val_scores))
    f = 2.0 * p[:-1] * r[:-1] / np.maximum(p[:-1] + r[:-1], 1e-15)
    return float(thresholds[int(np.argmax(f))])


def _score_row(name: str, y_test: np.ndarray, test_scores: np.ndarray, threshold: float, subgroup_masks: dict | None = None) -> dict:
    pred = test_scores >= threshold
    row = {
        'model': name,
        'threshold_validation_max_f1': threshold,
        'test_average_precision': float(average_precision_score(y_test, test_scores)),
        'test_roc_auc': float(roc_auc_score(y_test, test_scores)),
        'test_precision': float(precision_score(y_test, pred, zero_division=0)),
        'test_recall': float(recall_score(y_test, pred, zero_division=0)),
        'test_f1': float(f1_score(y_test, pred, zero_division=0)),
        'confusion_tn_fp_fn_tp': [int(x) for x in confusion_matrix(y_test, pred).ravel().tolist()],
    }
    if subgroup_masks:
        sub = {}
        for sg_name, sg_mask in subgroup_masks.items():
            if sg_mask.sum() > 0 and y_test[sg_mask].sum() > 0:
                sg_pred = pred[sg_mask]
                sub[sg_name] = {
                    'n': int(sg_mask.sum()),
                    'frauds': int(y_test[sg_mask].sum()),
                    'ap': float(average_precision_score(y_test[sg_mask], test_scores[sg_mask])),
                    'precision': float(precision_score(y_test[sg_mask], sg_pred, zero_division=0)),
                    'recall': float(recall_score(y_test[sg_mask], sg_pred, zero_division=0)),
                    'f1': float(f1_score(y_test[sg_mask], sg_pred, zero_division=0)),
                }
        row['subgroups'] = sub
    return row


def evaluate_dataset(
    dataset_key: str,
    X_raw: np.ndarray,
    y: np.ndarray,
    tr: np.ndarray,
    va: np.ndarray,
    te: np.ndarray,
    baseline_name: str,
    baseline_va: np.ndarray,
    baseline_te: np.ndarray,
    rf_estimators: int = 80,
    subgroup_te: dict | None = None,
    save_ulb_compat: bool = False,
    feature_names: list[str] | None = None,
) -> tuple[dict, dict]:
    imputer = SimpleImputer(strategy='median').fit(X_raw[tr])
    X_imp = imputer.transform(X_raw)
    scaler = StandardScaler().fit(X_imp[tr])
    X = scaler.transform(X_imp).astype('float32')

    models = {
        'isolation_forest': IsolationForest(n_estimators=100, max_samples=256, random_state=SEED, n_jobs=2),
        'logistic_regression': LogisticRegression(class_weight='balanced', max_iter=600, random_state=SEED),
        'random_forest': RandomForestClassifier(
            n_estimators=rf_estimators, max_depth=12, min_samples_leaf=2,
            class_weight='balanced_subsample', n_jobs=2, random_state=SEED,
        ),
        'hist_gradient_boosting': HistGradientBoostingClassifier(
            max_iter=120, max_depth=8, class_weight='balanced', early_stopping=True, random_state=SEED,
        ),
    }

    cv = StratifiedKFold(n_splits=3, shuffle=True, random_state=SEED) if dataset_key == 'behavior' else TimeSeriesSplit(n_splits=3)
    logistic_pipeline = Pipeline([
        ('imputer', SimpleImputer(strategy='median')),
        ('scaler', StandardScaler()),
        ('classifier', LogisticRegression(class_weight='balanced', max_iter=600, random_state=SEED)),
    ])
    logistic_search = GridSearchCV(
        logistic_pipeline,
        {'classifier__C': [0.1, 1.0, 10.0]},
        scoring='average_precision',
        cv=cv,
        n_jobs=1,
        refit=True,
        return_train_score=False,
    )
    cv_start = time.perf_counter()
    logistic_search.fit(X_raw[tr], y[tr])
    cv_seconds = time.perf_counter() - cv_start
    models['logistic_regression'] = LogisticRegression(
        C=float(logistic_search.best_params_['classifier__C']),
        class_weight='balanced', max_iter=600, random_state=SEED,
    )
    cv_rows = [
        {'dataset': dataset_key, 'C': float(params['classifier__C']), 'mean_average_precision': float(mean), 'std_average_precision': float(std)}
        for params, mean, std in zip(
            logistic_search.cv_results_['params'],
            logistic_search.cv_results_['mean_test_score'],
            logistic_search.cv_results_['std_test_score'],
        )
    ]
    TUNING_ROWS.extend(cv_rows)
    train_count = int(tr.sum())
    train_X, train_y = X[tr], y[tr]
    for fraction in (0.25, 0.5, 1.0):
        size = max(10, int(train_count * fraction))
        sample = np.linspace(0, train_count - 1, size, dtype=int)
        scale_model = LogisticRegression(C=float(logistic_search.best_params_['classifier__C']), class_weight='balanced', max_iter=600, random_state=SEED)
        scale_start = time.perf_counter()
        scale_model.fit(train_X[sample], train_y[sample])
        SCALE_ROWS.append({
            'dataset': dataset_key,
            'training_rows': int(size),
            'fraction_of_train': fraction,
            'fit_seconds': time.perf_counter() - scale_start,
        })

    results = []
    saved = {}
    test_scores_map = {}

    for name, m in models.items():
        fit_seconds = float(logistic_search.refit_time_) if name == 'logistic_regression' else 0.0
        if name == 'isolation_forest':
            fit_start = time.perf_counter()
            m.fit(X[tr])
            fit_seconds = time.perf_counter() - fit_start
            sv = -m.score_samples(X[va])
            st = -m.score_samples(X[te])
        elif name == 'logistic_regression':
            fit_start = time.perf_counter()
            m.fit(X[tr], y[tr])
            fit_seconds = time.perf_counter() - fit_start
            sv = m.predict_proba(X[va])[:, 1]
            st = m.predict_proba(X[te])[:, 1]
        else:
            fit_start = time.perf_counter()
            m.fit(X[tr], y[tr])
            fit_seconds = time.perf_counter() - fit_start
            sv = m.predict_proba(X[va])[:, 1]
            st = m.predict_proba(X[te])[:, 1]

        th = _best_f1_threshold(y[va], sv)
        row = _score_row(name, y[te], st, th, subgroup_te)
        row['training_seconds'] = fit_seconds
        row['validation_average_precision'] = float(average_precision_score(y[va], sv))
        if name == 'hist_gradient_boosting':
            train_curve = getattr(m, 'train_score_', [])
            validation_curve = getattr(m, 'validation_score_', [])
            for iteration, (train_score, validation_score) in enumerate(zip(train_curve, validation_curve), start=0):
                LOSS_ROWS.append({
                    'dataset': dataset_key,
                    'iteration': iteration,
                    'train_log_loss': float(-train_score),
                    'validation_log_loss': float(-validation_score),
                })
        if name == 'logistic_regression':
            row['cross_validation'] = {
                'strategy': 'stratified_kfold' if dataset_key == 'behavior' else 'time_series_split',
                'folds': 3,
                'candidate_C': [0.1, 1.0, 10.0],
                'best_C': float(logistic_search.best_params_['classifier__C']),
                'best_mean_average_precision': float(logistic_search.best_score_),
                'search_seconds': cv_seconds,
            }
        results.append(row)
        test_scores_map[name] = st
        saved[name] = m
        if name == 'random_forest':
            names = feature_names or [f'feature_{i}' for i in range(len(m.feature_importances_))]
            if len(names) != len(m.feature_importances_):
                raise ValueError(f'{dataset_key}: feature name count does not match model inputs')
            order = np.argsort(m.feature_importances_)[::-1][:20]
            FEATURE_IMPORTANCE_ROWS.extend({
                'dataset': dataset_key,
                'feature': names[int(i)],
                'importance': float(m.feature_importances_[i]),
            } for i in order)

        p, r, _ = precision_recall_curve(y[te], st)
        # Downsample PR curve points above 50k rows for compact artifact storage while retaining full shape.
        if len(p) > 20000:
            idx = np.unique(np.linspace(0, len(p) - 1, 20000, dtype=int))
            p, r = p[idx], r[idx]
        pd.DataFrame({'precision': p, 'recall': r}).to_csv(f'results/pr_{dataset_key}_{name}.csv', index=False)
        if save_ulb_compat and name in ('isolation_forest', 'logistic_regression', 'random_forest'):
            pd.DataFrame({'precision': p, 'recall': r}).to_csv(f'results/pr_{name}.csv', index=False)
        print(f'[{dataset_key}] {name}: AP={row["test_average_precision"]:.3f} F1={row["test_f1"]:.3f}', flush=True)

    th_base = _best_f1_threshold(y[va], baseline_va)
    results.append(_score_row(baseline_name, y[te], baseline_te, th_base, subgroup_te))

    bundle = {
        'imputer': imputer,
        'scaler': scaler,
        'models': saved,
        'test_scores': test_scores_map,
        'y_test': y[te],
    }
    return {'metrics': results}, bundle


def run_fraud_benchmarks() -> dict:
    t0 = time.perf_counter()
    TUNING_ROWS.clear()
    SCALE_ROWS.clear()
    FEATURE_IMPORTANCE_ROWS.clear()
    LOSS_ROWS.clear()
    c = duckdb.connect('data/warehouse.duckdb', read_only=True)
    c.execute("SET threads=2; SET memory_limit='3GB';")

    all_benchmarks = {}
    bundles = {}

    # 1. ULB/Worldline Credit Card (chronological 60/20/20 split).
    cards = c.sql(
        'SELECT f.transaction_key, f.elapsed_seconds, f.amount, f.pca_features, o.is_fraud '
        'FROM fact_card_transaction f JOIN card_outcome o USING (transaction_key) '
        'ORDER BY f.elapsed_seconds, f.transaction_key'
    ).df()
    X_ulb = np.column_stack([np.stack(cards.pca_features.to_numpy()), np.log1p(cards.amount.to_numpy())])
    names_ulb = [f'V{i}' for i in range(1, 29)] + ['log1p_amount']
    y_ulb = cards.is_fraud.to_numpy()
    times_ulb = cards.elapsed_seconds.to_numpy()
    cut1, cut2 = np.quantile(times_ulb, [0.6, 0.8])
    tr, va, te = times_ulb < cut1, (times_ulb >= cut1) & (times_ulb < cut2), times_ulb >= cut2
    ulb_res, ulb_bundle = evaluate_dataset(
        'ulb', X_ulb, y_ulb, tr, va, te,
        'amount_baseline', cards.loc[va, 'amount'].to_numpy(), cards.loc[te, 'amount'].to_numpy(),
        rf_estimators=100, save_ulb_compat=True, feature_names=names_ulb,
    )
    ulb_splits = {
        name: {'n': int(m.sum()), 'frauds': int(y_ulb[m].sum()), 'min_elapsed': float(times_ulb[m].min()), 'max_elapsed': float(times_ulb[m].max())}
        for name, m in [('train', tr), ('validation', va), ('test', te)]
    }
    ulb_payload = {
        'splits': ulb_splits,
        'cutoffs': [float(cut1), float(cut2)],
        'features': 'V1..V28 plus log1p(Amount); Time only for temporal split; Class excluded from X',
        'metrics': ulb_res['metrics'],
        'seconds_total_mining': 0.0,
    }
    ulb_bundle['transaction_key_test'] = cards.loc[te, 'transaction_key'].to_numpy()
    ulb_bundle['elapsed_seconds_test'] = times_ulb[te]
    joblib.dump(
        {'scaler': ulb_bundle['scaler'], 'models': {k: v for k, v in ulb_bundle['models'].items() if k in ('isolation_forest', 'logistic_regression', 'random_forest')}, 'features': 'V1..V28,log1p(Amount)'},
        'models/card_models.joblib',
    )
    all_benchmarks['ulb_card'] = ulb_payload
    bundles['ulb_card'] = ulb_bundle
    del cards, X_ulb

    # 2. IEEE-CIS E-Commerce CNP Fraud (chronological 60/20/20 split on TransactionDT).
    ieee = c.sql('''
        SELECT f.transaction_key, f.elapsed_seconds, f.hour_in_day, f.product_cd, f.amount,
               f.addr1, f.addr2, f.dist1, f.dist2,
               f.has_identity::INT AS has_identity,
               f.device_missing::INT AS device_missing,
               f.email_missing::INT AS email_missing,
               f.card_missing::INT AS card_missing,
               cp.card_network, cp.card_type, cp.card1, cp.card2, cp.card3, cp.card5,
               dv.device_type, em.p_emaildomain,
               f.c_features, f.d_features, f.id_features, f.v_features,
               o.is_fraud
        FROM fact_ieee_transaction f
        JOIN dim_card_profile cp USING (card_profile_key)
        JOIN dim_device dv USING (device_key)
        JOIN dim_email_domain em USING (email_domain_key)
        JOIN ieee_outcome o USING (transaction_key)
        ORDER BY f.elapsed_seconds, f.transaction_key
    ''').df()
    top_emails = ieee['p_emaildomain'].value_counts().nlargest(10).index
    ieee['p_email_top'] = np.where(ieee['p_emaildomain'].isin(top_emails), ieee['p_emaildomain'], 'Other')
    cat_ieee = pd.get_dummies(ieee[['product_cd', 'device_type', 'card_network', 'card_type', 'p_email_top']], dtype=float)
    ieee_numeric_names = ['log1p_amount'] + ['hour_in_day', 'addr1', 'addr2', 'dist1', 'dist2', 'has_identity', 'device_missing', 'email_missing', 'card_missing', 'card1', 'card2', 'card3', 'card5']
    num_ieee = np.column_stack([
        np.log1p(ieee['amount'].to_numpy()),
        ieee[['hour_in_day', 'addr1', 'addr2', 'dist1', 'dist2', 'has_identity', 'device_missing', 'email_missing', 'card_missing', 'card1', 'card2', 'card3', 'card5']].to_numpy(dtype=float),
        np.stack(ieee['c_features'].to_numpy()),
        np.stack(ieee['d_features'].to_numpy()),
        np.stack(ieee['id_features'].to_numpy()),
        np.stack(ieee['v_features'].to_numpy()),
        cat_ieee.to_numpy(dtype=float),
    ])
    ieee_feature_names = (ieee_numeric_names + [f'C{i}' for i in range(1, 15)] + [f'D{i}' for i in range(1, 16)] + [f'id_{i:02d}' for i in range(1, 12)] + [f'V{i}' for i in list(range(95, 138)) + list(range(279, 322))] + cat_ieee.columns.tolist())
    y_ieee = ieee.is_fraud.to_numpy()
    t_ieee = ieee.elapsed_seconds.to_numpy()
    ic1, ic2 = np.quantile(t_ieee, [0.6, 0.8])
    tr, va, te = t_ieee < ic1, (t_ieee >= ic1) & (t_ieee < ic2), t_ieee >= ic2
    sub_ieee = {
        'desktop': (ieee.loc[te, 'device_type'] == 'desktop').to_numpy(),
        'mobile': (ieee.loc[te, 'device_type'] == 'mobile').to_numpy(),
        'no_device_identity': (ieee.loc[te, 'device_type'] == 'Unknown').to_numpy(),
    }
    ieee_res, ieee_bundle = evaluate_dataset(
        'ieee', num_ieee, y_ieee, tr, va, te,
        'amount_baseline', ieee.loc[va, 'amount'].to_numpy(), ieee.loc[te, 'amount'].to_numpy(),
        rf_estimators=80, subgroup_te=sub_ieee, feature_names=ieee_feature_names,
    )
    all_benchmarks['ieee_cis'] = {
        'splits': {
            name: {'n': int(m.sum()), 'frauds': int(y_ieee[m].sum()), 'min_elapsed': float(t_ieee[m].min()), 'max_elapsed': float(t_ieee[m].max())}
            for name, m in [('train', tr), ('validation', va), ('test', te)]
        },
        'cutoffs': [float(ic1), float(ic2)],
        'n_features': int(num_ieee.shape[1]),
        'metrics': ieee_res['metrics'],
    }
    bundles['ieee_cis'] = ieee_bundle
    del ieee, num_ieee, cat_ieee

    # 3. Sparkov Calendar-Dated Merchant & Online Channel Fraud (chronological 60/20/20 on unix_time).
    sp = pd.read_parquet('data/sparkov_features.parquet')
    cat_sp = pd.get_dummies(sp[['category', 'gender']], dtype=float)
    sparkov_numeric_names = ['log1p_amount', 'log1p_distance_km', 'log1p_city_pop', 'log1p_secs_since_prev_tx', 'is_online_channel', 'trans_hour', 'trans_weekday', 'amt_ratio_prev10', 'amt_z_prev10', 'tx_count_1h', 'tx_count_24h']
    X_sp = np.column_stack([
        np.log1p(sp['amount'].to_numpy()),
        np.log1p(sp['distance_km'].to_numpy()),
        np.log1p(sp['city_pop'].to_numpy()),
        np.log1p(np.maximum(sp['secs_since_prev_tx'].to_numpy(), 0.0)),
        sp[['is_online_channel', 'trans_hour', 'trans_weekday', 'amt_ratio_prev10', 'amt_z_prev10', 'tx_count_1h', 'tx_count_24h']].to_numpy(dtype=float),
        cat_sp.to_numpy(dtype=float),
    ])
    y_sp = sp.is_fraud.to_numpy()
    t_sp = sp.unix_time.to_numpy()
    sc1, sc2 = np.quantile(t_sp, [0.6, 0.8])
    tr, va, te = t_sp < sc1, (t_sp >= sc1) & (t_sp < sc2), t_sp >= sc2
    sub_sp = {
        'online_net': (sp.loc[te, 'is_online_channel'] == 1).to_numpy(),
        'in_person_pos': (sp.loc[te, 'is_online_channel'] == 0).to_numpy(),
    }
    sp_res, sp_bundle = evaluate_dataset(
        'sparkov', X_sp, y_sp, tr, va, te,
        'amount_baseline', sp.loc[va, 'amount'].to_numpy(), sp.loc[te, 'amount'].to_numpy(),
        rf_estimators=80, subgroup_te=sub_sp, feature_names=sparkov_numeric_names + cat_sp.columns.tolist(),
    )
    all_benchmarks['sparkov_merchant'] = {
        'splits': {
            name: {'n': int(m.sum()), 'frauds': int(y_sp[m].sum()), 'earliest': str(sp.loc[m, 'trans_ts'].min()), 'latest': str(sp.loc[m, 'trans_ts'].max())}
            for name, m in [('train', tr), ('validation', va), ('test', te)]
        },
        'n_features': int(X_sp.shape[1]),
        'metrics': sp_res['metrics'],
    }
    bundles['sparkov_merchant'] = sp_bundle
    del sp, X_sp, cat_sp

    # 4. OpenML 45955 Card Transdata Online-Order Behavioral (stratified 60/20/20 split).
    cb = c.sql('SELECT f.*, o.is_fraud FROM fact_card_behavior f JOIN card_behavior_outcome o USING (transaction_key) ORDER BY f.transaction_key').df()
    c.close()
    behavior_feature_names = ['log1p_distance_from_home', 'log1p_distance_from_last_transaction', 'log1p_purchase_price_ratio', 'repeat_retailer', 'used_chip', 'used_pin_number', 'online_order']
    X_cb = np.column_stack([
        np.log1p(cb['distance_from_home'].to_numpy()),
        np.log1p(cb['distance_from_last_transaction'].to_numpy()),
        np.log1p(cb['ratio_to_median_purchase_price'].to_numpy()),
        cb[['repeat_retailer', 'used_chip', 'used_pin_number', 'online_order']].to_numpy(dtype=float),
    ])
    y_cb = cb.is_fraud.to_numpy()
    sss1 = StratifiedShuffleSplit(n_splits=1, test_size=0.4, random_state=SEED)
    tr_idx, tmp_idx = next(sss1.split(X_cb, y_cb))
    sss2 = StratifiedShuffleSplit(n_splits=1, test_size=0.5, random_state=SEED)
    va_rel, te_rel = next(sss2.split(X_cb[tmp_idx], y_cb[tmp_idx]))
    va_idx, te_idx = tmp_idx[va_rel], tmp_idx[te_rel]
    tr = np.zeros(len(y_cb), dtype=bool); tr[tr_idx] = True
    va = np.zeros(len(y_cb), dtype=bool); va[va_idx] = True
    te = np.zeros(len(y_cb), dtype=bool); te[te_idx] = True
    sub_cb = {
        'online_order_1': (cb.loc[te, 'online_order'] == 1).to_numpy(),
        'online_order_0': (cb.loc[te, 'online_order'] == 0).to_numpy(),
    }
    cb_res, cb_bundle = evaluate_dataset(
        'behavior', X_cb, y_cb, tr, va, te,
        'price_ratio_baseline', cb.loc[va, 'ratio_to_median_purchase_price'].to_numpy(),
        cb.loc[te, 'ratio_to_median_purchase_price'].to_numpy(),
        rf_estimators=80, subgroup_te=sub_cb, feature_names=behavior_feature_names,
    )
    all_benchmarks['card_transdata'] = {
        'splits': {
            name: {'n': int(m.sum()), 'frauds': int(y_cb[m].sum())}
            for name, m in [('train', tr), ('validation', va), ('test', te)]
        },
        'n_features': int(X_cb.shape[1]),
        'metrics': cb_res['metrics'],
    }
    bundles['card_transdata'] = cb_bundle
    del cb, X_cb

    total_sec = time.perf_counter() - t0
    ulb_payload['seconds_total_mining'] = total_sec
    Path('results/card_mining.json').write_text(json.dumps(ulb_payload, indent=2))
    Path('results/fraud_benchmarks.json').write_text(json.dumps({'datasets': all_benchmarks, 'seconds_total_mining': total_sec}, indent=2))
    pd.DataFrame(TUNING_ROWS).to_csv('results/model_tuning.csv', index=False)
    pd.DataFrame(SCALE_ROWS).to_csv('results/model_scaling.csv', index=False)
    pd.DataFrame(FEATURE_IMPORTANCE_ROWS).to_csv('results/model_feature_importance.csv', index=False)
    pd.DataFrame(LOSS_ROWS).to_csv('results/model_loss_curves.csv', index=False)
    joblib.dump(bundles, 'models/fraud_models.joblib')
    return all_benchmarks


def run() -> None:
    os.chdir(ROOT)
    t = time.perf_counter()
    run_session_mining()
    run_fraud_benchmarks()
    print(f'Total mining finished in {time.perf_counter() - t:.1f}s', flush=True)


if __name__ == '__main__':
    run()
