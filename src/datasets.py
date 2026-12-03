"""Shared feature-matrix builders for the four labeled fraud benchmarks."""
from pathlib import Path
import duckdb
import numpy as np
import pandas as pd
from sklearn.model_selection import StratifiedShuffleSplit

SEED = 544


def load_ulb_dataset(con: duckdb.DuckDBPyConnection) -> dict:
    """Load ULB/Worldline credit-card features and chronological 60/20/20 splits."""
    cards = con.sql(
        'SELECT f.transaction_key, f.elapsed_seconds, f.amount, f.pca_features, o.is_fraud '
        'FROM fact_card_transaction f JOIN card_outcome o USING (transaction_key) '
        'ORDER BY f.elapsed_seconds, f.transaction_key'
    ).df()
    X = np.column_stack([np.stack(cards.pca_features.to_numpy()), np.log1p(cards.amount.to_numpy())])
    names = [f'V{i}' for i in range(1, 29)] + ['log1p_amount']
    y = cards.is_fraud.to_numpy()
    times = cards.elapsed_seconds.to_numpy()
    cut1, cut2 = np.quantile(times, [0.6, 0.8])
    tr, va, te = times < cut1, (times >= cut1) & (times < cut2), times >= cut2
    return {
        'dataset_key': 'ulb',
        'benchmark_key': 'ulb_card',
        'X_raw': X,
        'y': y,
        'tr': tr,
        'va': va,
        'te': te,
        'feature_names': names,
        'baseline_name': 'amount_baseline',
        'baseline_va': cards.loc[va, 'amount'].to_numpy(),
        'baseline_te': cards.loc[te, 'amount'].to_numpy(),
        'cutoffs': [float(cut1), float(cut2)],
        'times': times,
        'frame': cards,
        'subgroup_te': None,
    }


def load_ieee_dataset(con: duckdb.DuckDBPyConnection) -> dict:
    """Load IEEE-CIS e-commerce CNP features and chronological 60/20/20 splits."""
    ieee = con.sql('''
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
    numeric_names = [
        'log1p_amount', 'hour_in_day', 'addr1', 'addr2', 'dist1', 'dist2',
        'has_identity', 'device_missing', 'email_missing', 'card_missing',
        'card1', 'card2', 'card3', 'card5',
    ]
    X = np.column_stack([
        np.log1p(ieee['amount'].to_numpy()),
        ieee[[
            'hour_in_day', 'addr1', 'addr2', 'dist1', 'dist2',
            'has_identity', 'device_missing', 'email_missing', 'card_missing',
            'card1', 'card2', 'card3', 'card5',
        ]].to_numpy(dtype=float),
        np.stack(ieee['c_features'].to_numpy()),
        np.stack(ieee['d_features'].to_numpy()),
        np.stack(ieee['id_features'].to_numpy()),
        np.stack(ieee['v_features'].to_numpy()),
        cat_ieee.to_numpy(dtype=float),
    ])
    names = (
        numeric_names
        + [f'C{i}' for i in range(1, 15)]
        + [f'D{i}' for i in range(1, 16)]
        + [f'id_{i:02d}' for i in range(1, 12)]
        + [f'V{i}' for i in list(range(95, 138)) + list(range(279, 322))]
        + cat_ieee.columns.tolist()
    )
    y = ieee.is_fraud.to_numpy()
    times = ieee.elapsed_seconds.to_numpy()
    ic1, ic2 = np.quantile(times, [0.6, 0.8])
    tr, va, te = times < ic1, (times >= ic1) & (times < ic2), times >= ic2
    sub = {
        'desktop': (ieee.loc[te, 'device_type'] == 'desktop').to_numpy(),
        'mobile': (ieee.loc[te, 'device_type'] == 'mobile').to_numpy(),
        'no_device_identity': (ieee.loc[te, 'device_type'] == 'Unknown').to_numpy(),
    }
    return {
        'dataset_key': 'ieee',
        'benchmark_key': 'ieee_cis',
        'X_raw': X,
        'y': y,
        'tr': tr,
        'va': va,
        'te': te,
        'feature_names': names,
        'baseline_name': 'amount_baseline',
        'baseline_va': ieee.loc[va, 'amount'].to_numpy(),
        'baseline_te': ieee.loc[te, 'amount'].to_numpy(),
        'cutoffs': [float(ic1), float(ic2)],
        'times': times,
        'frame': ieee,
        'subgroup_te': sub,
    }


def load_sparkov_dataset(parquet_path: str | Path = 'data/sparkov_features.parquet') -> dict:
    """Load Sparkov longitudinal features and chronological 60/20/20 splits."""
    sp = pd.read_parquet(parquet_path)
    cat_sp = pd.get_dummies(sp[['category', 'gender']], dtype=float)
    numeric_names = [
        'log1p_amount', 'log1p_distance_km', 'log1p_city_pop', 'log1p_secs_since_prev_tx',
        'is_online_channel', 'trans_hour', 'trans_weekday',
        'amt_ratio_prev10', 'amt_z_prev10', 'tx_count_1h', 'tx_count_24h',
    ]
    X = np.column_stack([
        np.log1p(sp['amount'].to_numpy()),
        np.log1p(sp['distance_km'].to_numpy()),
        np.log1p(sp['city_pop'].to_numpy()),
        np.log1p(np.maximum(sp['secs_since_prev_tx'].to_numpy(), 0.0)),
        sp[['is_online_channel', 'trans_hour', 'trans_weekday', 'amt_ratio_prev10', 'amt_z_prev10', 'tx_count_1h', 'tx_count_24h']].to_numpy(dtype=float),
        cat_sp.to_numpy(dtype=float),
    ])
    names = numeric_names + cat_sp.columns.tolist()
    y = sp.is_fraud.to_numpy()
    times = sp.unix_time.to_numpy()
    sc1, sc2 = np.quantile(times, [0.6, 0.8])
    tr, va, te = times < sc1, (times >= sc1) & (times < sc2), times >= sc2
    sub = {
        'online_net': (sp.loc[te, 'is_online_channel'] == 1).to_numpy(),
        'in_person_pos': (sp.loc[te, 'is_online_channel'] == 0).to_numpy(),
    }
    return {
        'dataset_key': 'sparkov',
        'benchmark_key': 'sparkov_merchant',
        'X_raw': X,
        'y': y,
        'tr': tr,
        'va': va,
        'te': te,
        'feature_names': names,
        'baseline_name': 'amount_baseline',
        'baseline_va': sp.loc[va, 'amount'].to_numpy(),
        'baseline_te': sp.loc[te, 'amount'].to_numpy(),
        'cutoffs': [float(sc1), float(sc2)],
        'times': times,
        'frame': sp,
        'subgroup_te': sub,
    }


def load_behavior_dataset(con: duckdb.DuckDBPyConnection) -> dict:
    """Load OpenML 45955 behavioral features and stratified 60/20/20 splits."""
    cb = con.sql(
        'SELECT f.*, o.is_fraud FROM fact_card_behavior f '
        'JOIN card_behavior_outcome o USING (transaction_key) ORDER BY f.transaction_key'
    ).df()
    names = [
        'log1p_distance_from_home', 'log1p_distance_from_last_transaction',
        'log1p_purchase_price_ratio', 'repeat_retailer',
        'used_chip', 'used_pin_number', 'online_order',
    ]
    X = np.column_stack([
        np.log1p(cb['distance_from_home'].to_numpy()),
        np.log1p(cb['distance_from_last_transaction'].to_numpy()),
        np.log1p(cb['ratio_to_median_purchase_price'].to_numpy()),
        cb[['repeat_retailer', 'used_chip', 'used_pin_number', 'online_order']].to_numpy(dtype=float),
    ])
    y = cb.is_fraud.to_numpy()
    sss1 = StratifiedShuffleSplit(n_splits=1, test_size=0.4, random_state=SEED)
    tr_idx, tmp_idx = next(sss1.split(X, y))
    sss2 = StratifiedShuffleSplit(n_splits=1, test_size=0.5, random_state=SEED)
    va_rel, te_rel = next(sss2.split(X[tmp_idx], y[tmp_idx]))
    va_idx, te_idx = tmp_idx[va_rel], tmp_idx[te_rel]
    tr = np.zeros(len(y), dtype=bool); tr[tr_idx] = True
    va = np.zeros(len(y), dtype=bool); va[va_idx] = True
    te = np.zeros(len(y), dtype=bool); te[te_idx] = True
    sub = {
        'online_order_1': (cb.loc[te, 'online_order'] == 1).to_numpy(),
        'online_order_0': (cb.loc[te, 'online_order'] == 0).to_numpy(),
    }
    return {
        'dataset_key': 'behavior',
        'benchmark_key': 'card_transdata',
        'X_raw': X,
        'y': y,
        'tr': tr,
        'va': va,
        'te': te,
        'feature_names': names,
        'baseline_name': 'price_ratio_baseline',
        'baseline_va': cb.loc[va, 'ratio_to_median_purchase_price'].to_numpy(),
        'baseline_te': cb.loc[te, 'ratio_to_median_purchase_price'].to_numpy(),
        'cutoffs': None,
        'times': None,
        'frame': cb,
        'subgroup_te': sub,
    }
