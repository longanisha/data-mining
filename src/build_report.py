"""Populate LaTeX report template with measured warehouse, OLAP, mining, Shapley, and rule metrics."""
import json
from pathlib import Path
import duckdb
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
R = ROOT / 'results'


def j(name: str):
    return json.loads((R / name).read_text())


def tex_escape(text: str) -> str:
    return (
        str(text)
        .replace('\\', '\\textbackslash{}')
        .replace('_', '\\_')
        .replace('%', '\\%')
        .replace('&', '\\&')
        .replace('#', '\\#')
    )


def main() -> None:
    s = (ROOT / 'report/main.template.tex').read_text()
    w = j('warehouse_checks.json')
    st = j('staging_quality.json')
    ex = j('source_audit.json')
    eq = j('extra_quality.json')
    f = j('feature_run.json')
    m = j('session_mining.json')
    fb = j('fraud_benchmarks.json')
    b = pd.DataFrame(j('benchmarks.json'))

    con = duckdb.connect(str(ROOT / 'data/warehouse.duckdb'), read_only=True)
    outliers = con.sql('SELECT source_name, outlier_rows, examined_rows FROM quality_outlier_audit ORDER BY source_name').df()
    con.close()
    outlier_map = {row.source_name: (int(row.examined_rows), int(row.outlier_rows)) for row in outliers.itertuples()}

    quality_rows = [
        f"REES46 raw missing IDs & {ex['raw_events']:,} & {ex['missing_session_excluded']:,} & {ex['missing_session_excluded']:,} & Excluded pre-sample\\\\",
        f"REES46 missing brand / cat & {st['sample_rows']:,} & {st['brand_missing']:,} / {st['category_missing']:,} & 0 & Tagged \\code{{Unknown}} + flag\\\\",
        f"IEEE-CIS missing device / email & {st['datasets']['ieee_cis']['raw_rows']:,} & {st['datasets']['ieee_cis']['device_missing']:,} / {st['datasets']['ieee_cis']['email_missing']:,} & 0 & Tagged \\code{{Unknown}} + flag\\\\",
        f"Source-key duplicates (all) & {w['event_count'] + w['ieee_count'] + w['sparkov_count']:,} & 0 & {w['duplicate_source_rows_rejected']:,} & Routed to reject tables\\\\",
        f"REES46 price outliers (1.5 IQR) & {outlier_map['rees46_price'][0]:,} & {outlier_map['rees46_price'][1]:,} & 0 & Flagged, retained\\\\",
        f"ULB amount outliers (1.5 IQR) & {outlier_map['ulb_amount'][0]:,} & {outlier_map['ulb_amount'][1]:,} & 0 & Flagged, retained\\\\",
        f"IEEE amount outliers (1.5 IQR) & {outlier_map['ieee_amount'][0]:,} & {outlier_map['ieee_amount'][1]:,} & 0 & Flagged, retained\\\\",
        f"Sparkov amount outliers (1.5 IQR) & {outlier_map['sparkov_amount'][0]:,} & {outlier_map['sparkov_amount'][1]:,} & 0 & Flagged, retained\\\\",
        f"OpenML ratio outliers (1.5 IQR) & {outlier_map['card_transdata_ratio'][0]:,} & {outlier_map['card_transdata_ratio'][1]:,} & 0 & Flagged, retained\\\\",
    ]
    quality_table = '\n'.join(quality_rows)

    engine = tex_escape(st.get('engine', 'pyspark'))
    etl = (
        f"The automated extraction scan took {ex['seconds']:.1f} seconds across both REES46 months "
        f"(download time excluded because pinned files were present); staging ({engine}) "
        f"took {st['seconds']:.1f} seconds; the five-domain warehouse build and validation took "
        f"{w['database_build_seconds']:.1f} seconds; feature preparation took {f['seconds']:.1f} seconds; "
        f"and multi-source mining took {fb['seconds_total_mining']:.1f} seconds. "
        "These are measured elapsed times on this single host, not distributed-throughput claims."
    )

    p = b.pivot(index='query', columns='strategy', values='median_seconds')
    bench_rows = []
    for name, row in p.iterrows():
        n = int(b.loc[b['query'].eq(name), 'rows'].iloc[0])
        bench_rows.append(
            f"{name[:2].upper()} & {row['native']*1000:.1f} & {row['secondary_indexes']*1000:.1f} "
            f"& {row['date_partitioned_parquet']*1000:.1f} & {n:,} \\\\"
        )
    bench = '\n'.join(bench_rows)

    interp = (
        f"Date partitions reduce Q5's median from {p.loc['q5_session_rank', 'native']*1000:.1f} to "
        f"{p.loc['q5_session_rank', 'date_partitioned_parquet']*1000:.1f} ms and Q9 from "
        f"{p.loc['q9_slice_dice', 'native']*1000:.1f} to {p.loc['q9_slice_dice', 'date_partitioned_parquet']*1000:.1f} ms, "
        f"while the two-month full scan Q1 rises from {p.loc['q1_category_rollup', 'native']*1000:.1f} to "
        f"{p.loc['q1_category_rollup', 'date_partitioned_parquet']*1000:.1f} ms and Q6 rises from "
        f"{p.loc['q6_cube', 'native']*1000:.1f} to {p.loc['q6_cube', 'date_partitioned_parquet']*1000:.1f} ms. "
        f"Q4 also improves slightly under date pruning ({p.loc['q4_product_rank', 'native']*1000:.1f} to "
        f"{p.loc['q4_product_rank', 'date_partitioned_parquet']*1000:.1f} ms). "
        f"Index construction took {j('index_build.json')['seconds']:.2f} s and 61-day partition export took "
        f"{j('partition_build.json')['seconds']:.2f} s; preparation costs are reported outside SELECT timings."
    )

    session = (
        f"The final Isolation Forest flags {m['test_flagged']:,}/{m['test_sessions']:,} November test visits "
        f"({100*m['test_flagged']/m['test_sessions']:.3f}\\%) at threshold {m['if_threshold_train_q995']:.4f}. "
        f"The velocity baseline flags {m['velocity_test_flagged']:,} test visits above {m['velocity_threshold_train_q995']:.1f} transitions/minute. "
        f"These counts measure review workload, not fraud accuracy. Selected clustering uses $k={m['selected_k']}$, "
        f"validation silhouette {m['validation_silhouette']:.3f}, and test silhouette {m['test_silhouette']:.3f}."
    )

    cp = pd.read_csv(R / 'cluster_profiles.csv').sort_values('cluster')
    clusters = '\n'.join(
        f"{int(x.cluster)} & {int(x.sessions):,} & {x.events:.1f} & {x.products:.1f} & {x.duration:.1f} & {x.purchase_rate:.3f} \\\\"
        for x in cp.itertuples()
    )
    c0, c1, c2 = cp.iloc[0], cp.iloc[1], cp.iloc[2]
    ci = (
        f"Cluster {int(c0.cluster)} captures brief/singleton visits (mean {c0.events:.1f} events, {c0.duration:.1f} s). "
        f"Cluster {int(c1.cluster)} represents high-purchase-share sessions ({c1.purchase_rate:.3f} mean purchase fraction) "
        f"across fewer distinct products ({c1.products:.1f}), whereas Cluster {int(c2.cluster)} captures extended multi-product "
        f"browsing ({c2.events:.1f} events, {c2.products:.1f} products, {c2.duration:.1f} s, flag rate {100*c2.flag_rate:.2f}\\%). "
        "These labels describe aggregate profiles rather than confirmed user intent."
    )

    names = {
        'isolation_forest': 'Isolation Forest',
        'logistic_regression': 'Logistic regression',
        'random_forest': 'Random Forest',
        'hist_gradient_boosting': 'HistGradientBoosting',
        'amount_baseline': 'Amount baseline',
        'price_ratio_baseline': 'Price-ratio baseline',
    }
    ds_labels = {
        'ulb_card': 'ULB Card (2d PCA)',
        'ieee_cis': 'IEEE-CIS E-Comm.',
        'sparkov_merchant': 'Sparkov Merchant',
        'card_transdata': 'OpenML Online/Chip',
    }
    multi_rows = []
    for ds_key, ds_title in ds_labels.items():
        for x in fb['datasets'][ds_key]['metrics']:
            multi_rows.append(
                f"{ds_title} & {names[x['model']]} & {x['test_average_precision']:.3f} & "
                f"{x['test_roc_auc']:.3f} & {x['test_precision']:.3f} & {x['test_recall']:.3f} & {x['test_f1']:.3f} \\\\"
            )
    multifraud = '\n'.join(multi_rows)

    boot_all = j('fraud_bootstrap.json')
    boot_parts = []
    for ds_key, ds_title in ds_labels.items():
        best = max(boot_all[ds_key], key=lambda item: item['ap'])
        boot_parts.append(f"{ds_title} ({names[best['model']]}: {best['low_95']:.3f}--{best['high_95']:.3f})")
    boottext = (
        "100-replicate stratified test bootstraps yield 95\\% AP intervals for the top model on each benchmark of "
        + ', '.join(boot_parts)
        + ". Conditional intervals hold test class counts fixed and do not model temporal covariate shift."
    )

    ieee_ed = pd.read_csv(R / 'ieee_product_fraud.csv')
    c_mob = ieee_ed[(ieee_ed['product_cd'] == 'C') & (ieee_ed['device_type'] == 'mobile')].iloc[0]
    ieee_hgb = next(x for x in fb['datasets']['ieee_cis']['metrics'] if x['model'] == 'hist_gradient_boosting')['subgroups']

    sp_ed = pd.read_csv(R / 'sparkov_channel_fraud.csv')
    sp_top1, sp_top2 = sp_ed.iloc[0], sp_ed.iloc[1]
    sp_hgb = next(x for x in fb['datasets']['sparkov_merchant']['metrics'] if x['model'] == 'hist_gradient_boosting')['subgroups']

    cb_ed = pd.read_csv(R / 'card_behavior_channel.csv')
    cb_risk = cb_ed[(cb_ed['online_order'] == 1) & (cb_ed['used_chip'] == 0) & (cb_ed['used_pin_number'] == 0)].iloc[0]
    cb_safe = cb_ed[(cb_ed['online_order'] == 0) & (cb_ed['used_chip'] == 1) & (cb_ed['used_pin_number'] == 1)].iloc[0]

    subgroups = (
        f"Subgroup analyses confirm strong channel effects: in IEEE-CIS, mobile product \\code{{C}} reaches "
        f"{100*c_mob.fraud_rate:.1f}\\% fraud rate (and desktop HistGradientBoosting reaches AP {ieee_hgb['desktop']['ap']:.3f} "
        f"vs. {ieee_hgb['no_device_identity']['ap']:.3f} when device identity is missing); in Sparkov, "
        f"\\code{{{tex_escape(sp_top1.category)}}} ({100*sp_top1.fraud_rate:.2f}\\%) and "
        f"\\code{{{tex_escape(sp_top2.category)}}} ({100*sp_top2.fraud_rate:.2f}\\%) top all categories, and "
        f"HistGradientBoosting reaches AP {sp_hgb['online_net']['ap']:.3f} on \\code{{*\\_net}} online transactions vs. "
        f"{sp_hgb['in_person_pos']['ap']:.3f} on \\code{{*\\_pos}}; in OpenML 45955, \\code{{online\\_order=1}} without "
        f"chip/PIN carries {100*cb_risk.fraud_rate:.2f}\\% fraud vs. {100*cb_safe.fraud_rate:.3f}\\% for chip+PIN in-person transactions."
    )

    shap_df = pd.read_csv(R / 'model_shap_summary.csv')
    shap_rows = []
    for bm_key, ds_title in ds_labels.items():
        top3 = shap_df[shap_df['benchmark'].eq(bm_key)].nlargest(3, 'mean_abs_shap')
        for row in top3.itertuples():
            shap_rows.append(
                f"{ds_title} & {names.get(row.model, tex_escape(row.model))} & \\code{{{tex_escape(row.feature)}}} "
                f"& {row.mean_abs_shap:.3f} & {row.mean_shap_fraud:+.3f} & {row.mean_shap_legit:+.3f} \\\\"
            )
    shaptable = '\n'.join(shap_rows)

    rules_df = pd.read_csv(R / 'actionable_rules.csv')
    rule_ds_map = {**ds_labels, 'rees46_clickstream': 'REES46 Sessions'}
    rule_rows = []
    for row in rules_df.itertuples():
        ds_lbl = rule_ds_map.get(row.dataset, tex_escape(row.dataset))
        if pd.notna(row.precision):
            prec_s = f"{100*row.precision:.1f}\\%"
            rec_s = f"{100*row.recall:.1f}\\%"
            lift_s = f"{row.lift:.1f}$\\times$"
            scope_s = 'Held-out labeled'
        else:
            prec_s, rec_s, lift_s, scope_s = '--', '--', '--', 'Unlabeled workload'
        rule_rows.append(
            f"{ds_lbl} & \\code{{{tex_escape(row.condition)}}} & {tex_escape(row.recommended_action)} "
            f"& {int(row.flagged_rows):,} & {prec_s} & {rec_s} & {lift_s} & {scope_s} \\\\"
        )
    rulestable = '\n'.join(rule_rows)

    replacements = {
        'QUALITYTABLE': quality_table,
        'OVERLAPROWS': f"{eq['sparkov_oct_nov_2019_overlap_rows']:,}",
        'PRODUCTS': f"{w['products']:,}",
        'PRODUCTVERSIONS': f"{w['product_versions']:,}",
        'SCDCHANGED': f"{eq['scd_changed_products']:,}",
        'SOURCESESSIONS': f"{eq['source_sessions']:,}",
        'SESSIONS': f"{w['session_count']:,}",
        'BOUNDARYSESSIONS': f"{eq['boundary_crossing_oct_nov_sessions']:,}",
        'ETL': etl,
        'BENCH': bench,
        'BENCHINTERPRET': interp,
        'SESSION': session,
        'CLUSTERS': clusters,
        'CLUSTERINTERPRET': ci,
        'MULTIFRAUD': multifraud,
        'BOOTSTRAP': boottext,
        'SUBGROUPS': subgroups,
        'SHAPTABLE': shaptable,
        'RULESTABLE': rulestable,
    }
    for key, value in replacements.items():
        s = s.replace('@@' + key + '@@', value)
    assert '@@' not in s
    (ROOT / 'report/main.tex').write_text(s)


if __name__ == '__main__':
    main()
