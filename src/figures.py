"""Generate multi-source ERD and analytical plots from measured results."""
import json
import textwrap
from pathlib import Path
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import pandas as pd
from matplotlib.patches import FancyBboxPatch

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / 'report'
plt.rcParams.update({
    'font.size': 9,
    'axes.spines.top': False,
    'axes.spines.right': False,
    'savefig.bbox': 'tight',
    'font.family': 'DejaVu Sans',
})


def diagram() -> None:
    fig, ax = plt.subplots(figsize=(9.5, 6.2))
    ax.set(xlim=(-0.4, 15.8), ylim=(-0.3, 11.4))
    ax.axis('off')
    nodes = {
        'source': (5.8, 10.1, 3.6, 0.9, 'DIM_SOURCE (6 sources)', 'PK source_key; name, grain, labels_available'),
        'date': (0.0, 8.6, 3.0, 1.0, 'DIM_DATE (Conformed)', 'PK date_key; calendar_date\nyear, month, day, iso_week'),
        'time': (0.0, 7.2, 3.0, 0.9, 'DIM_TIME (Conformed)', 'PK time_key; hour, minute'),
        'type': (0.0, 5.9, 3.0, 0.85, 'DIM_EVENT_TYPE', 'PK event_type_key; event_type'),
        'event': (4.1, 6.3, 3.3, 2.7, 'FACT_EVENT (REES46 Oct+Nov)', 'PK source_event_id\nFK source/date/time/type/product/session\nevent_ts, price, missing flags, gap'),
        'product': (8.4, 7.9, 3.2, 1.7, 'DIM_PRODUCT (SCD2)', 'PK product_key; FK source/cat/brand\nproduct_id, version, effective/expiry'),
        'category': (8.4, 6.3, 3.2, 1.2, 'DIM_CATEGORY', 'PK category_key; FK group_key\nsource_category_id, category_code'),
        'group': (8.4, 4.9, 3.2, 0.9, 'DIM_CATEGORY_GROUP', 'PK group_key; group_name'),
        'brand': (12.2, 7.9, 3.1, 0.9, 'DIM_BRAND', 'PK brand_key; brand_name'),
        'session': (4.1, 4.1, 3.3, 1.5, 'DIM_SESSION', 'PK session_key; FK user_key\nsource_session_id, visit_no, start/end'),
        'user': (0.0, 4.1, 3.0, 1.1, 'DIM_USER', 'PK user_key; FK source_key\nuser_id (pseudonymous)'),
        'sparkov': (0.0, 1.6, 3.4, 1.8, 'FACT_MERCHANT_TX (Sparkov)', 'PK transaction_key; FK source/date/time\nFK merchant/cardholder\namount, distance_km, is_online_channel'),
        'merchant': (0.0, 0.1, 3.4, 1.0, 'DIM_MERCHANT & CARDHOLDER', 'merchant_name, category\ncardholder_hash, city, state'),
        'ieee': (4.1, 1.6, 3.4, 1.8, 'FACT_IEEE_TX (IEEE-CIS)', 'PK transaction_key; FK source\nFK device/email/card_profile\nproduct_cd, amount, C/D/M/id/V features'),
        'ieee_dim': (4.1, 0.1, 3.4, 1.0, 'DIM_DEVICE / EMAIL / CARD', 'device_type, p_emaildomain\ncard_network, card_type'),
        'card': (8.2, 1.6, 3.4, 1.8, 'FACT_CARD_TX (ULB)', 'PK transaction_key\nFK source_key, period_key\nelapsed_seconds, amount, pca[28]'),
        'behavior': (12.2, 1.6, 3.2, 1.8, 'FACT_CARD_BEHAVIOR', 'PK transaction_key; FK source\ndistance, ratio_to_median\nonline_order, used_chip, used_pin'),
        'outcomes': (8.2, 0.1, 7.2, 1.0, 'SEPARATED 1:1 OUTCOME TABLES', 'CARD_OUTCOME | IEEE_OUTCOME | MERCHANT_OUTCOME | CARD_BEHAVIOR_OUTCOME (is_fraud)'),
    }
    for key, (x, y, w, h, title, body) in nodes.items():
        is_fact = 'FACT' in title
        is_out = 'OUTCOME' in title
        fc = '#d4e9e4' if is_fact else ('#fbeae5' if is_out else '#edf4f8')
        ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle='round,pad=.035', facecolor=fc, edgecolor='#385569', linewidth=0.75))
        ax.text(x + 0.1, y + h - 0.12, title, fontsize=6.0, weight='bold', va='top')
        wrapped = '\n'.join('\n'.join(textwrap.wrap(line, 36, break_long_words=False)) for line in body.split('\n'))
        ax.text(x + 0.1, y + h - 0.36, wrapped, fontsize=5.3, va='top', linespacing=1.15)

    def path(points):
        ax.plot(*zip(*points), color='#526775', linewidth=0.7, zorder=1)
        ax.annotate('', xy=points[-1], xytext=points[-2], arrowprops={'arrowstyle': '->', 'lw': 0.7, 'color': '#526775'}, zorder=2)

    for pts in [
        [(4.1, 8.8), (3.0, 9.0)], [(4.1, 7.6), (3.0, 7.6)], [(4.1, 6.5), (3.0, 6.3)],
        [(5.7, 9.0), (5.7, 10.1)], [(7.4, 8.5), (8.4, 8.5)], [(5.7, 6.3), (5.7, 5.6)],
        [(4.1, 4.8), (3.0, 4.8)], [(10.0, 7.9), (10.0, 7.5)], [(10.0, 6.3), (10.0, 5.8)],
        [(11.6, 8.4), (12.2, 8.4)],
        [(1.7, 3.4), (1.7, 3.8), (-0.25, 3.8), (-0.25, 9.1), (0.0, 9.1)],
        [(1.7, 1.6), (1.7, 1.1)], [(5.8, 1.6), (5.8, 1.1)],
        [(9.9, 1.6), (9.9, 1.1)], [(13.8, 1.6), (13.8, 1.1)],
    ]:
        path(pts)
    ax.text(0.0, -0.2, 'Multi-domain ERD: REES46 Oct+Nov clickstream shares conformed DIM_DATE/DIM_TIME with Sparkov; all fraud targets remain strictly separated 1:1.', fontsize=6.6)
    fig.savefig(OUT / 'erd.pdf')
    fig.savefig(OUT / 'erd.png', dpi=180)
    plt.close(fig)


def plots() -> None:
    d = pd.read_csv(ROOT / 'results/daily_events.csv')
    mix = pd.read_csv(ROOT / 'results/event_mix.csv')
    fig, axs = plt.subplots(2, 1, figsize=(3.6, 3.5))
    dates = pd.to_datetime(d.event_date)
    axs[0].plot(dates, d.events / 1000, color='#216b82', linewidth=1.2)
    axs[0].set(xlabel='Date (Oct–Nov 2019)', ylabel='Events (thousands)')
    axs[0].tick_params(axis='x', rotation=25, labelsize=7)
    axs[1].bar(mix.event_type, mix.n, color=['#216b82', '#e29549', '#4d9078'])
    axs[1].set_yscale('log')
    axs[1].set(ylabel='Event count (log scale)')
    fig.tight_layout()
    fig.savefig(OUT / 'eda.pdf')
    plt.close()

    b = pd.DataFrame(json.loads((ROOT / 'results/benchmarks.json').read_text()))
    b['query'] = b['query'].str[:2].str.upper()
    pivot = b.pivot(index='query', columns='strategy', values='median_seconds') * 1000
    ax = pivot.plot.bar(figsize=(3.5, 2.5), color=['#e29549', '#216b82', '#4d9078'], rot=0)
    ax.set(ylabel='Median elapsed time (ms)', xlabel='Query')
    ax.legend(['Date partitions', 'Native', 'Secondary indexes'], fontsize=6, frameon=False)
    plt.tight_layout()
    plt.savefig(OUT / 'benchmarks.pdf')
    plt.close()

    # Keep ULB PR figure as pr.pdf plus 4-dataset PR comparison as pr_multi.pdf.
    cm = json.loads((ROOT / 'results/card_mining.json').read_text())
    fig, ax = plt.subplots(figsize=(3.5, 2.65))
    for name, label in [('isolation_forest', 'Isolation Forest'), ('logistic_regression', 'Logistic regression'), ('random_forest', 'Random Forest')]:
        p = pd.read_csv(ROOT / f'results/pr_{name}.csv')
        ax.plot(p.recall, p.precision, label=label, linewidth=1)
    prevalence = cm['splits']['test']['frauds'] / cm['splits']['test']['n']
    ax.axhline(prevalence, color='gray', ls='--', label='Test prevalence')
    ax.set(xlabel='Recall', ylabel='Precision', xlim=(0, 1), ylim=(0, 1.02))
    ax.legend(fontsize=6, frameon=False)
    fig.tight_layout()
    fig.savefig(OUT / 'pr.pdf')
    plt.close()

    fb = json.loads((ROOT / 'results/fraud_benchmarks.json').read_text())['datasets']
    fig, axs = plt.subplots(2, 2, figsize=(7.0, 5.2), sharex=True, sharey=True)
    ds_meta = [
        ('ulb_card', 'ulb', 'ULB/Worldline Card (2d PCA)'),
        ('ieee_cis', 'ieee', 'IEEE-CIS E-Commerce (CNP)'),
        ('sparkov_merchant', 'sparkov', 'Sparkov Merchant (2019-20)'),
        ('card_transdata', 'behavior', 'OpenML 45955 Online/Chip'),
    ]
    model_styles = [
        ('isolation_forest', 'Isolation Forest', '#7f8c8d'),
        ('logistic_regression', 'Logistic Regression', '#e29549'),
        ('random_forest', 'Random Forest', '#216b82'),
        ('hist_gradient_boosting', 'HistGradientBoosting', '#4d9078'),
    ]
    for ax, (ds_key, pr_prefix, title) in zip(axs.ravel(), ds_meta):
        sp = fb[ds_key]['splits']['test']
        prev = sp['frauds'] / sp['n']
        for m_key, m_label, color in model_styles:
            p = pd.read_csv(ROOT / f'results/pr_{pr_prefix}_{m_key}.csv')
            ax.plot(p.recall, p.precision, label=m_label, color=color, linewidth=1.1)
        ax.axhline(prev, color='black', ls='--', linewidth=0.7, label='Prevalence')
        ax.set_title(title, fontsize=8)
        ax.set_xlim(0, 1)
        ax.set_ylim(0, 1.02)
    axs[1, 0].set_xlabel('Recall')
    axs[1, 1].set_xlabel('Recall')
    axs[0, 0].set_ylabel('Precision')
    axs[1, 0].set_ylabel('Precision')
    axs[0, 1].legend(fontsize=6, frameon=False, loc='upper right')
    fig.tight_layout()
    fig.savefig(OUT / 'pr_multi.pdf')
    plt.close()


def evaluation_plots() -> None:
    fb = json.loads((ROOT / 'results/fraud_benchmarks.json').read_text())['datasets']
    ds_meta = [
        ('ulb_card', 'ULB/Worldline'),
        ('ieee_cis', 'IEEE-CIS'),
        ('sparkov_merchant', 'Sparkov'),
        ('card_transdata', 'OpenML 45955'),
    ]
    fig, axs = plt.subplots(2, 2, figsize=(7.0, 5.2))
    for ax, (ds_key, title) in zip(axs.ravel(), ds_meta):
        candidates = [m for m in fb[ds_key]['metrics'] if 'confusion_tn_fp_fn_tp' in m and not m['model'].endswith('baseline')]
        best = max(candidates, key=lambda m: m['validation_average_precision'])
        tn, fp, fn, tp = best['confusion_tn_fp_fn_tp']
        matrix = [[tn, fp], [fn, tp]]
        image = ax.imshow(matrix, cmap='Blues')
        ax.set_title(f"{title}: {best['model'].replace('_', ' ')}", fontsize=8)
        ax.set_xticks([0, 1], labels=['Predicted 0', 'Predicted 1'], fontsize=7)
        ax.set_yticks([0, 1], labels=['Actual 0', 'Actual 1'], fontsize=7)
        threshold = max(max(row) for row in matrix) / 2
        for i, row in enumerate(matrix):
            for j, value in enumerate(row):
                ax.text(j, i, f'{value:,}', ha='center', va='center', color='white' if value > threshold else 'black', fontsize=8)
    fig.tight_layout()
    fig.savefig(OUT / 'confusion_matrices.pdf')
    plt.close(fig)

    tuning = pd.read_csv(ROOT / 'results/model_tuning.csv')
    fig, ax = plt.subplots(figsize=(4.5, 3.0))
    for dataset, frame in tuning.groupby('dataset'):
        frame = frame.sort_values('C')
        ax.errorbar(frame['C'], frame['mean_average_precision'], yerr=frame['std_average_precision'], marker='o', capsize=3, label=dataset)
    ax.set_xscale('log')
    ax.set(xlabel='Logistic-regression C', ylabel='Train-only CV average precision', title='Three-fold model selection')
    ax.legend(fontsize=7, frameon=False)
    fig.tight_layout()
    fig.savefig(OUT / 'model_tuning.pdf')
    plt.close(fig)

    scaling = pd.read_csv(ROOT / 'results/model_scaling.csv')
    fig, ax = plt.subplots(figsize=(4.5, 3.0))
    for dataset, frame in scaling.groupby('dataset'):
        frame = frame.sort_values('training_rows')
        ax.plot(frame['training_rows'], frame['fit_seconds'], marker='o', label=dataset)
    ax.set(xlabel='Training rows', ylabel='Logistic-regression fit seconds', title='Measured model fit scaling')
    ax.legend(fontsize=7, frameon=False)
    fig.tight_layout()
    fig.savefig(OUT / 'model_scaling.pdf')
    plt.close(fig)

    latency = []
    for ds_key, _ in ds_meta:
        for item in fb[ds_key]['metrics']:
            if item['model'] in ('isolation_forest', 'logistic_regression', 'random_forest', 'hist_gradient_boosting'):
                latency.append({'dataset': ds_key, 'model': item['model'], 'seconds': item['training_seconds']})
    latency_df = pd.DataFrame(latency)
    pivot = latency_df.pivot(index='dataset', columns='model', values='seconds')
    ax = pivot.plot.bar(figsize=(6.0, 3.2), rot=15)
    ax.set(ylabel='Training seconds (log scale)', xlabel='Dataset', title='Model training latency')
    ax.set_yscale('log')
    ax.legend(fontsize=7, frameon=False)
    plt.tight_layout()
    plt.savefig(OUT / 'mining_latency.pdf')
    plt.close()

    importance = pd.read_csv(ROOT / 'results/model_feature_importance.csv')
    fig, axs = plt.subplots(2, 2, figsize=(7.0, 6.0))
    for ax, (ds_key, title) in zip(axs.ravel(), ds_meta):
        frame = importance[importance['dataset'].eq({'ulb_card': 'ulb', 'ieee_cis': 'ieee', 'sparkov_merchant': 'sparkov', 'card_transdata': 'behavior'}[ds_key])].nlargest(10, 'importance').sort_values('importance')
        ax.barh(frame['feature'], frame['importance'], color='#216b82')
        ax.set_title(title, fontsize=8)
        ax.tick_params(axis='y', labelsize=6)
        ax.set_xlabel('Random-forest impurity importance', fontsize=7)
    fig.tight_layout()
    fig.savefig(OUT / 'feature_importance.pdf')
    plt.close(fig)

    loss_curves = pd.read_csv(ROOT / 'results/model_loss_curves.csv')
    fig, axs = plt.subplots(2, 2, figsize=(7.0, 5.2))
    for ax, (ds_key, title) in zip(axs.ravel(), ds_meta):
        frame = loss_curves[loss_curves['dataset'].eq({'ulb_card': 'ulb', 'ieee_cis': 'ieee', 'sparkov_merchant': 'sparkov', 'card_transdata': 'behavior'}[ds_key])]
        ax.plot(frame['iteration'], frame['train_log_loss'], label='Train')
        ax.plot(frame['iteration'], frame['validation_log_loss'], label='Internal validation')
        ax.set_title(title, fontsize=8)
        ax.set(xlabel='Boosting iteration', ylabel='Log loss')
        ax.legend(fontsize=6, frameon=False)
    fig.tight_layout()
    fig.savefig(OUT / 'model_loss_curves.pdf')
    plt.close(fig)

    shap_path = ROOT / 'results/model_shap_summary.csv'
    if shap_path.exists():
        shap_df = pd.read_csv(shap_path)
        fig, axs = plt.subplots(2, 2, figsize=(7.2, 5.8))
        for ax, (ds_key, title) in zip(axs.ravel(), ds_meta):
            sub_key = {'ulb_card': 'ulb', 'ieee_cis': 'ieee', 'sparkov_merchant': 'sparkov', 'card_transdata': 'behavior'}[ds_key]
            frame = shap_df[shap_df['dataset'].eq(sub_key)].nlargest(8, 'mean_abs_shap').sort_values('mean_abs_shap')
            colors = ['#c0392b' if f_val >= l_val else '#216b82' for f_val, l_val in zip(frame['mean_shap_fraud'], frame['mean_shap_legit'])]
            ax.barh(frame['feature'], frame['mean_abs_shap'], color=colors)
            model_lbl = frame['model'].iloc[0].replace('_', ' ') if len(frame) else ''
            ax.set_title(f'{title} ({model_lbl})', fontsize=8)
            ax.tick_params(axis='y', labelsize=6)
            ax.set_xlabel('Mean |Shapley value|', fontsize=7)
        axs[0, 0].plot([], [], color='#c0392b', lw=5, label='Higher on fraud')
        axs[0, 0].plot([], [], color='#216b82', lw=5, label='Higher on non-fraud')
        axs[0, 0].legend(fontsize=6, frameon=False, loc='lower right')
        fig.tight_layout()
        fig.savefig(OUT / 'shap_summary.pdf')
        plt.close(fig)


def sources_overview() -> None:
    """Render a presentation-ready 5-source comparison table for Part 1 demos."""
    fig, ax = plt.subplots(figsize=(12.2, 4.7))
    ax.set_position([0.02, 0.10, 0.96, 0.76])
    ax.axis('off')
    fig.suptitle(
        'Five Complementary Public Datasets (113.12M Raw Scanned -> 10.32M Warehouse Records)',
        fontsize=11.5, weight='bold', y=0.95, color='#1b3644',
    )
    cols = ['Dataset', 'Scale & Time Span', 'Labels & Key Features', 'Role in Warehouse & Mining']
    rows = [
        [
            'REES46 Clickstream\n(Sources 1 & 3)',
            '109.95M raw -> 7.15M sampled\n1.53M visits | 61 days (Oct-Nov 2019)',
            'Unlabeled (view / cart / purchase)\nprice, category_code, brand, session',
            'Core fact_event, SCD2 catalog (156k vers.),\nOLAP Q1-Q9, clustering & anomaly triage',
        ],
        [
            'ULB / Worldline\n(Source 2)',
            '284,807 transactions\n~48 hours (2 days, Sep 2013)',
            '492 frauds (0.173%)\nV1-V28 PCA, Time, Amount',
            'Phase 2 baseline continuity\n(fact_card_transaction + card_outcome)',
        ],
        [
            'IEEE-CIS / Vesta\n(Source 4)',
            '590,540 checkouts (144k w/ ID)\n~182 days',
            '20,663 frauds (3.50%)\nProductCD, DeviceType, email, C/D/M/V',
            'Real-world CNP temporal drift &\ndevice-identity subgroup benchmark',
        ],
        [
            'Sparkov Merchant\n(Source 5)',
            '1,296,675 tx (139k Oct-Nov 2019)\nJan 2019 - Jun 2020',
            '7,506 frauds (0.579%)\n*_net vs *_pos, distance_km, PII hashed',
            'Shares dim_date / dim_time w/ REES46;\n1h / 24h velocity & z-score benchmark',
        ],
        [
            'OpenML 45955\n(Source 6)',
            '1,000,000 transactions\nStatic behavioral snapshot',
            '87,403 frauds (8.74%)\nonline_order, chip, PIN, price_ratio',
            'Channel vs. chip/PIN control contrast &\nexact 2^7 coalition Shapley attribution',
        ],
    ]
    tbl = ax.table(
        cellText=rows,
        colLabels=cols,
        colWidths=[0.16, 0.27, 0.28, 0.29],
        loc='center',
        bbox=[0.0, 0.0, 1.0, 1.0],
        cellLoc='left',
        colLoc='left',
    )
    tbl.auto_set_font_size(False)
    tbl.set_fontsize(7.6)
    for (r, c), cell in tbl.get_celld().items():
        cell.set_edgecolor('#b7c9d4')
        cell.set_linewidth(0.75)
        cell.PAD = 0.04
        if r == 0:
            cell.set_facecolor('#216b82')
            cell.set_text_props(weight='bold', color='white', fontsize=8.3)
        else:
            cell.set_facecolor('#edf4f8' if r % 2 == 1 else '#ffffff')
            if c == 0:
                cell.set_text_props(weight='bold', color='#1b3644')
    fig.text(
        0.02, 0.03,
        'Strict provenance: 6 governed dim_source entries; zero fabricated cross-source user joins; fraud labels isolated in 1:1 outcome tables.',
        fontsize=7.8, color='#385569',
    )
    fig.savefig(OUT / 'sources_overview.pdf')
    fig.savefig(OUT / 'sources_overview.png', dpi=220)
    plt.close(fig)


if __name__ == '__main__':
    diagram()
    sources_overview()
    plots()
    evaluation_plots()
