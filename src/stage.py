"""Schema validation, explicit quality flags, privacy hashing, and multi-source typed staging (PySpark primary, DuckDB fallback if Java is absent)."""
import json
import os
import shutil
import subprocess
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

IEEE_C_COLS = [f'C{i}' for i in range(1, 15)]
IEEE_D_COLS = [f'D{i}' for i in range(1, 16)]
IEEE_M_COLS = [f'M{i}' for i in range(1, 10)]
IEEE_ID_NUM_COLS = [f'id_{i:02d}' for i in range(1, 12)]
# Zero/low-null Vesta velocity/amount aggregate features (V95-V137 and V279-V321)
IEEE_V_COLS = [f'V{i}' for i in range(95, 138)] + [f'V{i}' for i in range(279, 322)]


def _java_available() -> bool:
    if os.environ.get('JAVA_HOME'):
        return True
    if not shutil.which('java'):
        return False
    res = subprocess.run(['java', '-version'], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return res.returncode == 0


def _run_pyspark() -> dict:
    from pyspark.sql import SparkSession, functions as F, types as T

    spark = (
        SparkSession.builder.master('local[2]')
        .appName('ITCS544-multi-source-staging')
        .config('spark.driver.memory', '3g')
        .config('spark.sql.shuffle.partitions', '8')
        .config('spark.sql.session.timeZone', 'UTC')
        .config('spark.ui.enabled', 'false')
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel('ERROR')

    # 1. REES46 Oct+Nov clickstream
    schema = T.StructType(
        [T.StructField('source_key', T.StringType()), T.StructField('source_row', T.StringType())]
        + [
            T.StructField(x, T.StringType())
            for x in [
                'event_time', 'event_type', 'product_id', 'category_id',
                'category_code', 'brand', 'price', 'user_id', 'user_session',
            ]
        ]
    )
    raw = spark.read.option('header', True).schema(schema).csv(str(ROOT / 'data/staging/sample.csv'))
    df = (
        raw.withColumn('source_key', F.col('source_key').cast('int'))
        .withColumn('source_row', F.col('source_row').cast('long'))
        .withColumn('source_event_id', F.col('source_key').cast('long') * F.lit(1_000_000_000) + F.col('source_row'))
        .withColumn('event_ts', F.to_timestamp('event_time', "yyyy-MM-dd HH:mm:ss 'UTC'"))
        .withColumn('product_id', F.col('product_id').cast('long'))
        .withColumn('category_id', F.col('category_id').cast('long'))
        .withColumn('user_id', F.col('user_id').cast('long'))
        .withColumn('price', F.col('price').cast('decimal(18,2)'))
        .withColumn('brand_missing', F.col('brand').isNull())
        .withColumn('category_missing', F.col('category_code').isNull())
        .withColumn('brand', F.coalesce('brand', F.lit('Unknown')))
        .withColumn('category_code', F.coalesce('category_code', F.lit('Unknown')))
    )
    valid = (
        F.col('source_key').isin(1, 3)
        & F.col('source_row').isNotNull()
        & F.col('event_ts').isNotNull()
        & F.col('product_id').isNotNull()
        & F.col('user_id').isNotNull()
        & F.col('user_session').isNotNull()
        & F.col('price').isNotNull()
        & (F.col('price') >= 0)
        & F.col('event_type').isin('view', 'cart', 'purchase', 'remove_from_cart')
    )
    df = df.withColumn('is_valid', F.coalesce(valid, F.lit(False)))
    df.repartition(12).write.mode('overwrite').parquet(str(ROOT / 'data/staging/events'))
    clickstream_profile = (
        df.agg(
            F.count('*').alias('sample_rows'),
            F.sum(F.col('is_valid').cast('int')).alias('valid_rows'),
            F.sum(F.col('brand_missing').cast('int')).alias('brand_missing'),
            F.sum(F.col('category_missing').cast('int')).alias('category_missing'),
        )
        .first()
        .asDict()
    )

    # 2. ULB/Worldline credit-card
    ulb_raw = spark.read.option('header', True).option('inferSchema', False).csv(str(ROOT / 'data/raw/creditcard.csv'))
    ulb_df = (
        ulb_raw.withColumn('elapsed_seconds', F.col('Time').cast('double'))
        .withColumn('amount', F.col('Amount').cast('double'))
        .withColumn('is_fraud', F.col('Class').cast('int'))
    )
    for i in range(1, 29):
        ulb_df = ulb_df.withColumn(f'V{i}', F.col(f'V{i}').cast('double'))
    ulb_valid = (
        F.col('elapsed_seconds').isNotNull() & (F.col('elapsed_seconds') >= 0)
        & F.col('amount').isNotNull() & (F.col('amount') >= 0) & F.col('is_fraud').isin(0, 1)
    )
    for i in range(1, 29):
        ulb_valid = ulb_valid & F.col(f'V{i}').isNotNull()
    ulb_df = ulb_df.withColumn('is_valid', F.coalesce(ulb_valid, F.lit(False)))
    ulb_df.select('elapsed_seconds', 'amount', 'is_fraud', 'is_valid', *[f'V{i}' for i in range(1, 29)]).repartition(4).write.mode('overwrite').parquet(str(ROOT / 'data/staging/ulb_card'))
    ulb_profile = ulb_df.agg(
        F.count('*').alias('raw_rows'),
        F.sum(F.col('is_valid').cast('int')).alias('valid_rows'),
        F.sum(F.when(F.col('is_valid'), F.col('is_fraud')).otherwise(0)).alias('fraud_rows'),
    ).first().asDict()

    # 3. IEEE-CIS E-Commerce
    tx = spark.read.option('header', True).option('inferSchema', False).csv(str(ROOT / 'data/raw/ieee_train_transaction.csv'))
    ident = spark.read.option('header', True).option('inferSchema', False).csv(str(ROOT / 'data/raw/ieee_train_identity.csv'))
    joined = tx.join(ident, on='TransactionID', how='left')
    ie = (
        joined.withColumn('transaction_id', F.col('TransactionID').cast('long'))
        .withColumn('is_fraud', F.col('isFraud').cast('int'))
        .withColumn('elapsed_seconds', F.col('TransactionDT').cast('double'))
        .withColumn('amount', F.col('TransactionAmt').cast('double'))
        .withColumn('product_cd', F.coalesce(F.col('ProductCD'), F.lit('Unknown')))
        .withColumn('card1', F.col('card1').cast('bigint'))
        .withColumn('card2', F.col('card2').cast('double'))
        .withColumn('card3', F.col('card3').cast('double'))
        .withColumn('card5', F.col('card5').cast('double'))
        .withColumn('card_network', F.coalesce(F.col('card4'), F.lit('Unknown')))
        .withColumn('card_type', F.coalesce(F.col('card6'), F.lit('Unknown')))
        .withColumn('addr1', F.col('addr1').cast('double'))
        .withColumn('addr2', F.col('addr2').cast('double'))
        .withColumn('dist1', F.col('dist1').cast('double'))
        .withColumn('dist2', F.col('dist2').cast('double'))
        .withColumn('has_identity', F.col('DeviceType').isNotNull() | F.col('id_01').isNotNull())
        .withColumn('device_missing', F.col('DeviceType').isNull())
        .withColumn('email_missing', F.col('P_emaildomain').isNull())
        .withColumn('card_missing', F.col('card4').isNull() | F.col('card6').isNull())
        .withColumn('device_type', F.coalesce(F.col('DeviceType'), F.lit('Unknown')))
        .withColumn('device_info', F.coalesce(F.col('DeviceInfo'), F.lit('Unknown')))
        .withColumn('p_emaildomain', F.coalesce(F.col('P_emaildomain'), F.lit('Unknown')))
        .withColumn('r_emaildomain', F.coalesce(F.col('R_emaildomain'), F.lit('Unknown')))
    )
    for col_name in IEEE_C_COLS + IEEE_D_COLS + IEEE_ID_NUM_COLS + IEEE_V_COLS:
        ie = ie.withColumn(col_name, F.col(col_name).cast('double'))
    for col_name in IEEE_M_COLS:
        ie = ie.withColumn(col_name, F.coalesce(F.col(col_name), F.lit('Unknown')))
    ie_valid = (
        F.col('transaction_id').isNotNull()
        & F.col('elapsed_seconds').isNotNull() & (F.col('elapsed_seconds') >= 0)
        & F.col('amount').isNotNull() & (F.col('amount') >= 0) & F.col('is_fraud').isin(0, 1)
    )
    ie = ie.withColumn('is_valid', F.coalesce(ie_valid, F.lit(False)))
    keep_cols = [
        'transaction_id', 'is_fraud', 'elapsed_seconds', 'amount', 'product_cd',
        'card1', 'card2', 'card3', 'card5', 'card_network', 'card_type',
        'addr1', 'addr2', 'dist1', 'dist2', 'p_emaildomain', 'r_emaildomain',
        'device_type', 'device_info', 'has_identity', 'device_missing',
        'email_missing', 'card_missing', 'is_valid',
    ] + IEEE_C_COLS + IEEE_D_COLS + IEEE_M_COLS + IEEE_ID_NUM_COLS + IEEE_V_COLS
    ie.select(*keep_cols).repartition(8).write.mode('overwrite').parquet(str(ROOT / 'data/staging/ieee'))
    ieee_profile = ie.agg(
        F.count('*').alias('raw_rows'),
        F.sum(F.col('is_valid').cast('int')).alias('valid_rows'),
        F.sum(F.when(F.col('is_valid'), F.col('is_fraud')).otherwise(0)).alias('fraud_rows'),
        F.sum(F.col('has_identity').cast('int')).alias('with_identity_rows'),
        F.sum(F.col('device_missing').cast('int')).alias('device_missing'),
        F.sum(F.col('email_missing').cast('int')).alias('email_missing'),
    ).first().asDict()

    # 4. Sparkov
    sp_raw = spark.read.parquet(str(ROOT / 'data/raw/sparkov_transactions.parquet'))
    lat1, lon1 = F.radians(F.col('lat').cast('double')), F.radians(F.col('long').cast('double'))
    lat2, lon2 = F.radians(F.col('merch_lat').cast('double')), F.radians(F.col('merch_long').cast('double'))
    a = F.pow(F.sin((lat2 - lat1) / 2.0), 2) + F.cos(lat1) * F.cos(lat2) * F.pow(F.sin((lon2 - lon1) / 2.0), 2)
    haversine_km = F.lit(2.0 * 6371.0) * F.asin(F.sqrt(F.least(F.lit(1.0), F.greatest(F.lit(0.0), a))))
    sp = (
        sp_raw.withColumn('trans_ts', F.to_timestamp('trans_date_trans_time', 'yyyy-MM-dd HH:mm:ss'))
        .withColumn('cardholder_hash', F.sha2(F.col('cc_num').cast('string'), 256))
        .withColumn('merchant_name', F.coalesce(F.col('merchant'), F.lit('Unknown')))
        .withColumn('category', F.coalesce(F.col('category'), F.lit('Unknown')))
        .withColumn('is_online_channel', F.col('category').endswith('_net'))
        .withColumn('amount', F.col('amt').cast('double'))
        .withColumn('distance_km', haversine_km)
        .withColumn('gender', F.coalesce(F.col('gender'), F.lit('Unknown')))
        .withColumn('city', F.coalesce(F.col('city'), F.lit('Unknown')))
        .withColumn('state', F.coalesce(F.col('state'), F.lit('Unknown')))
        .withColumn('city_pop', F.col('city_pop').cast('bigint'))
        .withColumn('unix_time', F.col('unix_time').cast('bigint'))
        .withColumn('is_fraud', F.col('is_fraud').cast('int'))
    )
    sp_valid = (
        F.col('trans_ts').isNotNull() & F.col('cardholder_hash').isNotNull()
        & F.col('amount').isNotNull() & (F.col('amount') >= 0)
        & F.col('distance_km').isNotNull() & F.col('is_fraud').isin(0, 1)
    )
    sp = sp.withColumn('is_valid', F.coalesce(sp_valid, F.lit(False)))
    sp.select(
        'trans_num', 'trans_ts', 'unix_time', 'cardholder_hash', 'gender', 'city', 'state', 'city_pop',
        'merchant_name', 'category', 'is_online_channel', 'amount', 'distance_km', 'is_fraud', 'is_valid',
    ).repartition(8).write.mode('overwrite').parquet(str(ROOT / 'data/staging/sparkov'))
    sparkov_profile = sp.agg(
        F.count('*').alias('raw_rows'),
        F.sum(F.col('is_valid').cast('int')).alias('valid_rows'),
        F.sum(F.when(F.col('is_valid'), F.col('is_fraud')).otherwise(0)).alias('fraud_rows'),
        F.sum(F.col('is_online_channel').cast('int')).alias('online_channel_rows'),
    ).first().asDict()

    # 5. Card Transdata
    cb_raw = spark.read.parquet(str(ROOT / 'data/raw/card_transdata.parquet'))
    cb = (
        cb_raw.withColumn('distance_from_home', F.col('distance_from_home').cast('double'))
        .withColumn('distance_from_last_transaction', F.col('distance_from_last_transaction').cast('double'))
        .withColumn('ratio_to_median_purchase_price', F.col('ratio_to_median_purchase_price').cast('double'))
        .withColumn('repeat_retailer', F.col('repeat_retailer').cast('int'))
        .withColumn('used_chip', F.col('used_chip').cast('int'))
        .withColumn('used_pin_number', F.col('used_pin_number').cast('int'))
        .withColumn('online_order', F.col('online_order').cast('int'))
        .withColumn('is_fraud', F.col('fraud').cast('int'))
    )
    cb_valid = (
        F.col('distance_from_home').isNotNull() & (F.col('distance_from_home') >= 0)
        & F.col('distance_from_last_transaction').isNotNull() & (F.col('distance_from_last_transaction') >= 0)
        & F.col('ratio_to_median_purchase_price').isNotNull() & (F.col('ratio_to_median_purchase_price') >= 0)
        & F.col('repeat_retailer').isin(0, 1) & F.col('used_chip').isin(0, 1)
        & F.col('used_pin_number').isin(0, 1) & F.col('online_order').isin(0, 1) & F.col('is_fraud').isin(0, 1)
    )
    cb = cb.withColumn('is_valid', F.coalesce(cb_valid, F.lit(False)))
    cb.select(
        'distance_from_home', 'distance_from_last_transaction', 'ratio_to_median_purchase_price',
        'repeat_retailer', 'used_chip', 'used_pin_number', 'online_order', 'is_fraud', 'is_valid',
    ).repartition(4).write.mode('overwrite').parquet(str(ROOT / 'data/staging/card_transdata'))
    transdata_profile = cb.agg(
        F.count('*').alias('raw_rows'),
        F.sum(F.col('is_valid').cast('int')).alias('valid_rows'),
        F.sum(F.when(F.col('is_valid'), F.col('is_fraud')).otherwise(0)).alias('fraud_rows'),
        F.sum(F.col('online_order')).alias('online_order_rows'),
    ).first().asDict()

    spark.stop()
    return {
        'engine': 'pyspark',
        'clickstream': clickstream_profile,
        'ulb_card': ulb_profile,
        'ieee_cis': ieee_profile,
        'sparkov_merchant': sparkov_profile,
        'card_transdata': transdata_profile,
    }


def _run_duckdb_fallback() -> dict:
    import duckdb

    os.chdir(ROOT)
    c = duckdb.connect()
    c.execute("SET threads=2; SET memory_limit='3GB';")

    for sub in ['events', 'ulb_card', 'ieee', 'sparkov', 'card_transdata']:
        d = ROOT / 'data/staging' / sub
        if d.exists():
            shutil.rmtree(d)
        d.mkdir(parents=True, exist_ok=True)

    # 1. Clickstream
    c.execute("""
        CREATE OR REPLACE TEMP VIEW stg_events AS
        SELECT
            try_cast(source_key AS INTEGER) AS source_key,
            try_cast(source_row AS BIGINT) AS source_row,
            try_cast(source_key AS BIGINT) * 1000000000 + try_cast(source_row AS BIGINT) AS source_event_id,
            try_strptime(event_time, '%Y-%m-%d %H:%M:%S UTC')::TIMESTAMP AS event_ts,
            event_type,
            try_cast(product_id AS BIGINT) AS product_id,
            try_cast(category_id AS BIGINT) AS category_id,
            coalesce(category_code, 'Unknown') AS category_code,
            coalesce(brand, 'Unknown') AS brand,
            try_cast(price AS DECIMAL(18,2)) AS price,
            try_cast(user_id AS BIGINT) AS user_id,
            user_session,
            (brand IS NULL) AS brand_missing,
            (category_code IS NULL) AS category_missing,
            coalesce(
                try_cast(source_key AS INTEGER) IN (1, 3)
                AND try_cast(source_row AS BIGINT) IS NOT NULL
                AND try_strptime(event_time, '%Y-%m-%d %H:%M:%S UTC') IS NOT NULL
                AND try_cast(product_id AS BIGINT) IS NOT NULL
                AND try_cast(user_id AS BIGINT) IS NOT NULL
                AND user_session IS NOT NULL
                AND try_cast(price AS DECIMAL(18,2)) IS NOT NULL
                AND try_cast(price AS DECIMAL(18,2)) >= 0
                AND event_type IN ('view', 'cart', 'purchase', 'remove_from_cart'),
                false
            ) AS is_valid
        FROM read_csv('data/staging/sample.csv', header=true, all_varchar=true, nullstr='')
    """)
    c.execute("COPY stg_events TO 'data/staging/events/part-0.parquet' (FORMAT PARQUET, COMPRESSION ZSTD)")
    cs_row = c.sql('SELECT count(*), sum(is_valid::INT), sum(brand_missing::INT), sum(category_missing::INT) FROM stg_events').fetchone()
    clickstream_profile = {'sample_rows': int(cs_row[0]), 'valid_rows': int(cs_row[1]), 'brand_missing': int(cs_row[2]), 'category_missing': int(cs_row[3])}

    # 2. ULB/Worldline
    v_select = ', '.join(f'try_cast(V{i} AS DOUBLE) AS V{i}' for i in range(1, 29))
    v_valid = ' AND '.join(f'try_cast(V{i} AS DOUBLE) IS NOT NULL' for i in range(1, 29))
    c.execute(f"""
        CREATE OR REPLACE TEMP VIEW stg_ulb AS
        SELECT try_cast(Time AS DOUBLE) AS elapsed_seconds,
               try_cast(Amount AS DOUBLE) AS amount,
               try_cast(Class AS INTEGER) AS is_fraud,
               {v_select},
               coalesce(
                   try_cast(Time AS DOUBLE) >= 0 AND try_cast(Amount AS DOUBLE) >= 0
                   AND try_cast(Class AS INTEGER) IN (0, 1) AND {v_valid},
                   false
               ) AS is_valid
        FROM read_csv('data/raw/creditcard.csv', header=true, all_varchar=true)
    """)
    c.execute("COPY stg_ulb TO 'data/staging/ulb_card/part-0.parquet' (FORMAT PARQUET, COMPRESSION ZSTD)")
    ulb_row = c.sql('SELECT count(*), sum(is_valid::INT), sum(CASE WHEN is_valid THEN is_fraud ELSE 0 END) FROM stg_ulb').fetchone()
    ulb_profile = {'raw_rows': int(ulb_row[0]), 'valid_rows': int(ulb_row[1]), 'fraud_rows': int(ulb_row[2])}

    # 3. IEEE-CIS
    c_sel = ', '.join(f'try_cast(t.{col} AS DOUBLE) AS {col}' for col in IEEE_C_COLS)
    d_sel = ', '.join(f'try_cast(t.{col} AS DOUBLE) AS {col}' for col in IEEE_D_COLS)
    m_sel = ', '.join(f"coalesce(t.{col}, 'Unknown') AS {col}" for col in IEEE_M_COLS)
    id_sel = ', '.join(f'try_cast(i.{col} AS DOUBLE) AS {col}' for col in IEEE_ID_NUM_COLS)
    v_ie_sel = ', '.join(f'try_cast(t.{col} AS DOUBLE) AS {col}' for col in IEEE_V_COLS)
    c.execute(f"""
        CREATE OR REPLACE TEMP VIEW stg_ieee AS
        SELECT
            try_cast(t.TransactionID AS BIGINT) AS transaction_id,
            try_cast(t.isFraud AS INTEGER) AS is_fraud,
            try_cast(t.TransactionDT AS DOUBLE) AS elapsed_seconds,
            try_cast(t.TransactionAmt AS DOUBLE) AS amount,
            coalesce(t.ProductCD, 'Unknown') AS product_cd,
            try_cast(t.card1 AS BIGINT) AS card1,
            try_cast(t.card2 AS DOUBLE) AS card2,
            try_cast(t.card3 AS DOUBLE) AS card3,
            try_cast(t.card5 AS DOUBLE) AS card5,
            coalesce(t.card4, 'Unknown') AS card_network,
            coalesce(t.card6, 'Unknown') AS card_type,
            try_cast(t.addr1 AS DOUBLE) AS addr1,
            try_cast(t.addr2 AS DOUBLE) AS addr2,
            try_cast(t.dist1 AS DOUBLE) AS dist1,
            try_cast(t.dist2 AS DOUBLE) AS dist2,
            coalesce(t.P_emaildomain, 'Unknown') AS p_emaildomain,
            coalesce(t.R_emaildomain, 'Unknown') AS r_emaildomain,
            coalesce(i.DeviceType, 'Unknown') AS device_type,
            coalesce(i.DeviceInfo, 'Unknown') AS device_info,
            (i.DeviceType IS NOT NULL OR i.id_01 IS NOT NULL) AS has_identity,
            (i.DeviceType IS NULL) AS device_missing,
            (t.P_emaildomain IS NULL) AS email_missing,
            (t.card4 IS NULL OR t.card6 IS NULL) AS card_missing,
            coalesce(
                try_cast(t.TransactionID AS BIGINT) IS NOT NULL
                AND try_cast(t.TransactionDT AS DOUBLE) >= 0
                AND try_cast(t.TransactionAmt AS DOUBLE) >= 0
                AND try_cast(t.isFraud AS INTEGER) IN (0, 1),
                false
            ) AS is_valid,
            {c_sel}, {d_sel}, {m_sel}, {id_sel}, {v_ie_sel}
        FROM read_csv('data/raw/ieee_train_transaction.csv', header=true, all_varchar=true, nullstr='') t
        LEFT JOIN read_csv('data/raw/ieee_train_identity.csv', header=true, all_varchar=true, nullstr='') i
          ON t.TransactionID = i.TransactionID
    """)
    c.execute("COPY stg_ieee TO 'data/staging/ieee/part-0.parquet' (FORMAT PARQUET, COMPRESSION ZSTD)")
    ie_row = c.sql('SELECT count(*), sum(is_valid::INT), sum(CASE WHEN is_valid THEN is_fraud ELSE 0 END), sum(has_identity::INT), sum(device_missing::INT), sum(email_missing::INT) FROM stg_ieee').fetchone()
    ieee_profile = {
        'raw_rows': int(ie_row[0]), 'valid_rows': int(ie_row[1]), 'fraud_rows': int(ie_row[2]),
        'with_identity_rows': int(ie_row[3]), 'device_missing': int(ie_row[4]), 'email_missing': int(ie_row[5]),
    }

    # 4. Sparkov
    c.execute("""
        CREATE OR REPLACE TEMP VIEW stg_sparkov AS
        WITH coords AS (
            SELECT *,
                   try_strptime(trans_date_trans_time, '%Y-%m-%d %H:%M:%S')::TIMESTAMP AS trans_ts,
                   sha256(cc_num::VARCHAR) AS cardholder_hash,
                   radians(lat::DOUBLE) AS lat1, radians(long::DOUBLE) AS lon1,
                   radians(merch_lat::DOUBLE) AS lat2, radians(merch_long::DOUBLE) AS lon2
            FROM read_parquet('data/raw/sparkov_transactions.parquet')
        )
        SELECT
            trans_num,
            trans_ts,
            unix_time::BIGINT AS unix_time,
            cardholder_hash,
            coalesce(gender, 'Unknown') AS gender,
            coalesce(city, 'Unknown') AS city,
            coalesce(state, 'Unknown') AS state,
            city_pop::BIGINT AS city_pop,
            coalesce(merchant, 'Unknown') AS merchant_name,
            coalesce(category, 'Unknown') AS category,
            ends_with(coalesce(category, 'Unknown'), '_net') AS is_online_channel,
            amt::DOUBLE AS amount,
            2.0 * 6371.0 * asin(sqrt(least(1.0, greatest(0.0,
                pow(sin((lat2 - lat1) / 2.0), 2) + cos(lat1) * cos(lat2) * pow(sin((lon2 - lon1) / 2.0), 2)
            )))) AS distance_km,
            is_fraud::INTEGER AS is_fraud,
            coalesce(trans_ts IS NOT NULL AND cardholder_hash IS NOT NULL AND amt >= 0 AND is_fraud IN (0, 1), false) AS is_valid
        FROM coords
    """)
    c.execute("COPY stg_sparkov TO 'data/staging/sparkov/part-0.parquet' (FORMAT PARQUET, COMPRESSION ZSTD)")
    sp_row = c.sql('SELECT count(*), sum(is_valid::INT), sum(CASE WHEN is_valid THEN is_fraud ELSE 0 END), sum(is_online_channel::INT) FROM stg_sparkov').fetchone()
    sparkov_profile = {'raw_rows': int(sp_row[0]), 'valid_rows': int(sp_row[1]), 'fraud_rows': int(sp_row[2]), 'online_channel_rows': int(sp_row[3])}

    # 5. Card Transdata
    c.execute("""
        CREATE OR REPLACE TEMP VIEW stg_cb AS
        SELECT distance_from_home::DOUBLE AS distance_from_home,
               distance_from_last_transaction::DOUBLE AS distance_from_last_transaction,
               ratio_to_median_purchase_price::DOUBLE AS ratio_to_median_purchase_price,
               repeat_retailer::INTEGER AS repeat_retailer,
               used_chip::INTEGER AS used_chip,
               used_pin_number::INTEGER AS used_pin_number,
               online_order::INTEGER AS online_order,
               fraud::INTEGER AS is_fraud,
               coalesce(
                   distance_from_home >= 0 AND distance_from_last_transaction >= 0
                   AND ratio_to_median_purchase_price >= 0
                   AND repeat_retailer IN (0, 1) AND used_chip IN (0, 1)
                   AND used_pin_number IN (0, 1) AND online_order IN (0, 1) AND fraud IN (0, 1),
                   false
               ) AS is_valid
        FROM read_parquet('data/raw/card_transdata.parquet')
    """)
    c.execute("COPY stg_cb TO 'data/staging/card_transdata/part-0.parquet' (FORMAT PARQUET, COMPRESSION ZSTD)")
    cb_row = c.sql('SELECT count(*), sum(is_valid::INT), sum(CASE WHEN is_valid THEN is_fraud ELSE 0 END), sum(online_order) FROM stg_cb').fetchone()
    transdata_profile = {'raw_rows': int(cb_row[0]), 'valid_rows': int(cb_row[1]), 'fraud_rows': int(cb_row[2]), 'online_order_rows': int(cb_row[3])}

    c.close()
    return {
        'engine': 'duckdb_fallback',
        'clickstream': clickstream_profile,
        'ulb_card': ulb_profile,
        'ieee_cis': ieee_profile,
        'sparkov_merchant': sparkov_profile,
        'card_transdata': transdata_profile,
    }


def run() -> None:
    t = time.perf_counter()
    res = _run_pyspark() if _java_available() else _run_duckdb_fallback()
    profile = dict(res['clickstream'])
    profile['engine'] = res['engine']
    profile['datasets'] = {
        'rees46_clickstream': res['clickstream'],
        'ulb_card': res['ulb_card'],
        'ieee_cis': res['ieee_cis'],
        'sparkov_merchant': res['sparkov_merchant'],
        'card_transdata': res['card_transdata'],
    }
    profile['seconds'] = time.perf_counter() - t
    (ROOT / 'results').mkdir(exist_ok=True)
    (ROOT / 'results/staging_quality.json').write_text(json.dumps(profile, indent=2, default=str))
    print(json.dumps(profile, indent=2, default=str), flush=True)


if __name__ == '__main__':
    run()
