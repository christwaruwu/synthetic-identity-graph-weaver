import sys
sys.path.insert(0, '/Users/christbastianwaruwu/fraud_graph_env')

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
import pandas as pd
import os

def create_spark_session():
    spark = SparkSession.builder \
        .appName('SyntheticIdentityGraphWeaver') \
        .config('spark.driver.memory', '4g') \
        .getOrCreate()
    spark.sparkContext.setLogLevel('WARN')
    return spark

def load_all_variants(spark, data_dir):
    files = {
        'Base':        'Base.csv',
        'Variant_I':   'Variant_I.csv',
        'Variant_II':  'Variant_II.csv',
        'Variant_III': 'Variant_III.csv',
        'Variant_IV':  'Variant_IV.csv',
        'Variant_V':   'Variant_V.csv',
    }

    standard_cols = [
        'fraud_bool', 'income', 'name_email_similarity',
        'prev_address_months_count', 'current_address_months_count',
        'customer_age', 'days_since_request', 'intended_balcon_amount',
        'payment_type', 'zip_count_4w', 'velocity_6h', 'velocity_24h',
        'velocity_4w', 'bank_branch_count_8w',
        'date_of_birth_distinct_emails_4w', 'employment_status',
        'credit_risk_score', 'email_is_free', 'housing_status',
        'phone_home_valid', 'phone_mobile_valid', 'bank_months_count',
        'has_other_cards', 'proposed_credit_limit', 'foreign_request',
        'source', 'session_length_in_minutes', 'device_os',
        'keep_alive_session', 'device_distinct_emails_8w',
        'device_fraud_count', 'month', 'x1', 'x2'
    ]

    all_pandas = []

    for source_name, filename in files.items():
        filepath = os.path.join(data_dir, filename)
        pdf = pd.read_csv(
            filepath,
            sep=',',
            encoding='utf-8-sig',
            low_memory=False,
            nrows=17000
        )

        if 'x1' not in pdf.columns:
            pdf['x1'] = None
        if 'x2' not in pdf.columns:
            pdf['x2'] = None

        pdf['data_source'] = source_name

        for col in standard_cols:
            if col not in pdf.columns:
                pdf[col] = None

        pdf = pdf[standard_cols + ['data_source']]
        print(f'Loaded {source_name}: {len(pdf):,} rows')
        all_pandas.append(pdf)

    combined_pdf = pd.concat(all_pandas, ignore_index=True)
    print(f'\nTotal combined: {len(combined_pdf):,} rows')
    combined_df = spark.createDataFrame(combined_pdf)
    return combined_df

def engineer_features(df):
    df = df.withColumn('is_device_shared',
        (F.col('device_distinct_emails_8w') > 1).cast('integer'))
    df = df.withColumn('is_dob_shared',
        (F.col('date_of_birth_distinct_emails_4w') > 1).cast('integer'))
    df = df.withColumn('email_risk',
        F.when(
            (F.col('email_is_free') == 1) &
            (F.col('name_email_similarity') < 0.3), 2
        ).when(F.col('email_is_free') == 1, 1).otherwise(0))
    df = df.withColumn('rule_based_fraud_score',
        (F.col('is_device_shared') * 30) +
        (F.col('is_dob_shared') * 30) +
        (F.col('device_fraud_count') * 20) +
        (F.col('email_risk') * 10) +
        F.when(F.col('foreign_request') == 1, 10).otherwise(0))
    df = df.withColumn('record_id', F.monotonically_increasing_id())
    df = df.withColumn('account_id',
        F.sha2(F.concat_ws('|',
            F.col('customer_age').cast('string'),
            F.col('income').cast('string'),
            F.col('credit_risk_score').cast('string'),
            F.col('month').cast('string'),
            F.col('record_id').cast('string')
        ), 256))
    return df

# ── EXPORT NODES ──────────────────────────────────────────────────

def export_account_nodes(df, output_dir):
    account_nodes = df.select(
        'account_id', 'fraud_bool', 'income', 'customer_age',
        'credit_risk_score', 'rule_based_fraud_score',
        'employment_status', 'housing_status', 'data_source', 'x1', 'x2'
    ).distinct()
    path = os.path.join(output_dir, 'nodes_accounts')
    account_nodes.coalesce(1).write.mode('overwrite') \
        .option('header', 'true').csv(path)
    print(f'Exported {account_nodes.count():,} Account nodes')

def export_device_nodes(df, output_dir):
    device_nodes = df.select(
        F.sha2(F.concat_ws('|',
            F.col('device_os'),
            F.col('device_distinct_emails_8w').cast('string')
        ), 256).alias('device_id'),
        F.col('device_os'),
        F.col('device_distinct_emails_8w'),
        F.col('device_fraud_count'),
        F.col('is_device_shared'),
        F.col('keep_alive_session')
    ).distinct()
    path = os.path.join(output_dir, 'nodes_devices')
    device_nodes.coalesce(1).write.mode('overwrite') \
        .option('header', 'true').csv(path)
    print(f'Exported {device_nodes.count():,} DeviceCluster nodes')

def export_birthdate_nodes(df, output_dir):
    bd_nodes = df.select(
        F.col('date_of_birth_distinct_emails_4w').cast('string').alias('dob_id'),
        F.col('date_of_birth_distinct_emails_4w'),
        F.col('is_dob_shared')
    ).distinct()
    path = os.path.join(output_dir, 'nodes_birthdates')
    bd_nodes.coalesce(1).write.mode('overwrite') \
        .option('header', 'true').csv(path)
    print(f'Exported {bd_nodes.count():,} BirthDateCluster nodes')

def export_email_nodes(df, output_dir):
    email_nodes = df.select(
        F.sha2(F.concat_ws('|',
            F.col('email_is_free').cast('string'),
            F.col('email_risk').cast('string')
        ), 256).alias('email_id'),
        F.col('email_is_free'),
        F.col('name_email_similarity'),
        F.col('email_risk')
    ).distinct()
    path = os.path.join(output_dir, 'nodes_emails')
    email_nodes.coalesce(1).write.mode('overwrite') \
        .option('header', 'true').csv(path)
    print(f'Exported {email_nodes.count():,} EmailType nodes')

def export_zip_nodes(df, output_dir):
    zip_nodes = df.select(
        F.col('zip_count_4w').cast('string').alias('zip_id'),
        F.col('zip_count_4w')
    ).distinct()
    path = os.path.join(output_dir, 'nodes_zips')
    zip_nodes.coalesce(1).write.mode('overwrite') \
        .option('header', 'true').csv(path)
    print(f'Exported {zip_nodes.count():,} ZipCluster nodes')

# ── EXPORT EDGES ──────────────────────────────────────────────────

def export_device_edges(df, output_dir):
    edges = df.select(
        F.col('account_id').alias('start_id'),
        F.sha2(F.concat_ws('|',
            F.col('device_os'),
            F.col('device_distinct_emails_8w').cast('string')
        ), 256).alias('end_id'),
        F.lit('USES_DEVICE').alias('type'),
        F.col('session_length_in_minutes'),
        F.col('keep_alive_session'),
        F.col('source')
    )
    path = os.path.join(output_dir, 'edges_uses_device')
    edges.coalesce(1).write.mode('overwrite') \
        .option('header', 'true').csv(path)
    print(f'Exported {edges.count():,} USES_DEVICE edges')

def export_birthdate_edges(df, output_dir):
    edges = df.select(
        F.col('account_id').alias('start_id'),
        F.col('date_of_birth_distinct_emails_4w').cast('string').alias('end_id'),
        F.lit('SHARES_BIRTHDATE').alias('type'),
        F.col('date_of_birth_distinct_emails_4w'),
        F.col('is_dob_shared')
    )
    path = os.path.join(output_dir, 'edges_shares_birthdate')
    edges.coalesce(1).write.mode('overwrite') \
        .option('header', 'true').csv(path)
    print(f'Exported {edges.count():,} SHARES_BIRTHDATE edges')

def export_email_edges(df, output_dir):
    edges = df.select(
        F.col('account_id').alias('start_id'),
        F.sha2(F.concat_ws('|',
            F.col('email_is_free').cast('string'),
            F.col('email_risk').cast('string')
        ), 256).alias('end_id'),
        F.lit('USES_EMAIL_TYPE').alias('type'),
        F.col('email_risk'),
        F.col('name_email_similarity')
    )
    path = os.path.join(output_dir, 'edges_uses_email')
    edges.coalesce(1).write.mode('overwrite') \
        .option('header', 'true').csv(path)
    print(f'Exported {edges.count():,} USES_EMAIL_TYPE edges')

def export_zip_edges(df, output_dir):
    edges = df.select(
        F.col('account_id').alias('start_id'),
        F.col('zip_count_4w').cast('string').alias('end_id'),
        F.lit('OPERATES_IN_ZIP').alias('type'),
        F.col('zip_count_4w'),
        F.col('days_since_request')
    )
    path = os.path.join(output_dir, 'edges_operates_in_zip')
    edges.coalesce(1).write.mode('overwrite') \
        .option('header', 'true').csv(path)
    print(f'Exported {edges.count():,} OPERATES_IN_ZIP edges')

# ── MAIN ──────────────────────────────────────────────────────────

if __name__ == '__main__':
    DATA_DIR   = '/Users/christbastianwaruwu/fraud_graph_env/data/raw'
    OUTPUT_DIR = '/Users/christbastianwaruwu/fraud_graph_env/data/graph_export'

    spark = create_spark_session()
    df    = load_all_variants(spark, DATA_DIR)
    df    = engineer_features(df)
    df.cache()

    os.makedirs(OUTPUT_DIR, exist_ok=True)

    print('\n=== EXPORTING NODES ===')
    export_account_nodes(df, OUTPUT_DIR)
    export_device_nodes(df, OUTPUT_DIR)
    export_birthdate_nodes(df, OUTPUT_DIR)
    export_email_nodes(df, OUTPUT_DIR)
    export_zip_nodes(df, OUTPUT_DIR)

    print('\n=== EXPORTING EDGES ===')
    export_device_edges(df, OUTPUT_DIR)
    export_birthdate_edges(df, OUTPUT_DIR)
    export_email_edges(df, OUTPUT_DIR)
    export_zip_edges(df, OUTPUT_DIR)

    print('\nExport semua selesai!')
    spark.stop()