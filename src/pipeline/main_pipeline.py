import sys
sys.path.insert(0, '/Users/christbastianwaruwu/fraud_graph_env')

import os
import glob
import logging
import time
import pandas as pd
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from src.config.neo4j_config import Neo4jConnection

# ── LOGGING SETUP ─────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)s | %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger(__name__)


# ══════════════════════════════════════════════════════════════
# STEP 1: SPARK SESSION
# ══════════════════════════════════════════════════════════════

def create_spark_session():
    """Membuat SparkSession yang dioptimasi."""
    logger.info('Creating Spark session...')
    spark = SparkSession.builder \
        .appName('SyntheticIdentityGraphWeaver_Pipeline') \
        .config('spark.driver.memory', '4g') \
        .config('spark.sql.adaptive.enabled', 'true') \
        .config('spark.sql.shuffle.partitions', '200') \
        .getOrCreate()
    spark.sparkContext.setLogLevel('WARN')
    logger.info(f'Spark version: {spark.version}')
    return spark


# ══════════════════════════════════════════════════════════════
# STEP 2: LOAD DATA
# ══════════════════════════════════════════════════════════════

def load_all_variants(spark, data_dir: str,
                       nrows_per_file: int = 17000):
    """Load semua 6 file CSV dan gabungkan."""
    logger.info('Loading all CSV variants...')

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
            nrows=nrows_per_file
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
        all_pandas.append(pdf)
        logger.info(f'  Loaded {source_name}: {len(pdf):,} rows')

    combined_pdf = pd.concat(all_pandas, ignore_index=True)
    combined_df  = spark.createDataFrame(combined_pdf)
    logger.info(f'Total combined: {combined_df.count():,} rows')
    return combined_df


# ══════════════════════════════════════════════════════════════
# STEP 3: FEATURE ENGINEERING
# ══════════════════════════════════════════════════════════════

def engineer_features(df):
    """Feature engineering untuk graph construction."""
    logger.info('Engineering features...')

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
    df = df.withColumn('record_id',
        F.monotonically_increasing_id())
    df = df.withColumn('account_id',
        F.sha2(F.concat_ws('|',
            F.col('customer_age').cast('string'),
            F.col('income').cast('string'),
            F.col('credit_risk_score').cast('string'),
            F.col('month').cast('string'),
            F.col('record_id').cast('string')
        ), 256))

    logger.info('Feature engineering done!')
    return df


# ══════════════════════════════════════════════════════════════
# STEP 4: EXPORT TO CSV
# ══════════════════════════════════════════════════════════════

def export_all_graph_data(df, output_dir: str):
    """Export semua nodes dan edges ke CSV."""
    logger.info('Exporting graph data to CSV...')
    os.makedirs(output_dir, exist_ok=True)

    # ── NODES ─────────────────────────────────────────────────
    logger.info('  Exporting Account nodes...')
    df.select(
        'account_id', 'fraud_bool', 'income', 'customer_age',
        'credit_risk_score', 'rule_based_fraud_score',
        'employment_status', 'housing_status', 'data_source',
        'x1', 'x2'
    ).distinct().coalesce(1).write.mode('overwrite') \
        .option('header', 'true') \
        .csv(os.path.join(output_dir, 'nodes_accounts'))

    logger.info('  Exporting DeviceCluster nodes...')
    df.select(
        F.sha2(F.concat_ws('|', 'device_os',
            F.col('device_distinct_emails_8w').cast('string')
        ), 256).alias('device_id'),
        'device_os', 'device_distinct_emails_8w',
        'device_fraud_count', 'is_device_shared', 'keep_alive_session'
    ).distinct().coalesce(1).write.mode('overwrite') \
        .option('header', 'true') \
        .csv(os.path.join(output_dir, 'nodes_devices'))

    logger.info('  Exporting BirthDateCluster nodes...')
    df.select(
        F.col('date_of_birth_distinct_emails_4w')
         .cast('string').alias('dob_id'),
        'date_of_birth_distinct_emails_4w', 'is_dob_shared'
    ).distinct().coalesce(1).write.mode('overwrite') \
        .option('header', 'true') \
        .csv(os.path.join(output_dir, 'nodes_birthdates'))

    logger.info('  Exporting EmailType nodes...')
    df.select(
        F.sha2(F.concat_ws('|',
            F.col('email_is_free').cast('string'),
            F.col('email_risk').cast('string')
        ), 256).alias('email_id'),
        'email_is_free', 'name_email_similarity', 'email_risk'
    ).distinct().coalesce(1).write.mode('overwrite') \
        .option('header', 'true') \
        .csv(os.path.join(output_dir, 'nodes_emails'))

    logger.info('  Exporting ZipCluster nodes...')
    df.select(
        F.col('zip_count_4w').cast('string').alias('zip_id'),
        'zip_count_4w'
    ).distinct().coalesce(1).write.mode('overwrite') \
        .option('header', 'true') \
        .csv(os.path.join(output_dir, 'nodes_zips'))

    # ── EDGES ─────────────────────────────────────────────────
    logger.info('  Exporting USES_DEVICE edges...')
    df.select(
        F.col('account_id').alias('start_id'),
        F.sha2(F.concat_ws('|', 'device_os',
            F.col('device_distinct_emails_8w').cast('string')
        ), 256).alias('end_id'),
        F.lit('USES_DEVICE').alias('type'),
        'session_length_in_minutes', 'keep_alive_session', 'source'
    ).coalesce(1).write.mode('overwrite') \
        .option('header', 'true') \
        .csv(os.path.join(output_dir, 'edges_uses_device'))

    logger.info('  Exporting SHARES_BIRTHDATE edges...')
    df.select(
        F.col('account_id').alias('start_id'),
        F.col('date_of_birth_distinct_emails_4w')
         .cast('string').alias('end_id'),
        F.lit('SHARES_BIRTHDATE').alias('type'),
        'date_of_birth_distinct_emails_4w', 'is_dob_shared'
    ).coalesce(1).write.mode('overwrite') \
        .option('header', 'true') \
        .csv(os.path.join(output_dir, 'edges_shares_birthdate'))

    logger.info('  Exporting USES_EMAIL_TYPE edges...')
    df.select(
        F.col('account_id').alias('start_id'),
        F.sha2(F.concat_ws('|',
            F.col('email_is_free').cast('string'),
            F.col('email_risk').cast('string')
        ), 256).alias('end_id'),
        F.lit('USES_EMAIL_TYPE').alias('type'),
        'email_risk', 'name_email_similarity'
    ).coalesce(1).write.mode('overwrite') \
        .option('header', 'true') \
        .csv(os.path.join(output_dir, 'edges_uses_email'))

    logger.info('  Exporting OPERATES_IN_ZIP edges...')
    df.select(
        F.col('account_id').alias('start_id'),
        F.col('zip_count_4w').cast('string').alias('end_id'),
        F.lit('OPERATES_IN_ZIP').alias('type'),
        'zip_count_4w', 'days_since_request'
    ).coalesce(1).write.mode('overwrite') \
        .option('header', 'true') \
        .csv(os.path.join(output_dir, 'edges_operates_in_zip'))

    logger.info('All graph data exported!')


# ══════════════════════════════════════════════════════════════
# STEP 5: IMPORT TO NEO4J
# ══════════════════════════════════════════════════════════════

def get_csv(folder: str, base_dir: str) -> str:
    """Otomatis cari file CSV di folder."""
    files = glob.glob(f'{base_dir}/{folder}/*.csv')
    return files[0] if files else None


def import_to_neo4j(output_dir: str,
                     batch_size: int = 1000,
                     limit: int = 100000):
    """Import semua nodes dan edges ke Neo4j."""
    logger.info('Importing data to Neo4j...')

    with Neo4jConnection() as conn:

        # ── CLEAR DATABASE ─────────────────────────────────────
        logger.info('  Clearing existing data...')
        conn.query('MATCH (n) DETACH DELETE n')

        # ── IMPORT ACCOUNT NODES ───────────────────────────────
        logger.info('  Importing Account nodes...')
        csv_path = get_csv('nodes_accounts', output_dir)
        df = pd.read_csv(csv_path, nrows=limit)
        total = len(df)
        query = """
        UNWIND $batch AS row
        MERGE (a:Account {account_id: row.account_id})
        SET a.fraud_bool = CASE row.fraud_bool
                           WHEN '' THEN null
                           ELSE toInteger(row.fraud_bool) END,
            a.income = toFloat(row.income),
            a.customer_age = toInteger(row.customer_age),
            a.credit_risk_score = toInteger(row.credit_risk_score),
            a.rule_based_fraud_score =
                toFloat(row.rule_based_fraud_score),
            a.employment_status = row.employment_status,
            a.housing_status = row.housing_status,
            a.data_source = row.data_source
        """
        for i in range(0, total, batch_size):
            batch = df.iloc[i:i+batch_size].fillna('').to_dict('records')
            conn.query(query, {'batch': batch})
        logger.info(f'  Account nodes imported: {total:,}')

        # ── IMPORT DEVICE NODES ────────────────────────────────
        logger.info('  Importing DeviceCluster nodes...')
        csv_path = get_csv('nodes_devices', output_dir)
        df = pd.read_csv(csv_path)
        query = """
        UNWIND $batch AS row
        MERGE (d:DeviceCluster {device_id: row.device_id})
        SET d.device_os = row.device_os,
            d.device_distinct_emails_8w =
                toInteger(row.device_distinct_emails_8w),
            d.device_fraud_count =
                toInteger(row.device_fraud_count),
            d.is_device_shared = toInteger(row.is_device_shared)
        """
        for i in range(0, len(df), batch_size):
            batch = df.iloc[i:i+batch_size].fillna('').to_dict('records')
            conn.query(query, {'batch': batch})
        logger.info(f'  DeviceCluster nodes imported: {len(df):,}')

        # ── IMPORT BIRTHDATE NODES ─────────────────────────────
        logger.info('  Importing BirthDateCluster nodes...')
        csv_path = get_csv('nodes_birthdates', output_dir)
        df = pd.read_csv(csv_path)
        query = """
        UNWIND $batch AS row
        MERGE (b:BirthDateCluster {dob_id: row.dob_id})
        SET b.date_of_birth_distinct_emails_4w =
                toInteger(row.date_of_birth_distinct_emails_4w),
            b.is_dob_shared = toInteger(row.is_dob_shared)
        """
        for i in range(0, len(df), batch_size):
            batch = df.iloc[i:i+batch_size].fillna('').to_dict('records')
            conn.query(query, {'batch': batch})
        logger.info(f'  BirthDateCluster nodes imported: {len(df):,}')

        # ── IMPORT EMAIL NODES ─────────────────────────────────
        logger.info('  Importing EmailType nodes...')
        csv_path = get_csv('nodes_emails', output_dir)
        df = pd.read_csv(csv_path)
        query = """
        UNWIND $batch AS row
        MERGE (e:EmailType {email_id: row.email_id})
        SET e.email_is_free = toInteger(row.email_is_free),
            e.email_risk = toInteger(row.email_risk),
            e.name_email_similarity =
                toFloat(row.name_email_similarity)
        """
        for i in range(0, len(df), batch_size):
            batch = df.iloc[i:i+batch_size].fillna('').to_dict('records')
            conn.query(query, {'batch': batch})
        logger.info(f'  EmailType nodes imported: {len(df):,}')

        # ── IMPORT ZIP NODES ───────────────────────────────────
        logger.info('  Importing ZipCluster nodes...')
        csv_path = get_csv('nodes_zips', output_dir)
        df = pd.read_csv(csv_path)
        query = """
        UNWIND $batch AS row
        MERGE (z:ZipCluster {zip_id: row.zip_id})
        SET z.zip_count_4w = toInteger(row.zip_count_4w)
        """
        for i in range(0, len(df), batch_size):
            batch = df.iloc[i:i+batch_size].fillna('').to_dict('records')
            conn.query(query, {'batch': batch})
        logger.info(f'  ZipCluster nodes imported: {len(df):,}')

        # ── IMPORT EDGES ───────────────────────────────────────
        edge_configs = [
            {
                'folder': 'edges_uses_device',
                'label':  'USES_DEVICE',
                'query': """
                UNWIND $batch AS row
                MATCH (a:Account {account_id: row.start_id})
                MATCH (d:DeviceCluster {device_id: row.end_id})
                MERGE (a)-[r:USES_DEVICE]->(d)
                SET r.session_length =
                        toFloat(row.session_length_in_minutes),
                    r.keep_alive = toInteger(row.keep_alive_session),
                    r.source = row.source
                """
            },
            {
                'folder': 'edges_shares_birthdate',
                'label':  'SHARES_BIRTHDATE',
                'query': """
                UNWIND $batch AS row
                MATCH (a:Account {account_id: row.start_id})
                MATCH (b:BirthDateCluster {dob_id: row.end_id})
                MERGE (a)-[r:SHARES_BIRTHDATE]->(b)
                SET r.is_dob_shared = toInteger(row.is_dob_shared)
                """
            },
            {
                'folder': 'edges_uses_email',
                'label':  'USES_EMAIL_TYPE',
                'query': """
                UNWIND $batch AS row
                MATCH (a:Account {account_id: row.start_id})
                MATCH (e:EmailType {email_id: row.end_id})
                MERGE (a)-[r:USES_EMAIL_TYPE]->(e)
                SET r.email_risk = toInteger(row.email_risk),
                    r.name_email_similarity =
                        toFloat(row.name_email_similarity)
                """
            },
            {
                'folder': 'edges_operates_in_zip',
                'label':  'OPERATES_IN_ZIP',
                'query': """
                UNWIND $batch AS row
                MATCH (a:Account {account_id: row.start_id})
                MATCH (z:ZipCluster {zip_id: row.end_id})
                MERGE (a)-[r:OPERATES_IN_ZIP]->(z)
                SET r.zip_count_4w = toInteger(row.zip_count_4w)
                """
            },
        ]

        for config in edge_configs:
            logger.info(f"  Importing {config['label']} edges...")
            csv_path = get_csv(config['folder'], output_dir)
            df = pd.read_csv(csv_path)
            for i in range(0, len(df), batch_size):
                batch = df.iloc[i:i+batch_size] \
                           .fillna('').to_dict('records')
                conn.query(config['query'], {'batch': batch})
            logger.info(
                f"  {config['label']} edges imported: {len(df):,}"
            )

    logger.info('All data imported to Neo4j!')


# ══════════════════════════════════════════════════════════════
# STEP 6: POST-PROCESSING DI NEO4J
# ══════════════════════════════════════════════════════════════

def run_neo4j_post_processing():
    """Jalankan query Neo4j setelah import selesai."""
    logger.info('Running Neo4j post-processing...')

    with Neo4jConnection() as conn:

        # Buat relationships SIMILAR_PROFILE
        logger.info('  Creating SIMILAR_PROFILE relationships...')
        conn.query("""
        MATCH (a:Account)
        WHERE a.employment_status IS NOT NULL
        WITH a.employment_status AS status, collect(a) AS accounts
        WHERE size(accounts) > 1
        UNWIND range(0, size(accounts)-2) AS i
        WITH accounts[i] AS a1, accounts[i+1] AS a2
        MERGE (a1)-[:SIMILAR_PROFILE]->(a2)
        """)
        logger.info('  SIMILAR_PROFILE relationships created!')

        # Hitung graph fraud score
        logger.info('  Computing graph fraud scores...')
        conn.query("""
        MATCH (a:Account)
        OPTIONAL MATCH (a)-[:USES_DEVICE]->(d:DeviceCluster)
          WHERE d.device_fraud_count > 0
        WITH a, count(d) AS risky_devices
        OPTIONAL MATCH (a)-[:SHARES_BIRTHDATE]->(b:BirthDateCluster)
          WHERE b.is_dob_shared = 1
        WITH a, risky_devices, count(b) AS shared_dob
        SET a.graph_fraud_score = (
            a.rule_based_fraud_score +
            (risky_devices * 25) +
            (shared_dob * 35)
        )
        """)
        logger.info('  Graph fraud scores computed!')

    logger.info('Post-processing selesai!')


# ══════════════════════════════════════════════════════════════
# MAIN PIPELINE
# ══════════════════════════════════════════════════════════════

def run_pipeline(
    data_dir:   str = '/Users/christbastianwaruwu/fraud_graph_env/data/raw',
    output_dir: str = '/Users/christbastianwaruwu/fraud_graph_env/data/graph_export',
    nrows_per_file: int = 17000,
    batch_size: int = 1000,
    limit: int = 100000
):
    """
    Pipeline utama end-to-end.

    Urutan:
    1. Init Spark
    2. Load data (6 CSV files)
    3. Feature engineering
    4. Export ke CSV (nodes + edges)
    5. Import ke Neo4j
    6. Post-processing (relationships + fraud scoring)
    """
    start_time = time.time()
    run_id = datetime.now().strftime('%Y%m%d_%H%M%S')

    logger.info('=' * 60)
    logger.info('SYNTHETIC IDENTITY GRAPH WEAVER PIPELINE')
    logger.info(f'Run ID  : {run_id}')
    logger.info(f'Data Dir: {data_dir}')
    logger.info(f'Out Dir : {output_dir}')
    logger.info(f'Rows/File: {nrows_per_file:,}')
    logger.info('=' * 60)

    try:
        # Step 1: Spark Session
        logger.info('\n[STEP 1/6] Creating Spark session...')
        spark = create_spark_session()

        # Step 2: Load Data
        logger.info('\n[STEP 2/6] Loading data...')
        df = load_all_variants(spark, data_dir, nrows_per_file)

        # Step 3: Feature Engineering
        logger.info('\n[STEP 3/6] Engineering features...')
        df = engineer_features(df)
        df.cache()

        # Step 4: Export CSV
        logger.info('\n[STEP 4/6] Exporting graph data to CSV...')
        export_all_graph_data(df, output_dir)

        # Step 5: Import to Neo4j
        logger.info('\n[STEP 5/6] Importing to Neo4j...')
        import_to_neo4j(output_dir, batch_size, limit)

        # Step 6: Post-processing
        logger.info('\n[STEP 6/6] Running post-processing...')
        run_neo4j_post_processing()

        # Done
        elapsed = round(time.time() - start_time, 2)
        logger.info('\n' + '=' * 60)
        logger.info('PIPELINE COMPLETED SUCCESSFULLY!')
        logger.info(f'Run ID  : {run_id}')
        logger.info(f'Duration: {elapsed} seconds')
        logger.info('=' * 60)

    except Exception as e:
        elapsed = round(time.time() - start_time, 2)
        logger.error('\n' + '=' * 60)
        logger.error(f'PIPELINE FAILED after {elapsed} seconds!')
        logger.error(f'Error: {str(e)}')
        logger.error('=' * 60)
        raise

    finally:
        spark.stop()
        logger.info('Spark session stopped.')


# ══════════════════════════════════════════════════════════════
# ENTRY POINT
# ══════════════════════════════════════════════════════════════

if __name__ == '__main__':
    run_pipeline(
        data_dir   = '/Users/christbastianwaruwu/fraud_graph_env/data/raw',
        output_dir = '/Users/christbastianwaruwu/fraud_graph_env/data/graph_export',
        nrows_per_file = 17000,
        batch_size     = 1000,
        limit          = 100000
    )