# src/config/spark_config.py - VERSI OPTIMIZED

import sys
sys.path.insert(0, '/Users/christbastianwaruwu/fraud_graph_env')

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

def create_spark_session(app_name='SyntheticIdentityGraphWeaver'):
    """
    SparkSession yang dikonfigurasi optimal untuk fraud detection.
    """
    spark = SparkSession.builder \
        .appName(app_name) \
        .config('spark.sql.shuffle.partitions', '200') \
        .config('spark.driver.memory', '4g') \
        .config('spark.executor.memory', '4g') \
        .config('spark.sql.adaptive.enabled', 'true') \
        .config('spark.sql.adaptive.coalescePartitions.enabled', 'true') \
        .config('spark.sql.legacy.timeParserPolicy', 'LEGACY') \
        .getOrCreate()

    spark.sparkContext.setLogLevel('WARN')
    return spark


def demo_pyspark_optimizations(spark, df):
    """
    Demo teknik optimasi PySpark dari Section 11.1.
    """

    print('=' * 60)
    print('11.1 PYSPARK OPTIMIZATIONS DEMO')
    print('=' * 60)

    # ── OPTIMASI 1: PARTITIONING ──────────────────────────────
    print('\n[OPT 1] Partitioning by month...')
    # Rule of thumb: 128MB per partition
    # Partition by month untuk data locality
    df_partitioned = df.repartition(200, 'month')
    print(f'  Partitions: {df_partitioned.rdd.getNumPartitions()}')

    # ── OPTIMASI 2: CACHING ───────────────────────────────────
    print('\n[OPT 2] Caching DataFrame...')
    df_cached = df_partitioned.cache()
    count = df_cached.count()  # Force materialization
    print(f'  Cached {count:,} rows')

    # ── OPTIMASI 3: BROADCAST JOIN ───────────────────────────
    print('\n[OPT 3] Broadcast Join untuk lookup table kecil...')
    from pyspark.sql.functions import broadcast

    # Contoh: lookup table employment status
    employment_lookup = spark.createDataFrame([
        ('CA', 'Employed Full-Time'),
        ('CB', 'Employed Part-Time'),
        ('CC', 'Self-Employed'),
        ('CD', 'Unemployed'),
        ('CE', 'Retired'),
        ('CF', 'Student'),
    ], ['employment_status', 'employment_label'])

    # BAIK: broadcast untuk table kecil
    df_joined = df_cached.join(
        broadcast(employment_lookup),
        'employment_status',
        'left'
    )
    print(f'  Joined rows: {df_joined.count():,}')

    # ── OPTIMASI 4: FILTER PUSHDOWN ──────────────────────────
    print('\n[OPT 4] Filter Pushdown...')

    # BURUK: filter setelah join
    # bad = df.join(other, 'id').filter(F.col('fraud_bool') == 1)

    # BAIK: filter sebelum join
    df_fraud_only = df_cached.filter(F.col('fraud_bool') == 1)
    print(f'  Fraud records: {df_fraud_only.count():,}')

    # ── OPTIMASI 5: EXPLAIN EXECUTION PLAN ───────────────────
    print('\n[OPT 5] Execution Plan (explain):')
    df_fraud_only.explain(mode='simple')

    # ── OPTIMASI 6: COALESCE SEBELUM WRITE ───────────────────
    print('\n[OPT 6] Coalesce sebelum write ke CSV...')
    # coalesce(1) = tulis ke 1 file (efisien untuk ukuran kecil)
    # coalesce(N) = tulis ke N file (untuk big data)
    print('  Menggunakan coalesce(1) untuk dataset < 1GB')
    print('  Menggunakan coalesce(10+) untuk dataset > 1GB')

    print('\nPySpark Optimizations demo selesai!')
    return df_cached


if __name__ == '__main__':
    from pyspark.sql import types as T
    import pandas as pd
    import os

    DATA_DIR = '/Users/christbastianwaruwu/fraud_graph_env/data/raw'

    spark = create_spark_session()

    # Load sample data
    pdf = pd.read_csv(
        os.path.join(DATA_DIR, 'Base.csv'),
        sep=',',
        encoding='utf-8-sig',
        nrows=5000
    )
    df = spark.createDataFrame(pdf)

    demo_pyspark_optimizations(spark, df)
    spark.stop()