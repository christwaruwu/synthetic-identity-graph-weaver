from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T
import os

def load_all_variants(spark: SparkSession, data_dir: str) -> DataFrame:
    """
    Load semua file CSV (Base + 5 Variant) dan gabungkan.

    Strategi:
    - Load satu per satu untuk handling kolom berbeda (Variant III & V punya x1, x2)
    - Tambah kolom identifier untuk tracking origin file
    - Union dengan koalesce untuk handle schema mismatch
    """
    files = {
        'Base' : os.path.join(data_dir, 'Base.csv'),
        'Variant I' : os.path.join(data_dir, 'Variant_I.csv'),
        'Variant II' : os.path.join(data_dir, "Variant_II.csv"),
        'Variant III' : os.path.join(data_dir, 'Variant_III.csv'),
        'Variant IV' : os.path.join(data_dir, 'Variant_IV.csv'),
        'Variant V' : os.path.join(data_dir, 'Variant_V.csv'),
    }

    dfs = []
    for source_name, filepath in files.items():
        df = spark.read \
            .option('header', 'true') \
            .option('inferSchema', 'true') \
            .option('sep', ';') \
            .option('encoding', 'UTF-8-BOM') \
            .csv(filepath)
        
        #Tambah kolom origin untuk traceability
        df = df.withColumn('data_source', F.lit(source_name))

        #Tambah kolom x1, x2 jika tidak ada (set ke null)
        if 'x1' not in df.columns:
            df = df.withColumn('x1', F.lit(None).cast(T.DoubleType()))
        if 'x2' not in df.columns:
            df = df.withColumn('x2', F.lit(None).cast(T.DoubleType()))
        
        #Tambah row ID unik
        df = df.withColumn('record_id', F.monotonically_increasing_id())
        dfs.append(df)
        print(f'Loaded {source_name} : {df.count()} rows, {len(df.columns)} cols')

    #Union semua DataFrame
    combined_df = dfs[0]
    for df in dfs[1:]:
        combined_df = combined_df.unionByName(df, allowMissingColumns=True)
    
    return combined_df