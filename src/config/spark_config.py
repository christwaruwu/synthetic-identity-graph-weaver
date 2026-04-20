from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import os

def create_spark_session(app_name='SyntheticIdentityGraphWeaver'):
    """
    Membuat SparkSession yang dikonfigurasi untuk project fraud detection.

    Spark Session adalah pintu masuk ke semua fungsionalitas Spark.
    Gunakan getOrCreate() agar tidak membuat session duplikat.
    """
    spark = SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.shuffle.partitions", "200") \
        .config("spark.driver.memory", "4g") \
        .config("spark.executor.memory", "4g") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
        .getOrCreate()
    
    #Set log level agar tidak selalu verbose
    spark.sparkContext.setLogLevel("WARN")

    return spark

if __name__ == '__main__':
    spark = create_spark_session()
    print(f"Spark version: {spark.version}")
    print("SparkSession berhasil dibuat!")