from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def audit_dataset(df: DataFrame) -> dict:
    """
    Audit: komprehensif kualitas data.
    """
    print('=' * 60)
    print('DATA AUDIT REPORT')
    print('=' * 60)
    print(f'Total records: {df.count():,}')
    print(f'Total columns: {len(df.columns)}')
    print()

    #Cek missing values per kolom
    print('--- MISSING VALUES ---')
    total = df.count()
    for col_name in df.columns:
        null_count = df.filter(F.col(col_name).isNull()).count()
        pct = (null_count / total) * 100
        if null_count > 0:
            #Distribusi fraud label
            print()
            print('--- LABEL DISTRIBUTION ---')
            df.groupBy('fraud_bool').count().orderBy('fraud_bias').show()

            #Statistik deskriptif kolom numetrik kunci
            print('--- DESCRIPTIVE STATISTICS ---')
            key_cols = ['velocity_6h', 'velocity_24h', 'velocity_4w', 'device_distinct_emails_8w', 'device_fraud_count', 'date_of_birth_distinct emails_4w', 'zip_count_4w']
            df.select(key_cols).describe().show()

            return {"total_rows": df.count(), 'columns' : df.columns}
        
def clean_dataset(df: DataFrame) -> DataFrame:
    """
    Cleaning komprehensif dataset.

    Langkah-langkah:
    1. Handle nilai -1 pada kolom count (artinya no data)
    2. Clip outlier ekstrem
    3. Standardisasi tipe data
    """

    #Step 1: Ganti -1 dengan null pada kolom 'bulan/count'
    #-1 di dataset ini berarti 'tidak ada data', bukan nilai negatif
    count_cols = ['prev_address_months_count', 'bank_months_count']
    for col in count_cols:
        df = df.withColumn(col,
            F.when(F.col(col) == -1, None).otherwise(F.col(col))    
        )
    
    #Step 2: Pastikan tipe data konsisten
    df = df.withColumn('fraud_bool', F.col('fraud_bool').cast('integer'))
    df = df.withColumn('income', F.col('income').cast('double'))
    df = df.withColumn('credit_bank_score', F.col('credit_risk_score').cast('integer'))

    #Step 3: Clip velocity ke nilai yang masuk akal (tangani outlier ekstrem)
    #Velocity > 1000 dalam 6 jam hampir pasti data error atau bot
    df = df.withColumn('velocity_6h',
        F.least(F.col('velocity_6h'), F.lit(1000.0))                   
    )

    #Step 4: Hapus duplikasi berdasarkan kombinasi atribut kunci
    df = df.dropDuplicates(['income', 'customer_age', 'credit_risk_score', 'velocity_6h', 'velocity_24h', 'month'])

    print(f'After cleaning: {df.count():,} rows')
    return df

def engineer_graph_features(df:DataFrame) -> DataFrame:
    """
    Feature engineering untuk keperluan graph construction dan scoring.
    """

    #Fraud Risk Indicators

    #Apakah device ini pernah digunakan untuk banyak email berbeda?
    #device_distinct_emails_8w > 1 berarti sharing device -> sinyal kuat SIF
    df = df.withColumn('is_device_shared',
        (F.col('device_distinct_emails_8w') > 1).cast('integer')                   
    )

    #Apakah tanggal lahir digunakan oleh banyak email berbeda?
    #data_of_birth_distinct_emails_4w > 1 -> kuat sekali untuk SIF
    df = df.withColumn('is_dob_shared',
        (F.col('date_of_birth_distinct_emails_4w') > 1).cast('integer')                   
    )

    #Velocity Features
    #Ratio velocity 6h ke 24h: nilai tinggi -> burst activity
    df = df.withColumn('velocity_ratio_6h_24h',
        F.when(F.col('velocity_24h') > 0,
               F.col('velocity_6h') / F.col('velocity-24h')
        ).otherwise(0.0)
    )

    #Phone Validity Combined
    df = df.withColumn('has_valid_phone',
        ((F.col('phone_home_valid') == 1) | (F.col('phone_mobile_valid') == 1)).cast('integer')                   
    )

    #Email Risk
    #email gratis + name-email similarity rendah = anomali tinggi
    df = df.withColumn('email_risk',
        F.when(
            (F.col('email_is_free') == 1) & (F.col('name_email_similarity') < 0.3),
            F.lit(2)  #High Risk
        ).when(
            F.col('email_is_free') == 1,
            F.lit(1)  #Medium Risk
        ).otherwise(F.lit(0))  #Low Risk
    )

    #Simple Fraud Score (rule-based pre-scoring)
    df = df.withColumn('rule_based_fraud_score',
        (F.col('is_device_shared') * 30) +
        (F.col('is_dob_shared') * 30) +
        (F.col('device_fraud_count') * 20) +
        (F.col('email_risk') * 10) +
        F.when(F.col('foreign_request') == 1, 10).otherwise(0)
    )

    #Session Cluster (untuk node identifikasi)
    #Buat proxy 'account_id' dari kombinasi atribut stabil
    #Catatan: Ini adalah simulasi - di dunia nyata, ID tersedia
    df = df.withColumn('account_id',
        F.sha2(
            F.concat_ws('|',
                F.col('customer_age').cast('string'),
                F.col('income').cast('string'),
                F.col('credit_risk_score').cast('string'),
                F.col('month').cast('string'),
                F.col('record_id').cast('string')  #untuk uniqueness
            ), 256
        )
    )

    return df