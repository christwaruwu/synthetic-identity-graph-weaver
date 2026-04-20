import sys
import os
import glob
import pandas as pd

sys.path.insert(0, '/Users/christbastianwaruwu/fraud_graph_env')
from src.config.neo4j_config import Neo4jConnection

BASE_DIR = '/Users/christbastianwaruwu/fraud_graph_env/data/graph_export'

def get_csv(folder):
    """Otomatis ambil file CSV dari folder."""
    files = glob.glob(f'{BASE_DIR}/{folder}/*.csv')
    return files[0] if files else None

# ── IMPORT NODES ──────────────────────────────────────────────────

def import_accounts(batch_size=1000, limit=100000):
    csv_path = get_csv('nodes_accounts')
    df = pd.read_csv(csv_path, nrows=limit)
    total = len(df)
    print(f'Importing {total:,} Account nodes...')

    query = """
    UNWIND $batch AS row
    MERGE (a:Account {account_id: row.account_id})
    SET a.fraud_bool = CASE row.fraud_bool
                       WHEN '' THEN null
                       ELSE toInteger(row.fraud_bool) END,
        a.income = toFloat(row.income),
        a.customer_age = toInteger(row.customer_age),
        a.credit_risk_score = toInteger(row.credit_risk_score),
        a.rule_based_fraud_score = toFloat(row.rule_based_fraud_score),
        a.employment_status = row.employment_status,
        a.housing_status = row.housing_status,
        a.data_source = row.data_source
    """
    with Neo4jConnection() as conn:
        for i in range(0, total, batch_size):
            batch = df.iloc[i:i+batch_size].fillna('').to_dict('records')
            conn.query(query, {'batch': batch})
            print(f'  Account: {min(i+batch_size, total):,}/{total:,}')
    print('Account nodes done!')

def import_device_nodes(batch_size=1000):
    csv_path = get_csv('nodes_devices')
    df = pd.read_csv(csv_path)
    total = len(df)
    print(f'Importing {total:,} DeviceCluster nodes...')

    query = """
    UNWIND $batch AS row
    MERGE (d:DeviceCluster {device_id: row.device_id})
    SET d.device_os = row.device_os,
        d.device_distinct_emails_8w = toInteger(row.device_distinct_emails_8w),
        d.device_fraud_count = toInteger(row.device_fraud_count),
        d.is_device_shared = toInteger(row.is_device_shared)
    """
    with Neo4jConnection() as conn:
        for i in range(0, total, batch_size):
            batch = df.iloc[i:i+batch_size].fillna('').to_dict('records')
            conn.query(query, {'batch': batch})
    print('DeviceCluster nodes done!')

def import_birthdate_nodes(batch_size=1000):
    csv_path = get_csv('nodes_birthdates')
    df = pd.read_csv(csv_path)
    total = len(df)
    print(f'Importing {total:,} BirthDateCluster nodes...')

    query = """
    UNWIND $batch AS row
    MERGE (b:BirthDateCluster {dob_id: row.dob_id})
    SET b.date_of_birth_distinct_emails_4w = toInteger(row.date_of_birth_distinct_emails_4w),
        b.is_dob_shared = toInteger(row.is_dob_shared)
    """
    with Neo4jConnection() as conn:
        for i in range(0, total, batch_size):
            batch = df.iloc[i:i+batch_size].fillna('').to_dict('records')
            conn.query(query, {'batch': batch})
    print('BirthDateCluster nodes done!')

def import_email_nodes(batch_size=1000):
    csv_path = get_csv('nodes_emails')
    df = pd.read_csv(csv_path)
    total = len(df)
    print(f'Importing {total:,} EmailType nodes...')

    query = """
    UNWIND $batch AS row
    MERGE (e:EmailType {email_id: row.email_id})
    SET e.email_is_free = toInteger(row.email_is_free),
        e.email_risk = toInteger(row.email_risk),
        e.name_email_similarity = toFloat(row.name_email_similarity)
    """
    with Neo4jConnection() as conn:
        for i in range(0, total, batch_size):
            batch = df.iloc[i:i+batch_size].fillna('').to_dict('records')
            conn.query(query, {'batch': batch})
            print(f'  EmailType: {min(i+batch_size, total):,}/{total:,}')
    print('EmailType nodes done!')

def import_zip_nodes(batch_size=1000):
    csv_path = get_csv('nodes_zips')
    df = pd.read_csv(csv_path)
    total = len(df)
    print(f'Importing {total:,} ZipCluster nodes...')

    query = """
    UNWIND $batch AS row
    MERGE (z:ZipCluster {zip_id: row.zip_id})
    SET z.zip_count_4w = toInteger(row.zip_count_4w)
    """
    with Neo4jConnection() as conn:
        for i in range(0, total, batch_size):
            batch = df.iloc[i:i+batch_size].fillna('').to_dict('records')
            conn.query(query, {'batch': batch})
    print('ZipCluster nodes done!')

# ── IMPORT EDGES ──────────────────────────────────────────────────

def import_device_edges(batch_size=1000):
    csv_path = get_csv('edges_uses_device')
    df = pd.read_csv(csv_path)
    total = len(df)
    print(f'Importing {total:,} USES_DEVICE edges...')

    query = """
    UNWIND $batch AS row
    MATCH (a:Account {account_id: row.start_id})
    MATCH (d:DeviceCluster {device_id: row.end_id})
    MERGE (a)-[r:USES_DEVICE]->(d)
    SET r.session_length = toFloat(row.session_length_in_minutes),
        r.keep_alive = toInteger(row.keep_alive_session),
        r.source = row.source
    """
    with Neo4jConnection() as conn:
        for i in range(0, total, batch_size):
            batch = df.iloc[i:i+batch_size].fillna('').to_dict('records')
            conn.query(query, {'batch': batch})
            print(f'  USES_DEVICE: {min(i+batch_size, total):,}/{total:,}')
    print('USES_DEVICE edges done!')

def import_birthdate_edges(batch_size=1000):
    csv_path = get_csv('edges_shares_birthdate')
    df = pd.read_csv(csv_path)
    total = len(df)
    print(f'Importing {total:,} SHARES_BIRTHDATE edges...')

    query = """
    UNWIND $batch AS row
    MATCH (a:Account {account_id: row.start_id})
    MATCH (b:BirthDateCluster {dob_id: row.end_id})
    MERGE (a)-[r:SHARES_BIRTHDATE]->(b)
    SET r.is_dob_shared = toInteger(row.is_dob_shared)
    """
    with Neo4jConnection() as conn:
        for i in range(0, total, batch_size):
            batch = df.iloc[i:i+batch_size].fillna('').to_dict('records')
            conn.query(query, {'batch': batch})
            print(f'  SHARES_BIRTHDATE: {min(i+batch_size, total):,}/{total:,}')
    print('SHARES_BIRTHDATE edges done!')

def import_email_edges(batch_size=1000):
    csv_path = get_csv('edges_uses_email')
    df = pd.read_csv(csv_path)
    total = len(df)
    print(f'Importing {total:,} USES_EMAIL_TYPE edges...')

    query = """
    UNWIND $batch AS row
    MATCH (a:Account {account_id: row.start_id})
    MATCH (e:EmailType {email_id: row.end_id})
    MERGE (a)-[r:USES_EMAIL_TYPE]->(e)
    SET r.email_risk = toInteger(row.email_risk),
        r.name_email_similarity = toFloat(row.name_email_similarity)
    """
    with Neo4jConnection() as conn:
        for i in range(0, total, batch_size):
            batch = df.iloc[i:i+batch_size].fillna('').to_dict('records')
            conn.query(query, {'batch': batch})
            print(f'  USES_EMAIL_TYPE: {min(i+batch_size, total):,}/{total:,}')
    print('USES_EMAIL_TYPE edges done!')

def import_zip_edges(batch_size=1000):
    csv_path = get_csv('edges_operates_in_zip')
    df = pd.read_csv(csv_path)
    total = len(df)
    print(f'Importing {total:,} OPERATES_IN_ZIP edges...')

    query = """
    UNWIND $batch AS row
    MATCH (a:Account {account_id: row.start_id})
    MATCH (z:ZipCluster {zip_id: row.end_id})
    MERGE (a)-[r:OPERATES_IN_ZIP]->(z)
    SET r.zip_count_4w = toInteger(row.zip_count_4w)
    """
    with Neo4jConnection() as conn:
        for i in range(0, total, batch_size):
            batch = df.iloc[i:i+batch_size].fillna('').to_dict('records')
            conn.query(query, {'batch': batch})
            print(f'  OPERATES_IN_ZIP: {min(i+batch_size, total):,}/{total:,}')
    print('OPERATES_IN_ZIP edges done!')

# ── MAIN ──────────────────────────────────────────────────────────

if __name__ == '__main__':
    print('=== MULAI IMPORT KE NEO4J ===\n')

    print('--- NODES ---')
    import_accounts(limit=100000)
    import_device_nodes()
    import_birthdate_nodes()
    import_email_nodes()
    import_zip_nodes()

    print('\n--- EDGES ---')
    import_device_edges()
    import_birthdate_edges()
    import_email_edges()
    import_zip_edges()

    print('\n=== IMPORT SELESAI! ===')