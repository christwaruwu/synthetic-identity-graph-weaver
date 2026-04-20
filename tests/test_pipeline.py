import sys
sys.path.insert(0, '/Users/christbastianwaruwu/fraud_graph_env')

import pytest
import pandas as pd
from src.config.neo4j_config import Neo4jConnection


class TestNeo4jConnection:
    """Test koneksi ke Neo4j."""

    def test_connection_successful(self):
        """Test bahwa koneksi Neo4j berhasil."""
        with Neo4jConnection() as conn:
            result = conn.query('RETURN 1 AS test')
            assert result[0]['test'] == 1

    def test_account_nodes_exist(self):
        """Test bahwa Account nodes sudah ada di database."""
        with Neo4jConnection() as conn:
            result = conn.query("""
                MATCH (a:Account)
                RETURN count(a) AS total
            """)
            total = result[0]['total']
            assert total > 0, f'Expected > 0 accounts, got {total}'
            print(f'\n  Account nodes: {total:,}')

    def test_node_labels_exist(self):
        """Test semua node labels ada."""
        expected_labels = [
            'Account', 'DeviceCluster', 'BirthDateCluster',
            'EmailType', 'ZipCluster'
        ]
        with Neo4jConnection() as conn:
            result = conn.query("""
                MATCH (n)
                RETURN DISTINCT labels(n)[0] AS label
            """)
            actual_labels = [r['label'] for r in result]
            for label in expected_labels:
                assert label in actual_labels, \
                    f'Label {label} not found in graph'
            print(f'\n  Labels found: {actual_labels}')

    def test_relationships_exist(self):
        """Test semua relationship types ada."""
        expected_rels = [
            'USES_DEVICE', 'SHARES_BIRTHDATE',
            'USES_EMAIL_TYPE', 'OPERATES_IN_ZIP'
        ]
        with Neo4jConnection() as conn:
            result = conn.query("""
                MATCH ()-[r]->()
                RETURN DISTINCT type(r) AS rel_type
            """)
            actual_rels = [r['rel_type'] for r in result]
            for rel in expected_rels:
                assert rel in actual_rels, \
                    f'Relationship {rel} not found in graph'
            print(f'\n  Relationships found: {actual_rels}')

    def test_fraud_bool_not_null(self):
        """Test bahwa fraud_bool tidak semua null."""
        with Neo4jConnection() as conn:
            result = conn.query("""
                MATCH (a:Account)
                WHERE a.fraud_bool IS NOT NULL
                RETURN count(a) AS total
            """)
            total = result[0]['total']
            assert total > 0, \
                f'Expected fraud_bool to be non-null, got {total}'
            print(f'\n  Non-null fraud_bool: {total:,}')

    def test_fraud_distribution(self):
        """Test distribusi fraud label masuk akal."""
        with Neo4jConnection() as conn:
            result = conn.query("""
                MATCH (a:Account)
                WHERE a.fraud_bool IS NOT NULL
                RETURN a.fraud_bool AS label, count(a) AS total
                ORDER BY label
            """)
            distribution = {r['label']: r['total'] for r in result}
            print(f'\n  Fraud distribution: {distribution}')

            # Fraud rate harus antara 1% - 30%
            if 0 in distribution and 1 in distribution:
                total = distribution[0] + distribution[1]
                fraud_rate = distribution[1] / total
                assert 0.01 <= fraud_rate <= 0.30, \
                    f'Fraud rate {fraud_rate:.2%} outside expected range'
                print(f'  Fraud rate: {fraud_rate:.2%}')

    def test_graph_fraud_score_computed(self):
        """Test bahwa graph_fraud_score sudah dihitung."""
        with Neo4jConnection() as conn:
            result = conn.query("""
                MATCH (a:Account)
                WHERE a.graph_fraud_score IS NOT NULL
                RETURN count(a) AS total,
                       avg(a.graph_fraud_score) AS avg_score,
                       max(a.graph_fraud_score) AS max_score
            """)
            total = result[0]['total']
            assert total > 0, 'graph_fraud_score belum dihitung'
            print(f'\n  Accounts with score: {total:,}')
            print(f'  Avg score: {result[0]["avg_score"]:.2f}')
            print(f'  Max score: {result[0]["max_score"]:.2f}')


class TestDataLoading:
    """Test loading dan preprocessing data."""

    def test_csv_readable(self):
        """Test semua file CSV bisa dibaca."""
        import os
        data_dir = '/Users/christbastianwaruwu/fraud_graph_env/data/raw'
        files = [
            'Base.csv', 'Variant_I.csv', 'Variant_II.csv',
            'Variant_III.csv', 'Variant_IV.csv', 'Variant_V.csv'
        ]
        for filename in files:
            filepath = os.path.join(data_dir, filename)
            assert os.path.exists(filepath), \
                f'File not found: {filepath}'
            pdf = pd.read_csv(
                filepath, sep=',',
                encoding='utf-8-sig', nrows=5
            )
            assert len(pdf) > 0, f'File empty: {filename}'
            assert 'fraud_bool' in pdf.columns, \
                f'fraud_bool not in {filename}'
            print(f'\n  {filename}: OK ({len(pdf.columns)} cols)')

    def test_fraud_bool_values(self):
        """Test nilai fraud_bool hanya 0 atau 1."""
        data_dir = '/Users/christbastianwaruwu/fraud_graph_env/data/raw'
        pdf = pd.read_csv(
            f'{data_dir}/Base.csv',
            sep=',', encoding='utf-8-sig', nrows=1000
        )
        unique_values = pdf['fraud_bool'].dropna().unique().tolist()
        for val in unique_values:
            assert val in [0, 1], \
                f'Unexpected fraud_bool value: {val}'
        print(f'\n  fraud_bool unique values: {unique_values}')


if __name__ == '__main__':
    pytest.main([__file__, '-v', '--tb=short'])