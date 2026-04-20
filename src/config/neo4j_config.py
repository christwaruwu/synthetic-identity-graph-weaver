from neo4j import GraphDatabase
from dotenv import load_dotenv
import os

load_dotenv('/Users/christbastianwaruwu/fraud_graph_env/.env')

class Neo4jConnection:

    def __init__(self):
        uri  = os.getenv('NEO4J_URI')
        user = os.getenv('NEO4J_USER')
        pwd  = os.getenv('NEO4J_PASSWORD')

        self._driver = GraphDatabase.driver(uri, auth=(user, pwd))

    def close(self):
        if self._driver is not None:
            self._driver.close()

    def query(self, query: str, parameters: dict = None):
        with self._driver.session() as session:
            result = session.run(query, parameters or {})
            return [record.data() for record in result]

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()


if __name__ == '__main__':
    with Neo4jConnection() as conn:
        result = conn.query('RETURN 1 AS test')
        print('Connection successful:', result)