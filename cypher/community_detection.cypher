// SECTION 8: COMMUNITY DETECTION - LOUVAIN

// Step 1: Buat SIMILAR_PROFILE relationships
MATCH (a:Account)
WHERE a.employment_status IS NOT NULL
WITH a.employment_status AS status, collect(a) AS accounts
WHERE size(accounts) > 1
UNWIND range(0, size(accounts)-2) AS i
WITH accounts[i] AS a1, accounts[i+1] AS a2
MERGE (a1)-[:SIMILAR_PROFILE]->(a2);

// Step 2: Drop projection lama jika ada
CALL gds.graph.drop('fraudGraph', false);

// Step 3: Buat graph projection
CALL gds.graph.project(
  'fraudGraph',
  ['Account'],
  {
    SIMILAR_PROFILE: { orientation: 'UNDIRECTED' }
  },
  {
    nodeProperties: ['rule_based_fraud_score', 'fraud_bool']
  }
)
YIELD graphName, nodeCount, relationshipCount;

// Step 4: Jalankan Louvain
CALL gds.louvain.write(
  'fraudGraph',
  {
    writeProperty: 'louvain_community',
    maxIterations: 10,
    maxLevels: 10,
    tolerance: 0.0001
  }
)
YIELD communityCount, modularity;

// Step 5: Lihat hasil komunitas
MATCH (a:Account)
WITH a.louvain_community AS community,
     count(a) AS size,
     sum(a.fraud_bool) AS frauds
WHERE size > 100
RETURN community,
       size,
       frauds,
       round(toFloat(frauds)/size*100, 2) AS fraud_rate_pct
ORDER BY fraud_rate_pct DESC
LIMIT 20;