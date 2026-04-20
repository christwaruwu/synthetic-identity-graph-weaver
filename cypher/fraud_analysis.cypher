// SECTION 9: FRAUD ANALYSIS QUERIES

// Pattern 1: Shared BirthDate Clusters (Kunci SIF)
MATCH (a:Account)-[:SHARES_BIRTHDATE]->(b:BirthDateCluster)
WHERE b.is_dob_shared = 1
WITH b, collect(a) AS accounts, count(a) AS account_count
WHERE account_count > 100
RETURN b.date_of_birth_distinct_emails_4w AS dob_emails,
       account_count,
       size([acc IN accounts WHERE acc.fraud_bool = 1]) AS frauds,
       round(
         toFloat(
           size([acc IN accounts WHERE acc.fraud_bool = 1])
         ) / account_count * 100, 2
       ) AS fraud_rate_pct
ORDER BY frauds DESC
LIMIT 10;

// Pattern 2: Device Risk Analysis
MATCH (a:Account)-[:USES_DEVICE]->(d:DeviceCluster)
WITH d,
     count(a) AS account_count,
     sum(a.fraud_bool) AS fraud_count,
     avg(a.graph_fraud_score) AS avg_score
RETURN d.device_os AS device_os,
       d.is_device_shared AS is_shared,
       account_count,
       fraud_count,
       round(toFloat(fraud_count)/account_count*100, 2)
         AS fraud_rate_pct,
       round(avg_score, 2) AS avg_graph_score
ORDER BY fraud_rate_pct DESC;

// Pattern 3: Top 20 Highest Risk Accounts
MATCH (a:Account)
WHERE a.graph_fraud_score IS NOT NULL
RETURN a.account_id AS account_id,
       a.fraud_bool AS actual_fraud,
       a.rule_based_fraud_score AS rule_score,
       a.graph_fraud_score AS graph_score,
       a.employment_status AS employment,
       a.louvain_community AS community
ORDER BY a.graph_fraud_score DESC
LIMIT 20;

// Pattern 4: Community Fraud Summary
MATCH (a:Account)
WHERE a.louvain_community IS NOT NULL
WITH a.louvain_community AS community,
     count(a) AS size,
     sum(a.fraud_bool) AS frauds,
     avg(a.graph_fraud_score) AS avg_score
WHERE size >= 10
RETURN community,
       size,
       frauds,
       round(toFloat(frauds)/size*100, 2) AS fraud_rate_pct,
       round(avg_score, 2) AS avg_graph_score
ORDER BY fraud_rate_pct DESC
LIMIT 20;