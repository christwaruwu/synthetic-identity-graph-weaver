# 🔍 Synthetic Identity Graph Weaver
### Fraud Detection using Graph Analytics | PySpark + Neo4j + GDS

[![Python](https://img.shields.io/badge/Python-3.13-blue.svg)](https://python.org)
[![PySpark](https://img.shields.io/badge/PySpark-3.5.0-orange.svg)](https://spark.apache.org)
[![Neo4j](https://img.shields.io/badge/Neo4j-2026.03-green.svg)](https://neo4j.com)
[![GDS](https://img.shields.io/badge/GDS-2026.03-purple.svg)](https://neo4j.com/docs/graph-data-science)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

---

## 🎯 Project Overview

An **end-to-end fraud detection pipeline** that leverages **Graph Analytics**
to identify **Synthetic Identity Fraud (SIF)** rings in financial credit
applications.

Unlike traditional ML approaches that analyze accounts in isolation, this
system constructs a **multi-layered identity graph** connecting accounts
through shared attributes (device OS, email types, birth date clusters,
zip patterns), then applies **Louvain community detection** to surface
fraud rings invisible to tabular models.

> **Key Insight:** Synthetic Identity Fraud accounts look completely normal
> when analyzed individually. Only by examining the **network of relationships**
> between accounts does the fraud pattern emerge.

---

## 📊 Dataset

| File | Rows | Columns | Description |
|------|------|---------|-------------|
| Base.csv | 1,000,000 | 32 | Baseline dataset |
| Variant_I.csv | 1,000,000 | 32 | Distribution variant 1 |
| Variant_II.csv | 1,000,000 | 32 | Distribution variant 2 |
| Variant_III.csv | 1,000,000 | 34 | +2 latent features (x1, x2) |
| Variant_IV.csv | 1,000,000 | 32 | Distribution variant 4 |
| Variant_V.csv | 1,000,000 | 34 | +2 latent features (x1, x2) |

**Total: 6,000,000 records | 32-34 behavioral features per record**

Key features include velocity signals, device fingerprints,
PII proxies, and credit risk attributes.

---

## 🏗️ Architecture

```
Raw CSVs (6 files)
      │
      ▼
┌─────────────────────┐
│   PySpark ETL       │  ← Load, Clean, Feature Engineering
│   (data_loader.py)  │
└────────┬────────────┘
         │
         ▼
┌─────────────────────┐
│  Graph Export       │  ← Nodes + Edges → CSV
│  (graph_builder.py) │
└────────┬────────────┘
         │
         ▼
┌─────────────────────┐
│   Neo4j Import      │  ← 5 Node Types + 4 Edge Types
│  (neo4j_importer.py)│
└────────┬────────────┘
         │
         ▼
┌─────────────────────┐
│  GDS Algorithms     │  ← Louvain Community Detection
│  (Neo4j Browser)    │
└────────┬────────────┘
         │
         ▼
┌─────────────────────┐
│  Fraud Analysis     │  ← Scoring + Visualization
│  (fraud_scorer.py)  │
└─────────────────────┘
```

---

## 🔑 Graph Schema

### Node Types
| Label | Count | Description |
|-------|-------|-------------|
| Account | 100,000 | Credit application records |
| DeviceCluster | 33 | Device OS fingerprints |
| BirthDateCluster | 39 | Shared birth date signals |
| EmailType | 86,490 | Email risk profiles |
| ZipCluster | 5,984 | Geographic ZIP patterns |

### Relationship Types
| Type | Count | Description |
|------|-------|-------------|
| USES_DEVICE | 102,000 | Account → DeviceCluster |
| SHARES_BIRTHDATE | 102,000 | Account → BirthDateCluster |
| USES_EMAIL_TYPE | 102,000 | Account → EmailType |
| OPERATES_IN_ZIP | 102,000 | Account → ZipCluster |
| SIMILAR_PROFILE | 99,993 | Account ↔ Account |

---

## 🚨 Key Findings

### Community Detection Results
- **357 communities** detected via Louvain algorithm
- **Modularity: 0.9993** (near-perfect community separation)
- **Top fraud community (ID: 65505):** 320 members, fraud rate **4.38%**

### Fraud Pattern Analysis
| Pattern | Signal | Finding |
|---------|--------|---------|
| Shared BirthDate | dob_emails=2 | 4,552 accounts, 137 frauds |
| Device Sharing | is_device_shared=1 | 33 device clusters identified |
| High Velocity | velocity_6h > 100 | Burst activity detected |

### Graph vs Rule-Based Scoring
```
Rule-based score alone: misses accounts with score < 30
Graph-enriched score  : adds +25 per risky device
                        adds +35 per shared birthdate
Result: More comprehensive fraud signal
```

---

## 🛠️ Tech Stack

| Component | Technology | Version |
|-----------|-----------|---------|
| Distributed Processing | Apache Spark (PySpark) | 3.5.0 |
| Graph Database | Neo4j Desktop | 2026.03 |
| Graph Algorithms | Neo4j GDS (Louvain) | 2026.03 |
| Graph Batch Tools | APOC | 2026.03 |
| Data Processing | Pandas | 2.x |
| Visualization | NetworkX + Matplotlib | 3.x |
| Language | Python | 3.13 |

---

## 📁 Project Structure

```
synthetic-identity-graph-weaver/
│
├── 📁 data/
│   ├── raw/                    # Raw CSV files (not in Git)
│   ├── processed/              # Cleaned data
│   └── graph_export/           # CSV for Neo4j import
│
├── 📁 src/
│   ├── config/
│   │   ├── spark_config.py     # Spark session + optimizations
│   │   └── neo4j_config.py     # Neo4j connection wrapper
│   ├── preprocessing/
│   │   ├── data_loader.py      # Load 6 CSV variants
│   │   ├── data_cleaner.py     # Cleaning + audit
│   │   └── feature_engineer.py # Feature engineering
│   ├── graph/
│   │   ├── graph_builder.py    # Export nodes + edges
│   │   ├── neo4j_importer.py   # Import to Neo4j
│   │   └── verify_graph.py     # Verification queries
│   ├── analysis/
│   │   ├── fraud_scorer.py     # Graph fraud scoring
│   │   └── visualizer.py       # NetworkX visualization
│   └── pipeline/
│       └── main_pipeline.py    # End-to-end orchestration
│
├── 📁 cypher/
│   ├── 01_create_indexes.cypher
│   ├── 02_community_detection.cypher
│   ├── 03_fraud_analysis.cypher
│   └── 04_optimization.cypher
│
├── 📁 notebooks/
│   ├── 01_data_audit.ipynb
│   ├── 02_eda.ipynb
│   ├── 03_preprocessing.ipynb
│   ├── 04_graph_modeling.ipynb
│   ├── 05_community_detection.ipynb
│   └── 06_fraud_analysis.ipynb
│
├── 📁 docs/
│   ├── community_65505_fraud_graph.png
│   ├── birthdate_cluster_fraud_network.png
│   └── architecture_diagram.png
│
├── 📁 tests/
│   └── test_pipeline.py
│
├── .env.example
├── .gitignore
├── Makefile
├── requirements.txt
└── README.md
```

---

## 🚀 Quick Start

### Prerequisites
- Python 3.10+
- Java JDK 11
- Neo4j Desktop 2026.x

### Installation

```bash
# 1. Clone repository
git clone https://github.com/YOUR_USERNAME/synthetic-identity-graph-weaver
cd synthetic-identity-graph-weaver

# 2. Create virtual environment
python -m venv fraud_graph_env
source fraud_graph_env/bin/activate  # Mac/Linux
# fraud_graph_env\Scripts\activate   # Windows

# 3. Install dependencies
pip install -r requirements.txt

# 4. Setup environment variables
cp .env.example .env
# Edit .env with your Neo4j credentials

# 5. Start Neo4j Desktop instance
# Open Neo4j Desktop → Start 'fraud-graph-db'

# 6. Run pipeline
python src/pipeline/main_pipeline.py
```

---

## ⚙️ Configuration

Copy `.env.example` to `.env` and fill in your credentials:

```env
NEO4J_URI=bolt://127.0.0.1:7687
NEO4J_USER=neo4j
NEO4J_PASSWORD=your_password_here
```

---

## 📈 Pipeline Performance

| Step | Operation | Duration |
|------|-----------|----------|
| Step 1 | Spark session init | ~2s |
| Step 2 | Load 102,000 records | ~8s |
| Step 3 | Feature engineering | ~1s |
| Step 4 | Export 9 CSV files | ~4s |
| Step 5 | Import to Neo4j | ~85s |
| Step 6 | Post-processing | ~2s |
| **Total** | **End-to-end** | **~99s** |

---

## 🔬 Cypher Queries

### Detect Top Fraud Communities
```cypher
MATCH (a:Account)
WITH a.louvain_community AS community,
     count(a) AS size,
     sum(a.fraud_bool) AS frauds
WHERE size > 100
RETURN community, size, frauds,
       round(toFloat(frauds)/size*100, 2) AS fraud_rate_pct
ORDER BY fraud_rate_pct DESC
LIMIT 10
```

### Find Shared BirthDate Clusters
```cypher
MATCH (a:Account)-[:SHARES_BIRTHDATE]->(b:BirthDateCluster)
WHERE b.is_dob_shared = 1
WITH b, collect(a) AS accounts, count(a) AS account_count
WHERE account_count > 100
RETURN b.date_of_birth_distinct_emails_4w AS dob_emails,
       account_count,
       size([acc IN accounts WHERE acc.fraud_bool = 1]) AS frauds
ORDER BY frauds DESC
```

---

## 🤝 Contributing

Pull requests are welcome. For major changes,
please open an issue first to discuss what you would like to change.

---

## 📄 License

[MIT](LICENSE)

---

## 👤 Author

**Christ Bastian Waruwu**
- LinkedIn: [linkedin.com/in/christ-bastian-waruwu-584a36149](https://linkedin.com)
- GitHub: [github.com/christwaruwu](https://github.com)