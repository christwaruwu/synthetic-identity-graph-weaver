# Synthetic Identity Graph Weaver - Makefile

PYTHON = /Users/christbastianwaruwu/fraud_graph_env/bin/python
SRC    = /Users/christbastianwaruwu/fraud_graph_env/src

.PHONY: help install pipeline export import verify clean test

help:
	@echo "Available commands:"
	@echo "  make install   - Install dependencies"
	@echo "  make pipeline  - Run full end-to-end pipeline"
	@echo "  make export    - Export graph data to CSV only"
	@echo "  make import    - Import CSV to Neo4j only"
	@echo "  make verify    - Verify graph in Neo4j"
	@echo "  make scorer    - Run fraud scorer report"
	@echo "  make viz       - Generate visualizations"
	@echo "  make test      - Run unit tests"
	@echo "  make clean     - Clean exported data"

install:
	pip install -r requirements.txt

pipeline:
	@echo "Running full pipeline..."
	$(PYTHON) $(SRC)/pipeline/main_pipeline.py

export:
	@echo "Exporting graph data..."
	$(PYTHON) $(SRC)/graph/graph_builder.py

import:
	@echo "Importing to Neo4j..."
	$(PYTHON) $(SRC)/graph/neo4j_importer.py

verify:
	@echo "Verifying graph..."
	$(PYTHON) $(SRC)/graph/verify_graph.py

scorer:
	@echo "Running fraud scorer..."
	$(PYTHON) $(SRC)/analysis/fraud_scorer.py

viz:
	@echo "Generating visualizations..."
	$(PYTHON) $(SRC)/analysis/visualizer.py

test:
	@echo "Running tests..."
	$(PYTHON) -m pytest tests/ -v

clean:
	@echo "Cleaning exported data..."
	rm -rf data/graph_export/nodes_*
	rm -rf data/graph_export/edges_*
	@echo "Clean done!"