# Melbourne pedestrian pipeline. `make all` runs the whole thing against the live API.
export DBT_PROFILES_DIR := dbt
export PIPELINE_DATA_DIR ?= data
export DUCKDB_PATH ?= warehouse.duckdb

.PHONY: install ingest backfill transform dashboard docs test sample demo all clean

install:            ## install Python dependencies
	python -m pip install -r requirements.txt

ingest:             ## incremental load from the City of Melbourne API
	python -m pipeline.ingest

backfill:           ## reload from a date: make backfill SINCE=2024-01-01
	python -m pipeline.ingest --since $(SINCE)

transform:          ## dbt models + tests
	dbt source freshness --project-dir dbt || true
	dbt build --project-dir dbt

dashboard:          ## site/index.html, docs/FINDINGS.md and Power BI CSVs in exports/
	python -m pipeline.build_dashboard --out site --exports exports

docs:               ## dbt docs as a single static page in site/docs/
	dbt docs generate --project-dir dbt --static
	mkdir -p site/docs && cp dbt/target/static_index.html site/docs/index.html

test:               ## unit tests for the ingest logic
	python -m pytest -q

sample:             ## build the synthetic sample lake (no network needed)
	python -m scripts.make_sample_data

demo: sample        ## whole pipeline offline on sample data
	PIPELINE_DATA_DIR=data/sample DUCKDB_PATH=sample.duckdb dbt build --project-dir dbt
	PIPELINE_DATA_DIR=data/sample DUCKDB_PATH=sample.duckdb python -m pipeline.build_dashboard --out site --exports ""

all: ingest transform dashboard docs

clean:
	rm -rf site dbt/target *.duckdb data/sample
