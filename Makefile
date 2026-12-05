# Convenience targets (Linux, macOS, WSL, or inside the Docker image).
PY ?= python
export PYTHONPATH := src
MONTH ?= 2025-01

.PHONY: install sample download bronze silver enrich dbt benchmark report all all-sample test clean docker-build docker-sample

install:
	$(PY) -m pip install -r requirements.txt

sample:           ## 10 days of synthetic GH Archive data (~4.6M events)
	$(PY) -m gitpulse generate-sample --days 10 --events-per-hour 20000

download:         ## a real month from data.gharchive.org (MONTH=2025-01)
	$(PY) -m gitpulse download --month $(MONTH)

bronze:
	$(PY) -m gitpulse bronze
silver:
	$(PY) -m gitpulse silver
enrich:
	$(PY) -m gitpulse enrich
dbt:
	$(PY) -m gitpulse dbt
benchmark:
	$(PY) -m gitpulse benchmark --rebuild
report:
	$(PY) -m gitpulse report

all:              ## full pipeline on a real month
	$(PY) -m gitpulse run-all --month $(MONTH)
all-sample:       ## full pipeline on synthetic data
	$(PY) -m gitpulse run-all --sample --days 10

test:
	$(PY) -m pytest

clean:
	rm -rf lake dbt/target dbt/logs spark-warehouse

docker-build:
	docker compose build
docker-sample:
	docker compose run --rm gitpulse run-all --sample --days 10
