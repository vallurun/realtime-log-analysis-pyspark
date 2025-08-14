.PHONY: venv run test

venv:
	python -m venv .venv && . .venv/bin/activate && pip install -r requirements.txt

run:
	python -m pip install -r requirements.txt
	python src/spark_log_anomaly.py --input data/logs_sample.jsonl --output output/anomalies --z 2.5

test:
	python -m pip install -r requirements.txt pytest
	pytest -q