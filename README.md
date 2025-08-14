# Real-Time Intelligent Log Analysis (PySpark)

A PySpark pipeline for detecting anomalies in service logs using rolling window statistics (z-score) and HTTP status signals.

## Quickstart
```bash
# Install dependencies
pip install -r requirements.txt

# Run pipeline (writes JSON output under output/anomalies)
python src/spark_log_anomaly.py --input data/logs_sample.jsonl --output output/anomalies --z 2.5
```

## What it does
- Reads JSONL logs with fields: `ts, svc, level, latency_ms, status`
- Computes 5-minute window stats (mean, std) per service
- Flags anomalies when |z| > threshold or status >= 500
- Writes enriched output with `mu, sigma, z_latency, is_anomaly`