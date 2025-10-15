# Real-Time Customer Journey Lakehouse (v1 minimal)
Low-latency pipeline that ingests clickstream events, lands **Bronze** parquet, and builds a partitioned **Gold** fact table. No Hadoop. Extend to CDC, SCD2 dims, Iceberg, Airflow, GE, and graph later.

## Quickstart
```bash
source .venv/bin/activate
python scripts/generate_clickstream.py --mode file --out ./data/raw/web_events.jsonl --rate 20
spark-submit pipelines/streaming/events_to_bronze.py --checkpoint ./checkpoints/bronze --out ./data/bronze --mode file --file_source ./data/raw/web_events.jsonl
spark-submit pipelines/batch/silver_to_gold_fact_events.py --in ./data/bronze/web_events --out ./data/gold/fact_events
