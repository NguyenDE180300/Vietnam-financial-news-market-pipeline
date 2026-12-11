# Vietnamese Financial News–Market Pipeline

This data engineering MVP collects Vietnamese financial news, identifies VN30
tickers, synchronizes price data, and builds event-window datasets to study
market reactions.

The pipeline uses Kafka, Apache Spark, and a Bronze/Silver/Gold architecture on
Azure Data Lake Gen2. Kafka and Spark can run locally; Azure Student is only
needed for storage.

## Main components

- RSS collection and bounded full-article extraction.
- An idempotent Kafka producer and Spark Structured Streaming.
- News Silver: cleaning, deduplication, data quality checks, and rule-based + CRF ticker NER.
- Market Silver: daily VN30 OHLCV, adjusted returns, and quality gates.
- Gold: point-in-time joins using the Vietnam time zone and trading sessions.
- A Streamlit dashboard for news and event-window impact.

See [WORKFLOW.md](WORKFLOW.md) for the architecture, schemas, execution order,
and no-look-ahead rules. Detailed Azure instructions are in
[news_system/HYBRID_AZURE_SETUP.md](news_system/HYBRID_AZURE_SETUP.md).

## Quick start

Requirements: Python 3.10+, Java 17, Docker, and Spark 3.5.7.

```bash
python -m pip install -r requirements.txt
python -m unittest discover -s news_system/tests -p 'test_*.py' -v
```

Start Kafka:

```bash
docker compose -f news_system/deploy/kafka/compose.yaml up -d
```

Run the news producer continuously:

```bash
python -m news_system.kafka_producer \
  --bootstrap-servers localhost:9092 \
  --topic news.raw.v1 \
  --state-db data/kafka_producer_state.db \
  --watch --interval-minutes 15
```

Run the daily pipeline after local News Bronze data is available:

```bash
python -m news_system.run_daily_pipeline
```

Start the dashboard:

```bash
streamlit run news_system/streamlit_app.py
```

## Data and security

The repository does not contain article datasets, SQLite state, Data Lake
outputs, checkpoints, Azure credentials, or trained-model binaries. These
artifacts are created locally or stored in ADLS. Do not commit storage keys,
SAS tokens, or API keys.

## Research limitations

Abnormal returns show correlations within an event window; they do not by
themselves prove that an article caused a price movement. RSS is not a complete
historical archive, and NER results should be re-evaluated on a human-verified
labeled dataset.
