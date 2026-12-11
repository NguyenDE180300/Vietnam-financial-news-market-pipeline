# News System MVP

## Hybrid Azure Student + local Spark

The batch pipeline can write RSS items and full articles to a local Bronze
layer or ADLS Gen2, then use local Spark to create Silver Parquet data. See the
full deployment guide in [HYBRID_AZURE_SETUP.md](HYBRID_AZURE_SETUP.md).

By default, the collector checks for a VN30 ticker before crawling, publishes
only articles whose full content was extracted successfully, and reruns Rule +
NER on the full text. Queue, retry, and backfill design is documented in
[TICKER_GATED_INGESTION.md](TICKER_GATED_INGESTION.md).

Try a local Bronze run:

```bash
python -m news_system.batch_collector --backend local --root data_lake \
  --state-db data_lake/collector_state.db --article-limit 2
```

On an Azure VM, use `--backend adls` and authenticate with a managed identity;
do not put a storage key in the code.

## Kafka + Spark Streaming

When streaming is required, Kafka runs locally and Spark writes micro-batches
to ADLS Bronze. See [KAFKA_LOCAL_SETUP.md](KAFKA_LOCAL_SETUP.md). The batch
collector remains available for historical backfills and as a fallback on
small Azure VMs.

Phase 1 and the minimal Market Data adapter include:

- An RSS collector that does not require `feedparser` (it uses Python's standard XML parser).
- HTML and entity cleaning.
- Ticker alias and prefix extraction.
- Rule-based categorization.
- SQLite storage for news and market bars.
- An optional Yahoo Finance adapter.
- Point-in-time event/market joins with T+1/T+3/T+5 session returns.
- Ticker and deduplication tests.

Run the tests:

```bash
python -m unittest discover -s news_system/tests -v
```

Experimental web UI (install in the active Conda environment):

```bash
pip install -r news_system/requirements-ui.txt
streamlit run news_system/streamlit_app.py
```

The UI can collect RSS and crawl a limited number of full articles, filter by
source or ticker, and display content and images saved in SQLite.

Resolve Google News URLs and crawl historical full articles in batches:

```bash
python -m news_system.crawl_full_articles \
  --db news_system.db \
  --limit 20 \
  --delay 1.5 \
  --max-attempts 5 \
  --ner-model models/ticker_ner_crf.joblib
```

The script selects only articles already associated with a VN30 ticker. It
stores `resolved_url`, `extraction_status`, `content_length`, errors, and the
number of attempts. After full text is retrieved, ticker extraction runs again
using Rule + NER.

Collect news:

```bash
python -m news_system.pipeline --news --db news_system.db
```

Poll RSS continuously every 15 minutes (change the interval as needed; stop
with Ctrl+C):

```bash
python -m news_system.pipeline --watch --interval-minutes 15 --db news_system.db
```

View, search, and export news data:

```bash
python -m news_system.pipeline --show --limit 20
python -m news_system.pipeline --ticker HPG --limit 50
python -m news_system.pipeline --stats
python -m news_system.pipeline --export news.csv
```

Collect market data (requires `yfinance` in the active Conda environment):

```bash
python -m news_system.pipeline --market FPT.VN HPG.VN VCB.VN --period 1mo
```

Synchronize market data for tickers identified in the news:

```bash
python -m news_system.pipeline --news --full-text --article-limit 5 --db news_system.db
python -m news_system.pipeline --sync-market --period 1mo --db news_system.db
```

`published_at/event_time` retains the source offset (usually `+07:00` for
Vietnam), while `market_bars.bar_time` is normalized to UTC. Both are parsed
as timezone-aware `datetime` values when joined. Horizons `1/3/5 session` mean
trading sessions, not calendar days.

Backfill historical market data for a date range:

```bash
python -m news_system.pipeline --market HPG.VN \
  --start 2024-01-01 --end 2024-02-05
```

Build a dataset for manual ticker/NER labeling:

```bash
python -m news_system.build_ticker_dataset \
  --db news_system.db \
  --limit 5000 \
  --output data/ticker_dataset.csv \
  --jsonl data/ticker_dataset.jsonl
```

Each row contains `text_for_labeling`, `rulebased_tickers`,
`manual_tickers`, `merged_tickers`, `entity_spans_json`, and
`label_status`. Preserve the `rulebased_tickers` results; after labeling,
merge the codes into `merged_tickers` to create the final labels.
`predicted_tickers` is still exported as a compatibility alias.

Historical news backfill uses Google News RSS queries by ticker and month. It
runs in dry-run mode by default so you can inspect the query count:

```bash
python -m news_system.historical_backfill \
  --tickers HPG FPT VCB \
  --start 2020-01-01 \
  --end 2021-01-01
```

Backfill using the VN30 snapshot:

```bash
python -m news_system.historical_backfill \
  --vn30 \
  --start 2020-01-01 \
  --end 2026-01-01 \
  --db news_system.db
```

The command above is a dry run. Add `--run` only after checking the query
count and rate limits. The VN30 list is stored as a snapshot in
`ticker_extractor.py` because HOSE may periodically change the constituents.

Add `--run` to perform the crawl only after reviewing the query count. Queries
are split by month, with delays between requests and URL-based deduplication in
SQLite. A ticker is assigned only when the title or summary actually matches
the code or an alias; the ticker being queried is not assigned automatically.
Google News RSS is not guaranteed to be a complete archive.

## Parallel ticker extraction: Rule-based + NER

Train the CRF NER baseline from a labeled file (run in `tf_linux`):

```bash
python -m news_system.ner_ticker \
  --data data/labeled_data/ticker_dataset_labeled_rulebase_plus_assistant.csv \
  --output models/ticker_ner_crf.joblib
```

The two branches run independently and are then combined:

```text
article -> rule-based -------------------+
        -> CRF NER -> entity linker -----+-> union VN30 -> keep/drop
```

Export the existing SQLite database to JSONL, keeping only articles with at
least one ticker after merging:

```bash
python -m news_system.hybrid_ticker_extractor \
  --db news_system.db \
  --model models/ticker_ner_crf.joblib \
  --output data/news_with_vn30_tickers.jsonl
```

Poll RSS continuously, prioritize full text, run both extraction branches, and
**store only articles with a ticker**:

```bash
python -m news_system.pipeline \
  --watch --interval-minutes 15 --full-text \
  --hybrid-model models/ticker_ner_crf.joblib \
  --only-with-ticker --db news_system.db
```

SQLite stores `rulebased_tickers_json`, `ner_tickers_json`, and the merged
result in `tickers_json`. CRF is an NER baseline that does not use an LLM. When
enough ground-truth labels are available, it can be replaced with PhoBERT
without changing the merge and filtering rules.

## Measuring news-to-market impact

Backfill prices for VN30 tickers found in the news and for the VN-Index, then
calculate T+1/T+3/T+5 session returns:

```bash
python -m news_system.news_market_impact \
  --db news_system.db --sync-market \
  --output data/news_market_impacts.csv
```

The system uses VCI/vnstock prices and the last closing price known when the
article was published as the anchor. Articles published before 15:00 cannot
use that day's closing price. `abnormal_return` is the stock return minus the
VN-Index return over the same window. By default, labels are `positive` for
returns >= 2%, `negative` for returns <= -2%, and `neutral` otherwise.
Results are also stored in the SQLite `news_market_impacts` table.

## Current scope

The data engineering pipeline includes Kafka, Spark Structured Streaming,
Bronze, Silver News/Market, and a Gold point-in-time join. Full-article
extraction is best-effort and source-dependent. Image/video analysis and
sentiment/PhoBERT remain future research directions documented in
[MEDIA_ANALYSIS_ROADMAP.md](MEDIA_ANALYSIS_ROADMAP.md). Facebook is not
integrated.
