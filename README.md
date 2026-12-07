# Forecasting food trends

**[Explore the Streamlit dashboard](https://food-trend-forecasting.streamlit.app/)**

Can search data help distinguish short-lived viral food trends from sustained consumer interest? This project combines five years of Google Trends observations, machine learning and a real-time data engineering pipeline to forecast 12-week growth in search interest and compare the results with Whole Foods Market's 2027 trend predictions.

## Key findings

- 18,460 weekly observations across 71 search terms, December 2021–November 2026.
- The random forest achieved 0.785 ROC AUC and 0.365 average precision on held-out 2026 data, compared with 0.210 average precision for a momentum baseline.
- The final forecast on November 22, 2026 identified 36 growth alerts among 64 eligible terms. Single origin coffee (69.4%) and cascara (57.9%) ranked highest.
- Of 22 selected Whole Foods 2027 search terms, 14 received growth alerts, five did not and three had insufficient data. The overlap among eligible terms was 74%; this is agreement, not forecast accuracy.

![Early 2027 forecasts](outputs/figures/early_2027_forecasts.png)

## How to explore the project

The public Streamlit app offers **Explore full results** and **Stream historical data**. The latter has start, pause, reset and speed controls and refreshes automatically every two seconds. It progressively reveals exported Kafka observations and matching predictions by event ID. It does not publish new Kafka messages, write to PostgreSQL or perform fresh inference.

To observe the actual end-to-end streaming system, run the local pipeline below. Historical data is sent through Kafka one event at a time; consumers store observations and calculate new predictions as events arrive. The local dashboard queries PostgreSQL every five seconds.

## Architecture

```mermaid
flowchart TD
    A[Historical Google Trends CSV] --> B[Python producer]
    B --> C[Kafka: food-search-observations]
    C --> D[Storage consumer]
    C --> E[Analytics consumer]
    D --> F[(PostgreSQL raw observations)]
    E --> H[(PostgreSQL analytics history)]
    H --> I[Rolling features and random forest]
    I --> G[(PostgreSQL predictions)]
    F --> J[Local Streamlit dashboard]
    G --> J
    F --> K[CSV exports]
    G --> K
    K --> L[Public Streamlit replay]
```

Kafka uses three partitions and replication factor one for local development. Messages are keyed by region and search term, preserving ordering within each search series. The storage and analytics consumers use independent consumer groups. Deterministic event IDs and database uniqueness constraints prevent duplicate records; consumers commit offsets after successful database processing.

## Run the streaming pipeline locally

Prerequisites: Git, Docker with Compose v2, and Python 3.12. Run commands from the repository root in a macOS/Linux shell. Ports 9092, 5433 and 8502 should be available.

### 1. Clone and configure

```bash
git clone https://github.com/tientle/food-trend-forecasting.git
cd food-trend-forecasting
cp .env.example .env
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

The example environment contains local development credentials only. Do not commit `.env` or expose the development broker/database publicly.

### 2. Start Kafka and PostgreSQL and create the topic

```bash
docker compose up -d --wait kafka postgres
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:29092 --create --if-not-exists \
  --topic food-search-observations --partitions 3 --replication-factor 1
docker compose up -d --build storage-consumer analytics-consumer
```

### 3. Open the live dashboard

In a separate terminal, from the repository root with the virtual environment activated:

```bash
DASHBOARD_MODE=live POSTGRES_HOST=localhost POSTGRES_PORT=5433 \
  python -m streamlit run dashboard/app.py --server.port 8502
```

Open http://localhost:8502. The dashboard automatically refreshes every five seconds.

### 4. Start streaming

In another terminal, from the repository root:

```bash
docker compose run --rm producer
```

The producer sends 18,460 observations at a nominal interval of 0.05 seconds (about 15 minutes plus processing overhead). Observations before January 2026 build historical windows; forecasts begin when eligible 2026 events arrive. Watch the dashboard as observations and predictions accumulate.

### 5. Monitor and validate

```bash
docker compose logs -f storage-consumer analytics-consumer
```

Use another terminal to inspect consumer lag and database counts:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:29092 --describe --all-groups
docker compose exec postgres psql -U food_trends_user -d food_trends \
  -c 'SELECT COUNT(*) FROM food_search_observations;' \
  -c 'SELECT COUNT(*) FROM food_trend_predictions;'
python -m pytest -q tests/test_features.py
```

The recorded completed run contains 18,460 unique raw observations and 3,095 predictions. Tests cover insufficient history, zero interest, notebook feature parity and prediction parity.

### 6. Stop or replay from scratch

```bash
docker compose down
```

This preserves database and Kafka volumes. Replaying identical events against existing volumes does not increase unique row counts. To demonstrate a fresh stream, **only if you intend to delete all local Kafka and PostgreSQL state for this project**, run `docker compose down -v`, then repeat steps 2–4. The committed CSV exports and trained model are unaffected.

## Run the public-style dashboard locally

```bash
python -m streamlit run dashboard/app.py --server.port 8501
```

This mode reads `data/dashboard/observations.csv` and `predictions.csv` without requiring Docker. To regenerate the exports after a completed local run:

```bash
mkdir -p data/dashboard
docker compose exec -T postgres psql -U food_trends_user -d food_trends \
  -c 'COPY (SELECT * FROM food_search_observations ORDER BY event_timestamp, search_term) TO STDOUT WITH CSV HEADER' > data/dashboard/observations.csv
docker compose exec -T postgres psql -U food_trends_user -d food_trends \
  -c 'COPY (SELECT * FROM food_trend_predictions ORDER BY forecast_date, search_term) TO STDOUT WITH CSV HEADER' > data/dashboard/predictions.csv
```

## Data and modeling

Sources: [Google Trends](https://trends.google.com/trends/) and [Whole Foods Market's 2027 trend predictions](https://www.wholefoodsmarket.com/trends/our-top-food-trend-predictions-for-2027). Search terms include historical Whole Foods candidates and comparison foods. Each series is independently normalized to 0–100.

The event schema contains `event_id`, `event_timestamp`, `search_term`, `search_interest`, `region`, `source`, `selection_group`, `quality_status` and `is_partial`. PostgreSQL adds ingestion timestamps. The derived predictions table contains forecast dates, rolling statistics, model probabilities, alert flags and feature vectors.

The model predicts whether mean interest in the next 12 weeks will be at least 25% higher than the trailing 12-week mean. It uses 11 historical growth, momentum, volatility, activity and seasonal features. A random forest was selected using validation average precision; a 0.26 alert threshold was selected using validation F1. Training and validation outcomes end before the next split begins.

| Held-out test metric | Random forest | Momentum baseline | Majority baseline |
| -------------------- | ------------: | ----------------: | ----------------: |
| ROC AUC              |         0.785 |             0.645 |             0.500 |
| Average precision    |         0.365 |             0.210 |             0.145 |
| Precision            |         0.389 |             0.231 |             0.000 |
| Recall               |         0.479 |             0.414 |             0.000 |
| F1                   |         0.429 |             0.297 |             0.000 |

See [methodology](docs/methodology.md) for details and limitations. Search interest is not sales or consumption, probabilities are not independently calibrated, and the public replay is a retrospective demonstration rather than a live Google Trends feed.

## Repository structure

```text
 dashboard/       Streamlit application
 data/raw/        Original Google Trends and candidate files
 data/reference/  Collection and quality metadata
 data/processed/  Clean observations, features and forecasts
 data/dashboard/  PostgreSQL exports for public playback
 database/        PostgreSQL initialization SQL
 docs/            Methodology
 models/          Trained model and metadata
 notebooks/       Collection, EDA and model development
 outputs/         Figures and evaluation metrics
 src/             Producer, consumers and feature engineering
 tests/           Feature and prediction parity tests
```
