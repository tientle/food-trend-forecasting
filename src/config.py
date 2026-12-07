import os
from pathlib import Path
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent

load_dotenv(PROJECT_ROOT / ".env")

# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"
)

KAFKA_TOPIC = os.getenv(
    "KAFKA_TOPIC", "food-search-observations"
)

KAFKA_STORAGE_GROUP = os.getenv(
    "KAFKA_STORAGE_GROUP", "food-trend-storage"
)

KAFKA_ANALYTICS_GROUP = os.getenv(
    "KAFKA_ANALYTICS_GROUP", "food-trend-analytics"
)

# PostgreSQL configuration
POSTGRES_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "postgres"),
    "port": int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname": os.getenv("POSTGRES_DB", "food_trends"),
    "user": os.getenv("POSTGRES_USER", "food_trends_user"),
    "password": os.getenv("POSTGRES_PASSWORD")
}

# Data and model paths
DATA_PATH = PROJECT_ROOT / os.getenv(
    "DATA_PATH",
    "data/processed/food_search_observations.csv"
)

MODEL_PATH = PROJECT_ROOT / os.getenv(
    "MODEL_PATH",
    "models/food_trend_model.joblib"
)

MODEL_METADATA_PATH = PROJECT_ROOT / os.getenv(
    "MODEL_METADATA_PATH",
    "models/model_metadata.json"
)

# Replay configuration
REPLAY_INTERVAL_SECONDS = float(
    os.getenv("REPLAY_INTERVAL_SECONDS", "0.05")
)

# Dashboard configuration
DASHBOARD_REFRESH_SECONDS = int(
    os.getenv("DASHBOARD_REFRESH_SECONDS", "5")
)