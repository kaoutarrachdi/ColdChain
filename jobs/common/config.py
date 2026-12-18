"""Central environment configuration. In lab mode DEMO=1 may use demo credentials."""
import os

DEMO = os.environ.get("DEMO") == "1"

def required(name: str, demo_value: str) -> str:
    value = os.environ.get(name)
    if value:
        return value
    if DEMO:
        return demo_value
    raise RuntimeError(f"Missing required environment variable {name}. Copy .env.example to .env or set DEMO=1 for the local lab.")

S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://minio:9000")
S3_USER = required("MINIO_ROOT_USER", "minioadmin")
S3_PASS = required("MINIO_ROOT_PASSWORD", "minioadmin123")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:29092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "temperature_transport")
SAMPLING_SECONDS = int(os.environ.get("SAMPLING_SECONDS", "30"))
TEMP_INCIDENT_MINUTES = int(os.environ.get("TEMP_INCIDENT_MINUTES", "5"))
DOOR_INCIDENT_MINUTES = int(os.environ.get("DOOR_INCIDENT_MINUTES", "10"))
GRP_INCIDENT_MINUTES = int(os.environ.get("GRP_INCIDENT_MINUTES", "10"))

BRONZE_PATH = "s3a://bronze/temperature/"
SILVER_PATH = "s3a://silver/silver_mesures/"
INCIDENT_PATH = "s3a://gold/gold_incidents_trajet/"
INCIDENT_STATE_PATH = "s3a://gold/incident_state/"
KPI_PATH = "s3a://gold/gold_kpi_quotidien/"
RISK_PATH = "s3a://gold/gold_risque_panne/"
MODEL_PATH = os.environ.get("MODEL_PATH", "s3a://gold/models/risk_model_v2")
MODEL_VERSION = os.environ.get("MODEL_VERSION", "risk_model_v2")
