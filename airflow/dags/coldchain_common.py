"""Shared, runtime-only helpers for ColdChain orchestration DAGs."""
import os
from datetime import datetime, timedelta, timezone

from airflow.hooks.base import BaseHook
from airflow.models import Variable
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

SPARK_PACKAGES = (
    "org.apache.hadoop:hadoop-aws:3.3.4,"
    "com.amazonaws:aws-java-sdk-bundle:1.12.262,"
    "org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0"
)
SPARK_KAFKA_PACKAGES = SPARK_PACKAGES + ",org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"
SPARK_JDBC_PACKAGES = SPARK_PACKAGES + ",org.postgresql:postgresql:42.7.4"


def spark_task(task_id, script, packages=SPARK_PACKAGES, environment=None):
    """Run one repository Spark entrypoint in an isolated Docker container."""
    env = {
        "S3_ENDPOINT": os.environ.get("S3_ENDPOINT", "http://minio:9000"),
        "MINIO_ROOT_USER": os.environ.get("MINIO_ROOT_USER", ""),
        "MINIO_ROOT_PASSWORD": os.environ.get("MINIO_ROOT_PASSWORD", ""),
        "KAFKA_BOOTSTRAP": os.environ.get("KAFKA_BOOTSTRAP", "kafka:29092"),
        "KAFKA_TOPIC": os.environ.get("KAFKA_TOPIC", "temperature_transport"),
        "MODEL_PATH": os.environ.get("MODEL_PATH", "s3a://gold/models/risk_model_v2"),
        "MODEL_VERSION": os.environ.get("MODEL_VERSION", "risk_model_v2"),
        "MODEL_THRESHOLD": os.environ.get("MODEL_THRESHOLD", "0.5"),
        "DEMO": os.environ.get("DEMO", "0"),
    }
    env.update(environment or {})
    return DockerOperator(
        task_id=task_id,
        image=os.environ.get("COLDCHAIN_SPARK_IMAGE", "coldchain-spark:3.5.1"),
        command=["/opt/spark/bin/spark-submit", "--master", "local[2]",
                 "--conf", "spark.jars.ivy=/tmp/ivy", "--packages", packages,
                 f"/opt/jobs/{script}"],
        environment=env,
        docker_url="unix://var/run/docker.sock",
        network_mode=os.environ.get("COLDCHAIN_DOCKER_NETWORK", "coldchain_default"),
        mounts=[Mount(source="coldchain_ivy_shared", target="/tmp/ivy", type="volume")],
        mount_tmp_dir=False,
        auto_remove="success",
        do_xcom_push=False,
        execution_timeout=timedelta(hours=3),
    )


def minio_client():
    """Resolve S3 credentials from the Airflow connection backend, not DAG literals."""
    import boto3

    connection = BaseHook.get_connection("coldchain_minio")
    endpoint = connection.host
    if endpoint and not endpoint.startswith(("http://", "https://")):
        endpoint = "http://" + endpoint
    extra = connection.extra_dejson
    return boto3.client(
        "s3",
        endpoint_url=endpoint or "http://minio:9000",
        region_name=extra.get("region_name", "us-east-1"),
        aws_access_key_id=connection.login,
        aws_secret_access_key=connection.password,
    )


def bronze_objects(prefix="temperature/"):
    client = minio_client()
    bucket = Variable.get("COLDCHAIN_BRONZE_BUCKET", default_var="bronze")
    paginator = client.get_paginator("list_objects_v2")
    return [obj for page in paginator.paginate(Bucket=bucket, Prefix=prefix)
            for obj in page.get("Contents", []) if obj.get("Size", 0) > 0]


def check_bronze_available(**_):
    objects = bronze_objects()
    if not objects:
        raise RuntimeError("Aucun objet Bronze trouvé sous temperature/; ingestion à vérifier")
    print(f"BRONZE_AVAILABLE objects={len(objects)} latest={max(o['LastModified'] for o in objects)}")


def check_bronze_freshness(**_):
    objects = bronze_objects()
    if not objects:
        raise RuntimeError("Données Bronze absentes")
    max_age = float(Variable.get("COLDCHAIN_MAX_AGE_HOURS", default_var="48"))
    latest = max(obj["LastModified"] for obj in objects)
    age_hours = (datetime.now(timezone.utc) - latest).total_seconds() / 3600
    print(f"BRONZE_FRESHNESS age_hours={age_hours:.2f} maximum={max_age:.2f}")
    if age_hours > max_age:
        raise RuntimeError(f"Bronze trop ancien: {age_hours:.2f}h > {max_age:.2f}h")


def check_training_tables(**_):
    client = minio_client()
    required = (("silver", "silver_mesures/"), ("gold", "gold_incidents_trajet/"))
    missing = []
    for bucket, prefix in required:
        response = client.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1)
        if not response.get("Contents"):
            missing.append(f"s3://{bucket}/{prefix}")
    if missing:
        raise RuntimeError("Données requises au retraining absentes: " + ", ".join(missing))
    print("TRAINING_TABLES_AVAILABLE", required)


def check_bronze_range(start_date, end_date, **_):
    from datetime import date, timedelta

    first, last = date.fromisoformat(start_date), date.fromisoformat(end_date)
    if first > last:
        raise ValueError("start_date doit précéder ou égaler end_date")
    client = minio_client()
    bucket = Variable.get("COLDCHAIN_BRONZE_BUCKET", default_var="bronze")
    missing = []
    current = first
    while current <= last:
        prefix = f"temperature/date={current.isoformat()}/"
        if not client.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1).get("Contents"):
            missing.append(current.isoformat())
        current += timedelta(days=1)
    if missing:
        raise RuntimeError("Partitions Bronze absentes: " + ", ".join(missing))
    print(f"BACKFILL_BRONZE_RANGE_OK {first}..{last}")


def verify_dashboard_outputs(**_):
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    hook = PostgresHook(postgres_conn_id="coldchain_presentation")
    counts = {}
    for table in ("silver_measurements", "gold_incidents", "gold_kpis", "gold_risk"):
        exists = hook.get_first("SELECT to_regclass(%s)", (f"public.{table}",))[0]
        counts[table] = hook.get_first(f'SELECT COUNT(*) FROM "{table}"')[0] if exists else 0
    print("DASHBOARD_TABLE_COUNTS", counts)
    if counts["silver_measurements"] <= 0:
        raise RuntimeError("La publication PostgreSQL ne contient aucune mesure Silver")


def get_active_model(**_):
    default_path = os.environ.get("MODEL_PATH", "s3a://gold/models/risk_model_v2")
    path = Variable.get("COLDCHAIN_ACTIVE_MODEL_PATH", default_var=default_path)
    version = Variable.get("COLDCHAIN_ACTIVE_MODEL_VERSION", default_var=os.environ.get("MODEL_VERSION", "risk_model_v2"))
    return {"path": path, "version": version}


def make_daily_report(**context):
    import json
    from pathlib import Path

    dag_run = context.get("dag_run")
    states = {}
    if dag_run:
        for task_instance in dag_run.get_task_instances():
            if task_instance.task_id != "daily_report":
                states[task_instance.task_id] = task_instance.current_state()
    report = {
        "dag": context["dag"].dag_id,
        "run_id": context["run_id"],
        "logical_date": context["logical_date"].isoformat(),
        "task_states": states,
    }
    output_dir = Path(os.environ.get("COLDCHAIN_REPORT_DIR", "/opt/airflow/logs/coldchain-reports"))
    output_dir.mkdir(parents=True, exist_ok=True)
    output = output_dir / f"{context['ds']}.json"
    output.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"DAILY_REPORT {output}")
    return str(output)


def email_daily_report(**context):
    import smtplib
    from email.message import EmailMessage
    from pathlib import Path
    from airflow.exceptions import AirflowNotFoundException, AirflowSkipException

    try:
        connection = BaseHook.get_connection("coldchain_smtp")
    except AirflowNotFoundException:
        raise AirflowSkipException("Configurer coldchain_smtp pour activer l'envoi")
    recipient = Variable.get("COLDCHAIN_REPORT_EMAIL", default_var="").strip()
    report_path = context["ti"].xcom_pull(task_ids="daily_report")
    if not connection.host or not recipient:
        raise AirflowSkipException("Configurer la connexion coldchain_smtp et COLDCHAIN_REPORT_EMAIL pour activer l'envoi")
    message = EmailMessage()
    message["Subject"] = f"ColdChain — conformité quotidienne {context['ds']}"
    message["From"] = connection.login or "coldchain@localhost"
    message["To"] = recipient
    message.set_content("Rapport JSON ColdChain en pièce jointe.")
    message.add_attachment(Path(report_path).read_bytes(), maintype="application", subtype="json",
                           filename=Path(report_path).name)
    with smtplib.SMTP(connection.host, connection.port or 587, timeout=30) as smtp:
        smtp.starttls()
        if connection.login:
            smtp.login(connection.login, connection.password)
        smtp.send_message(message)
    print(f"DAILY_REPORT_SENT recipient={recipient}")


def _s3_report(client, bucket, prefix):
    import json

    response = client.list_objects_v2(Bucket=bucket, Prefix=prefix)
    candidates = [obj["Key"] for obj in response.get("Contents", [])
                  if "/part-" in obj["Key"]]
    if not candidates:
        raise RuntimeError(f"Rapport de modèle absent: s3://{bucket}/{prefix}")
    payload = client.get_object(Bucket=bucket, Key=sorted(candidates)[0])["Body"].read().decode("utf-8")
    return json.loads(payload)


def compare_and_promote(candidate_prefix, **_):
    """Promote only a saved, evaluated candidate that beats incumbent safeguards."""
    import math

    client = minio_client()
    bucket = Variable.get("COLDCHAIN_MODEL_BUCKET", default_var="gold")
    candidate_base = candidate_prefix.rstrip("/")
    active_path = Variable.get("COLDCHAIN_ACTIVE_MODEL_PATH", default_var="s3a://gold/models/risk_model_v2")
    incumbent_base = active_path.removeprefix("s3a://gold/").strip("/")
    candidate = _s3_report(client, bucket, candidate_base + "_report/")
    incumbent = _s3_report(client, bucket, incumbent_base + "_report/")
    if not candidate.get("model_saved"):
        raise RuntimeError("Candidat refusé: le rapport indique model_saved=false")
    new_metrics, old_metrics = candidate.get("test", {}), incumbent.get("test", {})
    new_pr, old_pr = new_metrics.get("auc_pr"), old_metrics.get("auc_pr")
    new_f1 = (new_metrics.get("class_1") or {}).get("f1")
    new_recall = (new_metrics.get("class_1") or {}).get("recall")
    min_pr = float(Variable.get("COLDCHAIN_MIN_PR_AUC", default_var="0.80"))
    min_f1 = float(Variable.get("COLDCHAIN_MIN_F1", default_var="0.80"))
    min_recall = float(Variable.get("COLDCHAIN_MIN_RECALL", default_var="0.80"))
    if not all(isinstance(value, (int, float)) and math.isfinite(value)
               for value in (new_pr, old_pr, new_f1, new_recall)):
        raise RuntimeError("Promotion refusée: métriques test manquantes/non numériques")
    if new_pr < min_pr or new_f1 < min_f1 or new_recall < min_recall or new_pr <= old_pr:
        raise RuntimeError(
            f"Promotion refusée: nouveau PR-AUC={new_pr}, F1={new_f1}, rappel={new_recall}; "
            f"incumbent PR-AUC={old_pr}; seuils={min_pr}/{min_f1}/{min_recall}"
        )

    promoted_path = "s3a://" + bucket + "/" + candidate_base
    promoted_version = candidate_base.rsplit("/", 1)[-1]
    # Versioned candidate objects remain untouched; changing the Airflow pointer
    # is atomic from the DAGs' perspective and leaves the prior version rollbackable.
    Variable.set("COLDCHAIN_ACTIVE_MODEL_PATH", promoted_path)
    Variable.set("COLDCHAIN_ACTIVE_MODEL_VERSION", promoted_version)
    print(f"MODEL_PROMOTED candidate={promoted_path} previous={active_path} pr_auc={new_pr:.4f}")