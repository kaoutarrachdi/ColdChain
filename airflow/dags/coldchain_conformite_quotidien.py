from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator

from coldchain_common import (
    SPARK_JDBC_PACKAGES, SPARK_KAFKA_PACKAGES, SPARK_PACKAGES,
    check_bronze_available, check_bronze_freshness, email_daily_report,
    get_active_model, make_daily_report, spark_task, verify_dashboard_outputs,
)

DEFAULT_ARGS = {"owner": "coldchain", "retries": 2, "retry_delay": timedelta(minutes=5)}

with DAG(
    dag_id="coldchain_conformite_quotidien",
    description="Contrôles quotidiens, Silver/Gold, scoring, publication Grafana et rapport.",
    schedule="0 5 * * *",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["coldchain", "daily", "spark"],
) as dag:
    availability = PythonOperator(task_id="check_data_availability", python_callable=check_bronze_available)
    freshness = PythonOperator(task_id="check_data_freshness", python_callable=check_bronze_freshness)
    silver = spark_task("silver_incremental", "silver_ingest.py", SPARK_PACKAGES)
    quality = spark_task("data_quality", "controle_qualite.py", SPARK_PACKAGES)
    incidents = spark_task(
        "detect_incidents", "student_2/streaming/incident_detection.py", SPARK_KAFKA_PACKAGES,
        {"INCIDENT_AVAILABLE_NOW": "1"},
    )
    gold_incidents = spark_task("gold_incidents", "student_2/gold/gold_incidents_trajet.py", SPARK_PACKAGES)
    gold_kpi = spark_task("gold_daily_kpis", "student_2/gold/gold_kpi_quotidien.py", SPARK_PACKAGES)
    active_model = PythonOperator(task_id="get_active_model", python_callable=get_active_model)
    scoring = spark_task(
        "score_risk", "student_2/ml/predict_risk.py", SPARK_PACKAGES,
        {
            "MODEL_PATH": "{{ ti.xcom_pull(task_ids='get_active_model')['path'] }}",
            "MODEL_VERSION": "{{ ti.xcom_pull(task_ids='get_active_model')['version'] }}",
        },
    )
    publish = spark_task(
        "publish_grafana_snapshots", "publish_dashboard.py", SPARK_JDBC_PACKAGES,
        {
            "DASHBOARD_JDBC_URL": "jdbc:postgresql://presentation-db:5432/coldchain_dashboard",
            "DASHBOARD_DB_USER": "{{ var.value.COLDCHAIN_DASHBOARD_DB_USER }}",
            "DASHBOARD_DB_PASSWORD": "{{ var.value.COLDCHAIN_DASHBOARD_DB_PASSWORD }}",
        },
    )
    verify = PythonOperator(task_id="verify_published_results", python_callable=verify_dashboard_outputs)
    report = PythonOperator(task_id="daily_report", python_callable=make_daily_report)
    email = PythonOperator(task_id="email_report", python_callable=email_daily_report, trigger_rule="all_success")

    availability >> freshness >> silver >> quality >> incidents >> gold_incidents >> gold_kpi
    gold_kpi >> active_model >> scoring >> publish >> verify >> report >> email