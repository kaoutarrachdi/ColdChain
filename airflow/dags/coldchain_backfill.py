from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

from coldchain_common import (
    SPARK_JDBC_PACKAGES, SPARK_PACKAGES,
    check_bronze_range, get_active_model, spark_task,
)

with DAG(
    dag_id="coldchain_backfill",
    description="Rejoue des partitions Bronze conservées sur une plage d'événements, puis reconstruit Silver/Gold/risque.",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "coldchain", "retries": 2, "retry_delay": timedelta(minutes=5)},
    params={
        "start_date": Param("2026-11-01", type="string", format="date"),
        "end_date": Param("2026-11-07", type="string", format="date"),
    },
    tags=["coldchain", "backfill", "spark"],
) as dag:
    verify_partitions = PythonOperator(
        task_id="verify_bronze_range",
        python_callable=check_bronze_range,
        op_kwargs={"start_date": "{{ params.start_date }}", "end_date": "{{ params.end_date }}"},
    )
    silver = spark_task(
        "replay_silver_range", "silver_ingest.py", SPARK_PACKAGES,
        {"BACKFILL": "1", "START_DATE": "{{ params.start_date }}", "END_DATE": "{{ params.end_date }}"},
    )
    incidents = spark_task(
        "rebuild_incidents_from_silver", "student_2/gold/rebuild_incidents_from_silver.py", SPARK_PACKAGES,
    )
    gold_incidents = spark_task("rebuild_gold_incidents", "student_2/gold/gold_incidents_trajet.py", SPARK_PACKAGES)
    gold_kpis = spark_task("rebuild_gold_kpis", "student_2/gold/gold_kpi_quotidien.py", SPARK_PACKAGES)
    active_model = PythonOperator(task_id="get_active_model", python_callable=get_active_model)
    score = spark_task(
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
    verify_partitions >> silver >> incidents >> gold_incidents >> gold_kpis >> active_model >> score >> publish