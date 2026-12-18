from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator

from coldchain_common import SPARK_PACKAGES, check_training_tables, compare_and_promote, spark_task

with DAG(
    dag_id="coldchain_retraining_hebdomadaire",
    description="Entraîne un candidat versionné et ne le promeut qu'après comparaison temporelle indépendante.",
    schedule="0 3 * * 1",
    start_date=datetime(2026, 1, 5, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "coldchain", "retries": 1, "retry_delay": timedelta(minutes=10)},
    tags=["coldchain", "ml", "weekly"],
) as dag:
    data_ready = PythonOperator(task_id="check_training_data", python_callable=check_training_tables)
    candidate_prefix = "models/candidates/{{ ts_nodash }}/risk_model"
    train_candidate = spark_task(
        "train_temporal_candidate", "student_2/ml/train_model_optimized.py", SPARK_PACKAGES,
        {
            "MODEL_PATH": "s3a://gold/" + candidate_prefix,
            "MODEL_VERSION": "candidate_{{ ts_nodash }}",
        },
    )
    promote = PythonOperator(
        task_id="compare_and_promote_if_better",
        python_callable=compare_and_promote,
        op_kwargs={"candidate_prefix": candidate_prefix},
        retries=0,
    )
    data_ready >> train_candidate >> promote