FROM apache/airflow:2.10.5-python3.11

USER airflow
COPY --chown=airflow:root airflow/dags/ /opt/airflow/dags/
COPY --chown=airflow:root airflow/scripts/ /opt/airflow/scripts/
# pip must run as the airflow user
RUN pip install --no-cache-dir \
    "apache-airflow==2.10.5" \
    "apache-airflow-providers-docker" \
    "apache-airflow-providers-postgres" \
    "boto3" \
    "psycopg2-binary" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt"
USER airflow