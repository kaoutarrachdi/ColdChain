#!/usr/bin/env bash
set -euo pipefail

airflow db migrate
if airflow users list --output json | grep -Fq "\"username\": \"${AIRFLOW_ADMIN_USERNAME}\""; then
  echo "Airflow admin already exists; database migration complete."
else
  airflow users create \
    --username "${AIRFLOW_ADMIN_USERNAME}" \
    --password "${AIRFLOW_ADMIN_PASSWORD}" \
    --firstname "ColdChain" \
    --lastname "Admin" \
    --role Admin \
    --email "${AIRFLOW_ADMIN_EMAIL}"
fi