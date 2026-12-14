#!/bin/sh
set -eu

mc_cmd() {
  mc --config-dir /tmp/.mc "$@"
}

until mc_cmd alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null 2>&1; do
  echo "waiting for minio"
  sleep 2
done

for bucket in lakehouse spark-logs airflow-logs; do
  mc_cmd mb --ignore-existing "local/$bucket"
done

printf '' | mc_cmd pipe local/spark-logs/events/.keep
printf '' | mc_cmd pipe local/lakehouse/raw/.keep

for policy in spark-rw clickhouse-ro airflow-rw; do
  mc_cmd admin policy create local "$policy" "/minio/policies/$policy.json"
done

grant_identity() {
  user="$1"
  secret="$2"
  policy="$3"
  mc_cmd admin user add local "$user" "$secret"
  if ! mc_cmd admin user info local "$user" | grep -q "$policy"; then
    mc_cmd admin policy attach local "$policy" --user "$user"
  fi
  echo "identity $user -> $policy"
}

grant_identity "$MINIO_SPARK_ACCESS_KEY" "$MINIO_SPARK_SECRET_KEY" spark-rw
grant_identity "$MINIO_CLICKHOUSE_ACCESS_KEY" "$MINIO_CLICKHOUSE_SECRET_KEY" clickhouse-ro
grant_identity "$MINIO_AIRFLOW_ACCESS_KEY" "$MINIO_AIRFLOW_SECRET_KEY" airflow-rw

echo "minio bootstrap complete"
