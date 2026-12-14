#!/usr/bin/env bash
export AWS_ACCESS_KEY_ID="${SPARK_S3_ACCESS_KEY:-}"
export AWS_SECRET_ACCESS_KEY="${SPARK_S3_SECRET_KEY:-}"
export AWS_REGION="${SPARK_S3_REGION:-us-east-1}"
export PYSPARK_PYTHON="${PYSPARK_PYTHON:-python3}"
export SPARK_LOCAL_HOSTNAME="$(python3 -c 'import socket; print(socket.gethostbyname(socket.gethostname()))')"
