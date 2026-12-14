ARG AIRFLOW_VERSION=3.3.1
ARG PYTHON_VERSION=3.12
ARG JAVA_IMAGE=eclipse-temurin:21-jre

FROM ${JAVA_IMAGE} AS java-runtime

FROM apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION}

ARG AIRFLOW_VERSION
ARG SPARK_VERSION=4.1.0
ARG MAVEN_REPO=https://repo1.maven.org/maven2

USER root
COPY --from=java-runtime /opt/java/openjdk /opt/java/openjdk
COPY build/fetch_s3a_jars.py build/requirements-python.txt /opt/build/
COPY spark/conf/spark-defaults.conf airflow/spark-conf/spark-env.sh /opt/airflow/spark-conf/
RUN chmod -R a+rX /opt/build /opt/airflow/spark-conf \
 && chmod 0755 /opt/airflow/spark-conf/spark-env.sh

USER airflow

ENV JAVA_HOME=/opt/java/openjdk \
    SPARK_CONF_DIR=/opt/airflow/spark-conf \
    PYSPARK_PYTHON=python3
ENV PATH=${JAVA_HOME}/bin:${PATH}

RUN pip install --no-cache-dir \
      "apache-airflow==${AIRFLOW_VERSION}" \
      "pyspark==${SPARK_VERSION}" \
      "pyspark-client==${SPARK_VERSION}" \
      apache-airflow-providers-apache-spark \
      clickhouse-connect \
      -r /opt/build/requirements-python.txt \
 && python /opt/build/fetch_s3a_jars.py \
      "$(python -c 'import os, pyspark; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')" \
      "${MAVEN_REPO}"
