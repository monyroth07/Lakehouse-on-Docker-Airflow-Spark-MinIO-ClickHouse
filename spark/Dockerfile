ARG PYTHON_VERSION=3.12
ARG SPARK_BASE_IMAGE=apache/spark:4.1.0-scala2.13-java21-python3-ubuntu
ARG JAVA_IMAGE=eclipse-temurin:21-jre

FROM ${SPARK_BASE_IMAGE} AS spark-dist
FROM ${JAVA_IMAGE} AS java-runtime

FROM python:${PYTHON_VERSION}-slim-bookworm

ARG MAVEN_REPO=https://repo1.maven.org/maven2
ARG SPARK_UID=185

ENV JAVA_HOME=/opt/java/openjdk \
    SPARK_HOME=/opt/spark \
    PYSPARK_PYTHON=python3 \
    PYTHONUNBUFFERED=1
ENV PATH=${SPARK_HOME}/bin:${SPARK_HOME}/sbin:${JAVA_HOME}/bin:${PATH}

RUN groupadd --gid ${SPARK_UID} spark \
 && useradd --uid ${SPARK_UID} --gid spark --create-home --shell /bin/bash spark

COPY --from=java-runtime /opt/java/openjdk ${JAVA_HOME}
COPY --from=spark-dist /opt/spark ${SPARK_HOME}
COPY build/fetch_s3a_jars.py build/requirements-python.txt /tmp/build/

RUN pip install --no-cache-dir -r /tmp/build/requirements-python.txt \
 && python /tmp/build/fetch_s3a_jars.py "${SPARK_HOME}/jars" "${MAVEN_REPO}" \
 && rm -rf /tmp/build \
 && mkdir -p ${SPARK_HOME}/conf ${SPARK_HOME}/work ${SPARK_HOME}/logs ${SPARK_HOME}/work-dir \
 && chown -R spark:spark ${SPARK_HOME}/work ${SPARK_HOME}/logs ${SPARK_HOME}/work-dir

COPY spark/conf/spark-defaults.conf spark/conf/spark-env.sh ${SPARK_HOME}/conf/
RUN chmod 0755 ${SPARK_HOME}/conf/spark-env.sh

USER spark
WORKDIR ${SPARK_HOME}/work-dir

CMD ["spark-class", "org.apache.spark.deploy.master.Master"]
