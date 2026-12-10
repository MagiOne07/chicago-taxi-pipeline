FROM apache/airflow:2.10.5-python3.11

ARG PYSPARK_VERSION=3.5.3
ARG DELTA_VERSION=3.2.1

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl procps \
    && rm -rf /var/lib/apt/lists/*

# JAVA_HOME differs per arch (amd64/arm64); a stable symlink keeps ENV arch-agnostic
RUN ln -s "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /opt/java
ENV JAVA_HOME=/opt/java

USER airflow
COPY docker/airflow/requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt pyspark==${PYSPARK_VERSION}

# Spark client (driver runs here, executors on the spark-worker) - same Spark/Python versions as docker/spark
ENV SPARK_HOME=/home/airflow/.local/lib/python3.11/site-packages/pyspark
ENV PATH="${SPARK_HOME}/bin:${PATH}"
ENV PYSPARK_PYTHON=python3

RUN curl -fsSL -o ${SPARK_HOME}/jars/delta-spark_2.12-${DELTA_VERSION}.jar \
        https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/${DELTA_VERSION}/delta-spark_2.12-${DELTA_VERSION}.jar \
    && curl -fsSL -o ${SPARK_HOME}/jars/delta-storage-${DELTA_VERSION}.jar \
        https://repo1.maven.org/maven2/io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar

COPY docker/spark/spark-defaults.conf ${SPARK_HOME}/conf/spark-defaults.conf
