FROM python:3.11-slim-bookworm

ARG PYSPARK_VERSION=3.5.3
ARG DELTA_VERSION=3.2.1

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl procps tini \
    && rm -rf /var/lib/apt/lists/*

# JAVA_HOME differs per arch (amd64/arm64); a stable symlink keeps ENV arch-agnostic
RUN ln -s "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /opt/java
ENV JAVA_HOME=/opt/java

RUN pip install --no-cache-dir pyspark==${PYSPARK_VERSION}

ENV SPARK_HOME=/usr/local/lib/python3.11/site-packages/pyspark
ENV PATH="${SPARK_HOME}/bin:${SPARK_HOME}/sbin:${PATH}"
ENV PYSPARK_PYTHON=python3

# Delta Lake (Spark 3.5 -> Delta 3.2.x)
RUN curl -fsSL -o ${SPARK_HOME}/jars/delta-spark_2.12-${DELTA_VERSION}.jar \
        https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/${DELTA_VERSION}/delta-spark_2.12-${DELTA_VERSION}.jar \
    && curl -fsSL -o ${SPARK_HOME}/jars/delta-storage-${DELTA_VERSION}.jar \
        https://repo1.maven.org/maven2/io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar

COPY spark-defaults.conf ${SPARK_HOME}/conf/spark-defaults.conf

WORKDIR /opt/spark-work
ENTRYPOINT ["tini", "--"]
