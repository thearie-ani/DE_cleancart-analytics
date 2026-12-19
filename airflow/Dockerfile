# CleanCart Analytics — Custom Apache Airflow 3 Image
# Extends Airflow 3.3.2 (modern React UI, Python 3.13) with Java (for PySpark local[*]) and ETL packages.
FROM apache/airflow:3.3.2

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        default-jre-headless \
        procps \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java
ENV PATH="${JAVA_HOME}/bin:${PATH}"

USER airflow
COPY requirements-airflow.txt /tmp/requirements-airflow.txt
RUN pip install --no-cache-dir -r /tmp/requirements-airflow.txt
