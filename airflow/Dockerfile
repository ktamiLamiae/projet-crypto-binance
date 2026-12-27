# Récupérer Spark, Java et les jars Delta/S3A/Kafka depuis l'image du projet
FROM lakehouse-spark:3.5.1 AS spark

# Même version de Python que les workers Spark
FROM apache/airflow:2.9.3-python3.10

USER root
COPY --from=spark /opt/spark /opt/spark
COPY --from=spark /opt/java/openjdk /opt/java/openjdk

RUN apt-get update \
    && apt-get install -y --no-install-recommends procps \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV SPARK_HOME=/opt/spark
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="${SPARK_HOME}/bin:${JAVA_HOME}/bin:${PATH}"

ARG AIRFLOW_VERSION=2.9.3
ARG PYTHON_VERSION=3.10

USER airflow

RUN pip install --no-cache-dir \
    "apache-airflow-providers-apache-spark==4.8.2" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt" \
    && pip install --no-cache-dir "mlflow-skinny==2.14.1"

# Mêmes versions que dans l'image Spark
RUN pip install --no-cache-dir \
    "apache-airflow==${AIRFLOW_VERSION}" \
    "numpy==1.24.4" \
    "great_expectations==1.25.0"