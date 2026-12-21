
# Récupérer Spark, Java et les jars Delta/S3A/Kafka depuis l'image du projet
FROM lakehouse-spark:3.5.1 AS spark

# Image Airflow avec Python 3.8
FROM apache/airflow:2.9.3-python3.8

USER root
# Copier Spark et Java
COPY --from=spark /opt/spark /opt/spark
COPY --from=spark /opt/java/openjdk /opt/java/openjdk

# Installer procps pour les commandes système Spark
RUN apt-get update \
    && apt-get install -y --no-install-recommends procps \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Configurer Java et Spark
ENV SPARK_HOME=/opt/spark
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="${SPARK_HOME}/bin:${JAVA_HOME}/bin:${PATH}"

# Dépendances Python
ARG AIRFLOW_VERSION=2.9.3
ARG PYTHON_VERSION=3.8

USER airflow


RUN pip install --no-cache-dir \
    "apache-airflow-providers-apache-spark==4.8.2" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt" \
    && pip install --no-cache-dir "mlflow-skinny==2.14.1"
