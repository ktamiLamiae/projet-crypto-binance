# Image Spark du projet : Spark 3.5.1 + Delta 3.1.0 + connecteur S3A.
# Les jars sont dans /opt/spark/jars pour être visibles par le driver,
# les exécuteurs ET le Spark Thrift Server (classloader système).
FROM spark:3.5.1-java17-python3

USER root

RUN set -eux; \
    cd /opt/spark/jars; \
    for url in \
      https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.1.0/delta-spark_2.12-3.1.0.jar \
      https://repo1.maven.org/maven2/io/delta/delta-storage/3.1.0/delta-storage-3.1.0.jar \
      https://repo1.maven.org/maven2/org/antlr/antlr4-runtime/4.9.3/antlr4-runtime-4.9.3.jar \
      https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
      https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
      https://repo1.maven.org/maven2/org/wildfly/openssl/wildfly-openssl/1.0.7.Final/wildfly-openssl-1.0.7.Final.jar \
      https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.1/spark-sql-kafka-0-10_2.12-3.5.1.jar \
      https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.1/spark-token-provider-kafka-0-10_2.12-3.5.1.jar \
      https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
      https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar; \
    do \
      curl -fsSL --retry 3 --retry-delay 2 -O "$url"; \
    done; \
    ls -lh delta-spark_2.12-3.1.0.jar hadoop-aws-3.3.4.jar aws-java-sdk-bundle-1.12.262.jar

# PySpark MLlib a besoin de numpy côté driver Python.
RUN pip3 install --no-cache-dir numpy==1.24.4
RUN python3 -m pip install --no-cache-dir great_expectations==1.25.0
# MLflow pour l'interface M3 (tracking + Model Registry).
RUN pip3 install --no-cache-dir "mlflow==2.14.1"

USER spark
