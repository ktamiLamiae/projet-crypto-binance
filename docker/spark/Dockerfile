# Image Spark du projet : Spark 3.5.1 + Delta 3.1.0 + connecteur S3A.
# Les jars sont dans /opt/spark/jars pour être visibles par le driver,
# les exécuteurs ET le Spark Thrift Server (classloader système).
FROM apache/spark:3.5.1

USER root

RUN set -eux; \
    cd /opt/spark/jars; \
    for url in \
      https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.1.0/delta-spark_2.12-3.1.0.jar \
      https://repo1.maven.org/maven2/io/delta/delta-storage/3.1.0/delta-storage-3.1.0.jar \
      https://repo1.maven.org/maven2/org/antlr/antlr4-runtime/4.9.3/antlr4-runtime-4.9.3.jar \
      https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
      https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
      https://repo1.maven.org/maven2/org/wildfly/openssl/wildfly-openssl/1.0.7.Final/wildfly-openssl-1.0.7.Final.jar; \
    do \
      curl -fsSL --retry 3 --retry-delay 2 -O "$url"; \
    done; \
    ls -lh delta-spark_2.12-3.1.0.jar hadoop-aws-3.3.4.jar aws-java-sdk-bundle-1.12.262.jar

# PySpark MLlib a besoin de numpy côté driver Python.
RUN pip3 install --no-cache-dir numpy==1.24.4

USER spark
