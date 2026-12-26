# Image du pipeline : Python 3.11 + Java 17 + PySpark 3.5 + Delta Lake 3.2 + connecteur Kafka.
FROM python:3.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 \
    JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps curl \
 && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Jars ajoutés directement dans PySpark : aucun téléchargement au démarrage (--packages inutile).
RUN set -e; JARS="$(python -c 'import pyspark, os; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')"; \
    M=https://repo1.maven.org/maven2; \
    for jar in \
      org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar \
      org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
      org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
      org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
      io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar \
      io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar ; do \
      curl -fsSL -o "$JARS/$(basename $jar)" "$M/$jar"; \
    done

WORKDIR /opt/pipeline
COPY app ./app
EXPOSE 4040
CMD ["python", "-m", "app.main"]
