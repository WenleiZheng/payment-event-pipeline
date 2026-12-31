FROM apache/airflow:2.10.5-python3.12
USER root
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl \
 && rm -rf /var/lib/apt/lists/* && mkdir -p /opt/jars /opt/lake && chown -R airflow:0 /opt/lake
# Spark's Kafka connector, fetched at build time so that runs need no network.
RUN cd /opt/jars && M=https://repo1.maven.org/maven2 \
 && curl -sfLO $M/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.5/spark-sql-kafka-0-10_2.12-3.5.5.jar \
 && curl -sfLO $M/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.5/spark-token-provider-kafka-0-10_2.12-3.5.5.jar \
 && curl -sfLO $M/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
 && curl -sfLO $M/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar
USER airflow
RUN pip install --no-cache-dir "apache-airflow==2.10.5" pyspark==3.5.5 confluent-kafka==2.8.0 pytest==8.3.5
ENV PYTHONPATH=/opt/app/src LAKE=/opt/lake KAFKA=kafka:9092 AIRFLOW__CORE__LOAD_EXAMPLES=False
