ARG BASE_TAG=3.5.5_1.8.1
FROM tabulario/spark-iceberg:${BASE_TAG}

ARG SCALA=2.12
ARG KAFKA_CLIENTS=3.4.1
ARG COMMONS_POOL2=2.11.1
ARG MVN=https://repo1.maven.org/maven2

RUN case "$SPARK_VERSION" in 3.5.*) echo "Spark $SPARK_VERSION OK";; \
      *) echo "Base image uses Spark $SPARK_VERSION; update the Kafka jar versions in spark/Dockerfile"; exit 1;; esac \
 && cd /opt/spark/jars \
 && curl -fsSLO ${MVN}/org/apache/spark/spark-sql-kafka-0-10_${SCALA}/${SPARK_VERSION}/spark-sql-kafka-0-10_${SCALA}-${SPARK_VERSION}.jar \
 && curl -fsSLO ${MVN}/org/apache/spark/spark-token-provider-kafka-0-10_${SCALA}/${SPARK_VERSION}/spark-token-provider-kafka-0-10_${SCALA}-${SPARK_VERSION}.jar \
 && curl -fsSLO ${MVN}/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS}/kafka-clients-${KAFKA_CLIENTS}.jar \
 && curl -fsSLO ${MVN}/org/apache/commons/commons-pool2/${COMMONS_POOL2}/commons-pool2-${COMMONS_POOL2}.jar

COPY requirements.txt /tmp/requirements-bus.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements-bus.txt

RUN mkdir -p /home/iceberg/bus-data /home/iceberg/notebooks/bus

RUN printf '\nspark.driver.memory 12g\nspark.master local[4]\nspark.sql.session.timeZone Asia/Ho_Chi_Minh\n' >> /opt/spark/conf/spark-defaults.conf
