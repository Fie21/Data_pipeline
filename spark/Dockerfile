FROM apache/spark:3.5.0

USER root

# Install Python dependencies
RUN pip3 install --no-cache-dir \
    pyspark==3.5.0 \
    psycopg2-binary==2.9.9 \
    python-dotenv==1.0.0

# Kafka connector JARs for Spark
RUN curl -fsSL -o /opt/spark/jars/spark-sql-kafka.jar \
    https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.0/spark-sql-kafka-0-10_2.12-3.5.0.jar && \
    curl -fsSL -o /opt/spark/jars/spark-token-provider-kafka.jar \
    https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.0/spark-token-provider-kafka-0-10_2.12-3.5.0.jar && \
    curl -fsSL -o /opt/spark/jars/kafka-clients.jar \
    https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.0/kafka-clients-3.4.0.jar && \
    curl -fsSL -o /opt/spark/jars/commons-pool2.jar \
    https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.12.0/commons-pool2-2.12.0.jar && \
    curl -fsSL -o /opt/spark/jars/postgresql.jar \
    https://jdbc.postgresql.org/download/postgresql-42.7.1.jar

COPY spark_streaming.py /opt/spark-app/

WORKDIR /opt/spark-app
CMD ["spark-submit", "--master", "local[*]", "spark_streaming.py"]