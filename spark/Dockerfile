FROM apache/spark:4.0.1-python3

USER root
# Kafka source/sink for Structured Streaming (Apache 2.0) and its runtime deps, baked in so
# the job never downloads from Maven at startup. zstd-jni already ships with Spark.
RUN cd /opt/spark/jars && for j in \
      org/apache/spark/spark-sql-kafka-0-10_2.13/4.0.1/spark-sql-kafka-0-10_2.13-4.0.1.jar \
      org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.0.1/spark-token-provider-kafka-0-10_2.13-4.0.1.jar \
      org/apache/kafka/kafka-clients/3.9.1/kafka-clients-3.9.1.jar \
      org/apache/commons/commons-pool2/2.12.0/commons-pool2-2.12.0.jar; do \
      curl -fsSLO "https://repo1.maven.org/maven2/$j"; done \
 && pip install --no-cache-dir "confluent-kafka>=2.6,<3" \
 && mkdir -p /checkpoints /opt/app && chown spark:spark /checkpoints

COPY pipeline.py /opt/app/pipeline.py
USER spark

CMD ["/opt/spark/bin/spark-submit", "--master", "local[4]", "--driver-memory", "1g", "/opt/app/pipeline.py"]
