FROM apache/spark:3.5.7-scala2.12-java17-python3-ubuntu
USER root
RUN pip install --no-cache-dir redis==8.1.0 && mkdir -p /lake /opt/ivy /opt/spark/conf && echo "print('jars ready')" > /tmp/warm.py
RUN printf '%s\n' \
  "spark.jars.packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7,io.delta:delta-spark_2.12:3.3.2" \
  "spark.jars.ivy /opt/ivy" \
  "spark.sql.extensions io.delta.sql.DeltaSparkSessionExtension" \
  "spark.sql.catalog.spark_catalog org.apache.spark.sql.delta.catalog.DeltaCatalog" \
  "spark.databricks.delta.autoCompact.enabled true" \
  "spark.sql.shuffle.partitions 2" \
  "spark.scheduler.mode FAIR" \
  "spark.sql.session.timeZone UTC" \
  "spark.driver.memory 2g" > /opt/spark/conf/spark-defaults.conf
RUN /opt/spark/bin/spark-submit --master "local[1]" /tmp/warm.py
COPY src/ /app/
WORKDIR /app
ENV PYTHONUNBUFFERED=1
CMD ["/opt/spark/bin/spark-submit", "--master", "local[6]", "stream_job.py"]
