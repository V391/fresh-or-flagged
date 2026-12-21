# Spark 4 with Delta, the closest local match to Databricks serverless. Used to test lakehouse/pipeline.py.
FROM python:3.12-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir --retries 10 --timeout 120 pyspark==4.0.1 delta-spark==4.0.0 pytest
RUN CONF="$(python -c 'import pyspark,os;print(os.path.dirname(pyspark.__file__))')/conf" && mkdir -p "$CONF" && printf '%s\n' \
  "spark.jars.packages io.delta:delta-spark_2.13:4.0.0" \
  "spark.jars.ivy /opt/ivy" \
  "spark.sql.extensions io.delta.sql.DeltaSparkSessionExtension" \
  "spark.sql.catalog.spark_catalog org.apache.spark.sql.delta.catalog.DeltaCatalog" \
  "spark.sql.shuffle.partitions 4" \
  "spark.sql.session.timeZone UTC" \
  "spark.databricks.delta.snapshotPartitions 2" \
  "spark.ui.showConsoleProgress false" \
  "spark.ui.enabled false" \
  "spark.driver.memory 2g" > "$CONF/spark-defaults.conf"
RUN python -c "from pyspark.sql import SparkSession as S; S.builder.master('local[1]').getOrCreate().range(1).count()"
ENV PYTHONDONTWRITEBYTECODE=1
WORKDIR /repo
CMD ["python", "-m", "pytest", "-q", "-p", "no:cacheprovider", "tests/test_lakehouse.py"]
