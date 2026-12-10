# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze (stream): Confluent Kafka `trips.raw` → Delta
# MAGIC Reads the replayed trip events and stores them **exactly as received**:
# MAGIC the JSON stays a string (`value_json`) with Kafka metadata alongside.
# MAGIC Parsing, deduplication and quarantining of bad records happen in Silver.
# MAGIC
# MAGIC Runs with `availableNow`: each run processes whatever is new in the topic, then stops.
# MAGIC Re-run it (or schedule it as a Job) while the producer is replaying to pick up new events.

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG = "workspace"
SCHEMA = "tlc_bronze"
CHECKPOINTS = f"/Volumes/{CATALOG}/{SCHEMA}/checkpoints"
STREAM_TABLE = f"{CATALOG}.{SCHEMA}.trips_stream"
TOPIC = "trips.raw"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Credentials
# MAGIC Uses the Databricks secret scope `confluent` (keys: `bootstrap_servers`, `api_key`, `api_secret`).
# MAGIC If secrets are not available on your workspace, it falls back to notebook widgets:
# MAGIC fill them in at the top of the notebook. Widget values are not saved in the notebook file,
# MAGIC but never paste real credentials into a cell or commit them.

# COMMAND ----------

def get_cred(key: str) -> str:
    try:
        return dbutils.secrets.get("confluent", key)
    except Exception:
        dbutils.widgets.text(key, "")
        value = dbutils.widgets.get(key)
        if not value:
            raise ValueError(f"No secret 'confluent/{key}' and the widget '{key}' is empty. Fill in the widget at the top of the notebook.")
        return value


bootstrap = get_cred("bootstrap_servers")
api_key = get_cred("api_key")
api_secret = get_cred("api_secret")

# Databricks requires the *shaded* login module class name
jaas = (
    "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required "
    f'username="{api_key}" password="{api_secret}";'
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stream: Kafka → Bronze Delta table

# COMMAND ----------

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", bootstrap)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .option("kafka.security.protocol", "SASL_SSL")
    .option("kafka.sasl.mechanism", "PLAIN")
    .option("kafka.sasl.jaas.config", jaas)
    .option("maxOffsetsPerTrigger", 500_000)
    .option("failOnDataLoss", "false")
    .load()
)

bronze = raw.select(
    F.col("key").cast("string").alias("kafka_key"),
    F.col("value").cast("string").alias("value_json"),
    F.col("topic"),
    F.col("partition"),
    F.col("offset"),
    F.col("timestamp").alias("kafka_timestamp"),
    F.current_timestamp().alias("_ingested_at"),
    F.lit("stream").alias("_source"),
)

query = (
    bronze.writeStream
    .option("checkpointLocation", f"{CHECKPOINTS}/trips_stream")
    .trigger(availableNow=True)
    .toTable(STREAM_TABLE)
)
query.awaitTermination()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validation

# COMMAND ----------

display(spark.sql(f"""
    SELECT
      count(*)                                                         AS total_rows,
      count(DISTINCT get_json_object(value_json, '$.event_id'))        AS distinct_event_ids,
      count_if(get_json_object(value_json, '$.event_id') IS NULL)      AS no_event_id_truncated_or_other,
      min(kafka_timestamp)                                             AS first_kafka_ts,
      max(kafka_timestamp)                                             AS last_kafka_ts
    FROM {STREAM_TABLE}
"""))

# COMMAND ----------

display(spark.sql(f"""
    SELECT partition, count(*) AS msgs, min(offset) AS min_offset, max(offset) AS max_offset
    FROM {STREAM_TABLE}
    GROUP BY partition
    ORDER BY partition
"""))

# COMMAND ----------

display(spark.table(STREAM_TABLE).orderBy(F.col("_ingested_at").desc()).limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reset (only if you need to reload from scratch)
# MAGIC Uncomment, run once, then re-run the notebook from the top.

# COMMAND ----------

# spark.sql(f"DROP TABLE IF EXISTS {STREAM_TABLE}")
# dbutils.fs.rm(f"{CHECKPOINTS}/trips_stream", True)