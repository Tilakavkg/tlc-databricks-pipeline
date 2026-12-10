# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze (batch): TLC HVFHV Parquet → Delta
# MAGIC Loads the September and October files from the landing Volume into `trips_batch`
# MAGIC using Auto Loader (incremental, tracks which files it has already read),
# MAGIC and loads the taxi zone lookup into `taxi_zones`.
# MAGIC
# MAGIC Bronze keeps the data as received. Cleaning and typing decisions happen in Silver.

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG = "workspace"
SCHEMA = "tlc_bronze"
LANDING = f"/Volumes/{CATALOG}/{SCHEMA}/landing"
CHECKPOINTS = f"/Volumes/{CATALOG}/{SCHEMA}/checkpoints"

TRIPS_TABLE = f"{CATALOG}.{SCHEMA}.trips_batch"
ZONES_TABLE = f"{CATALOG}.{SCHEMA}.taxi_zones"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Trips: Auto Loader, one-shot (`availableNow`)

# COMMAND ----------

trips = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "parquet")
    .option("cloudFiles.schemaLocation", f"{CHECKPOINTS}/trips_batch_schema")
    .load(f"{LANDING}/trips/")
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source", F.lit("batch"))
)

query = (
    trips.writeStream
    .option("checkpointLocation", f"{CHECKPOINTS}/trips_batch")
    .trigger(availableNow=True)
    .toTable(TRIPS_TABLE)
)
query.awaitTermination()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Zones: small reference table, simple overwrite

# COMMAND ----------

zones = (
    spark.read.option("header", True).option("inferSchema", True)
    .csv(f"{LANDING}/zones/taxi_zone_lookup.csv")
    .withColumn("_ingested_at", F.current_timestamp())
)
zones.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(ZONES_TABLE)
display(spark.table(ZONES_TABLE).limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validation: row counts must match what `inspect_data.py` printed locally

# COMMAND ----------

expected = {
    "fhvhv_tripdata_2025-09.parquet": 19_434_641,
    "fhvhv_tripdata_2025-10.parquet": 21_308_701,
}

actual = {
    r["f"]: r["n"]
    for r in spark.table(TRIPS_TABLE)
    .groupBy(F.regexp_extract("_source_file", r"[^/]+$", 0).alias("f"))
    .agg(F.count("*").alias("n"))
    .collect()
}

for f, exp in expected.items():
    got = actual.get(f, 0)
    print(f"{'OK      ' if got == exp else 'MISMATCH'} {f}: expected {exp:,}, got {got:,}")

# COMMAND ----------

# Rows Auto Loader could not fit into the inferred schema (should be 0)
rescued = spark.table(TRIPS_TABLE).filter(F.col("_rescued_data").isNotNull()).count()
print(f"rows with rescued data: {rescued:,}")

display(spark.table(TRIPS_TABLE).limit(5))
display(spark.sql(f"DESCRIBE TABLE {TRIPS_TABLE}"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reset (only if you need to reload from scratch)
# MAGIC Uncomment, run once, then re-run the notebook from the top.

# COMMAND ----------

# spark.sql(f"DROP TABLE IF EXISTS {TRIPS_TABLE}")
# dbutils.fs.rm(f"{CHECKPOINTS}/trips_batch", True)
# dbutils.fs.rm(f"{CHECKPOINTS}/trips_batch_schema", True)