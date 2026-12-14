# Databricks notebook source
df = spark.read.parquet("/Volumes/workspace/taxi_project/raw_files/yellow_tripdata_2024-01.parquet")
print(df.count())
df.printSchema()
display(df.limit(10))

# COMMAND ----------

base = "/Volumes/workspace/taxi_project/raw_files/"

(spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "parquet")
    .option("cloudFiles.schemaLocation", base + "_schema/bronze_trips")
    .option("pathGlobFilter", "yellow_tripdata_*.parquet")
    .load(base)
    .selectExpr("*", "_metadata.file_name AS source_file", "current_timestamp() AS ingested_at")
  .writeStream
    .option("checkpointLocation", base + "_checkpoint/bronze_trips")
    .trigger(availableNow=True)
    .toTable("workspace.taxi_project.bronze_trips"))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT source_file, COUNT(*) AS rows
# MAGIC FROM workspace.taxi_project.bronze_trips
# MAGIC GROUP BY source_file
# MAGIC ORDER BY source_file;

# COMMAND ----------

from pyspark.sql import functions as F

bronze = spark.table("workspace.taxi_project.bronze_trips")

# Validation rules
valid_cond = (
    (F.col("fare_amount") > 0) &
    (F.col("trip_distance") > 0) &
    (F.col("tpep_dropoff_datetime") > F.col("tpep_pickup_datetime")) &
    (F.col("passenger_count").between(1, 6)) &
    (F.col("PULocationID").isNotNull()) &
    (F.col("DOLocationID").isNotNull()) &
    (F.col("tpep_pickup_datetime") >= "2024-01-01") &
    (F.col("tpep_pickup_datetime") < "2024-04-01")
)

silver = (bronze.filter(valid_cond)
    .dropDuplicates(["VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID", "DOLocationID", "total_amount"])
    .withColumn("trip_minutes", (F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime")) / 60)
    .withColumn("pickup_date", F.to_date("tpep_pickup_datetime"))
    .withColumn("pickup_hour", F.hour("tpep_pickup_datetime")))

rejected = bronze.filter(~valid_cond | valid_cond.isNull())

silver.write.mode("overwrite").saveAsTable("workspace.taxi_project.silver_trips")
rejected.write.mode("overwrite").saveAsTable("workspace.taxi_project.rejected_trips")

print("Bronze:", bronze.count())
print("Silver:", spark.table("workspace.taxi_project.silver_trips").count())
print("Rejected:", spark.table("workspace.taxi_project.rejected_trips").count())

# COMMAND ----------

from pyspark.sql import functions as F

silver = spark.table("workspace.taxi_project.silver_trips")

# Zone lookup (the CSV you uploaded)
zones = (spark.read.option("header", True).option("inferSchema", True)
    .csv("/Volumes/workspace/taxi_project/raw_files/taxi_zone_lookup.csv"))

# Gold 1: daily revenue
(silver.groupBy("pickup_date")
    .agg(F.count("*").alias("total_trips"),
         F.round(F.sum("total_amount"), 2).alias("total_revenue"),
         F.round(F.avg("trip_distance"), 2).alias("avg_distance"),
         F.round(F.avg("tip_amount"), 2).alias("avg_tip"))
    .write.mode("overwrite").saveAsTable("workspace.taxi_project.gold_daily_revenue"))

# Gold 2: trips by hour of day
(silver.groupBy("pickup_hour")
    .agg(F.count("*").alias("total_trips"),
         F.round(F.avg("total_amount"), 2).alias("avg_fare"))
    .orderBy("pickup_hour")
    .write.mode("overwrite").saveAsTable("workspace.taxi_project.gold_hourly_trips"))

# Gold 3: busiest pickup zones
(silver.join(zones, silver.PULocationID == zones.LocationID, "left")
    .groupBy("Borough", "Zone")
    .agg(F.count("*").alias("total_trips"),
         F.round(F.sum("total_amount"), 2).alias("total_revenue"))
    .orderBy(F.desc("total_trips"))
    .write.mode("overwrite").saveAsTable("workspace.taxi_project.gold_top_zones"))

display(spark.table("workspace.taxi_project.gold_top_zones").limit(10))

# COMMAND ----------

# 1. Table history: every change is recorded
display(spark.sql("DESCRIBE HISTORY workspace.taxi_project.bronze_trips"))

# 2. Time travel: read the table as it was at version 0
v0 = spark.sql("SELECT COUNT(*) AS rows FROM workspace.taxi_project.bronze_trips VERSION AS OF 0")
display(v0)

# 3. Constraint: the database itself now blocks bad fares
spark.sql("""
ALTER TABLE workspace.taxi_project.silver_trips
ADD CONSTRAINT fare_positive CHECK (fare_amount > 0)
""")
print("Constraint added")# 1. Table history: every change is recorded
display(spark.sql("DESCRIBE HISTORY workspace.taxi_project.bronze_trips"))

# 2. Time travel: read the table as it was at version 0
v0 = spark.sql("SELECT COUNT(*) AS rows FROM workspace.taxi_project.bronze_trips VERSION AS OF 0")
display(v0)

# 3. Constraint: the database itself now blocks bad fares
spark.sql("""
ALTER TABLE workspace.taxi_project.silver_trips
ADD CONSTRAINT fare_positive CHECK (fare_amount > 0)
""")
print("Constraint added")

# COMMAND ----------

display(dbutils.fs.ls("/Volumes/workspace/taxi_project/raw_files/"))

# COMMAND ----------

base = "/Volumes/workspace/taxi_project/raw_files/"

(spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "parquet")
    .option("cloudFiles.schemaLocation", base + "_schema/bronze_trips")
    .option("pathGlobFilter", "yellow_tripdata_*.parquet")
    .load(base)
    .selectExpr("*", "_metadata.file_name AS source_file", "current_timestamp() AS ingested_at")
  .writeStream
    .option("checkpointLocation", base + "_checkpoint/bronze_trips")
    .trigger(availableNow=True)
    .toTable("workspace.taxi_project.bronze_trips"))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT source_file, COUNT(*) AS rows
# MAGIC FROM workspace.taxi_project.bronze_trips
# MAGIC GROUP BY source_file
# MAGIC ORDER BY source_file;
# MAGIC

# COMMAND ----------

from pyspark.sql import functions as F

bronze = spark.table("workspace.taxi_project.bronze_trips")

# file பெயரில் இருந்து மாதத்தை எடுக்கிறோம் (எ.கா. 2024-04)
file_month = F.regexp_extract("source_file", r"(\d{4}-\d{2})", 1)

valid_cond = (
    (F.col("fare_amount") > 0) &
    (F.col("trip_distance") > 0) &
    (F.col("tpep_dropoff_datetime") > F.col("tpep_pickup_datetime")) &
    (F.col("passenger_count").between(1, 6)) &
    (F.col("PULocationID").isNotNull()) &
    (F.col("DOLocationID").isNotNull()) &
    (F.date_format("tpep_pickup_datetime", "yyyy-MM") == file_month)
)

silver = (bronze.filter(valid_cond)
    .dropDuplicates(["VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID", "DOLocationID", "total_amount"])
    .withColumn("trip_minutes", (F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime")) / 60)
    .withColumn("pickup_date", F.to_date("tpep_pickup_datetime"))
    .withColumn("pickup_hour", F.hour("tpep_pickup_datetime")))

rejected = bronze.filter(~F.coalesce(valid_cond, F.lit(False)))

silver.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.taxi_project.silver_trips")
rejected.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.taxi_project.rejected_trips")

print("Bronze:", bronze.count())
print("Silver:", spark.table("workspace.taxi_project.silver_trips").count())
print("Rejected:", spark.table("workspace.taxi_project.rejected_trips").count())