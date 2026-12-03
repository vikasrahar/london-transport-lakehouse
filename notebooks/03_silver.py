# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03 - Silver: clean it up
# MAGIC Here the data becomes trustworthy:
# MAGIC - old and new TfL column names are mapped to one set of names
# MAGIC - text is turned into real dates and numbers
# MAGIC - duplicates are removed
# MAGIC - broken rows are set aside in a **quarantine** table with the reason, not silently deleted

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("env", "dev")
catalog = dbutils.widgets.get("catalog")
env = dbutils.widgets.get("env")
bronze = f"{catalog}.ltl_{env}_bronze"
silver = f"{catalog}.ltl_{env}_silver"

# COMMAND ----------

raw = spark.table(f"{bronze}.cycle_journeys")


def first_of(*names):
    """Take the first of these columns that exists and has a value."""
    present = [F.col(n) for n in names if n in raw.columns]
    return F.coalesce(*present) if present else F.lit(None).cast("string")


def parse_time(column):
    formats = ["yyyy-MM-dd HH:mm", "yyyy-MM-dd HH:mm:ss", "dd/MM/yyyy HH:mm",
               "dd/MM/yyyy HH:mm:ss", "M/d/yyyy h:mm:ss a"]
    return F.coalesce(*[F.try_to_timestamp(column, F.lit(f)) for f in formats])


def to_long(column):
    return column.try_cast("long")


# New layout stores milliseconds, old layout stores seconds
duration_ms = to_long(first_of("total_duration_ms"))
duration_s = to_long(first_of("duration"))

typed = raw.select(
    first_of("number", "rental_id").alias("journey_id"),
    parse_time(first_of("start_date")).alias("started_at"),
    parse_time(first_of("end_date")).alias("ended_at"),
    first_of("start_station_number", "startstation_id").alias("start_station_id"),
    F.trim(first_of("start_station", "startstation_name")).alias("start_station_name"),
    first_of("end_station_number", "endstation_id").alias("end_station_id"),
    F.trim(first_of("end_station", "endstation_name")).alias("end_station_name"),
    first_of("bike_number", "bike_id").alias("bike_id"),
    first_of("bike_model").alias("bike_model"),
    F.coalesce(F.floor(duration_ms / 1000), duration_s).alias("duration_seconds"),
    "_source_file",
)

# COMMAND ----------

latest = Window.partitionBy("journey_id").orderBy(F.col("_source_file").desc())
deduped = (typed.withColumn("_rank", F.row_number().over(latest))
                .filter((F.col("_rank") == 1) | F.col("journey_id").isNull())
                .drop("_rank"))

reason = (F.when(F.col("journey_id").isNull(), "missing journey id")
           .when(F.col("started_at").isNull(), "bad start time")
           .when(F.col("start_station_id").isNull(), "missing start station")
           .when(F.col("duration_seconds").isNull() | (F.col("duration_seconds") <= 0), "bad duration"))
checked = deduped.withColumn("reject_reason", reason)


def save(df, table):
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{silver}.{table}")
    print(table, spark.table(f"{silver}.{table}").count(), "rows")


save(checked.filter("reject_reason IS NULL").drop("reject_reason"), "journeys")
save(checked.filter("reject_reason IS NOT NULL"), "journeys_quarantine")

# COMMAND ----------

weather = spark.table(f"{bronze}.weather_daily").select(
    F.col("date").cast("date").alias("date"),
    *[F.col(c).cast("double").alias(c) for c in ["temp_max_c", "temp_min_c", "rain_mm", "wind_max_kmh"]],
).dropDuplicates(["date"])
save(weather, "weather_daily")

holidays = spark.table(f"{bronze}.bank_holidays").select(
    F.col("date").cast("date").alias("date"), F.col("title").alias("holiday_name")
).dropDuplicates(["date"])
save(holidays, "bank_holidays")

# COMMAND ----------

footfall = spark.table(f"{bronze}.station_footfall").select(
    F.try_to_timestamp(F.col("traveldate"), F.lit("yyyyMMdd")).cast("date").alias("date"),
    F.trim("station").alias("station_name"),
    F.col("entrytapcount").try_cast("long").alias("entries"),
    F.col("exittapcount").try_cast("long").alias("exits"),
).filter("date IS NOT NULL AND station_name IS NOT NULL AND entries >= 0 AND exits >= 0"
).dropDuplicates(["date", "station_name"])
save(footfall, "station_footfall")

bikepoints = spark.table(f"{bronze}.bikepoints").select(
    "bikepoint_id", "terminal_name", "name",
    F.col("lat").try_cast("double").alias("latitude"),
    F.col("lon").try_cast("double").alias("longitude"),
    F.col("docks").try_cast("int").alias("docks"),
).dropDuplicates(["bikepoint_id"])
save(bikepoints, "bikepoints")

line_status = spark.table(f"{bronze}.line_status").select(
    F.try_to_timestamp("snapshot_at", F.lit("yyyyMMdd'T'HHmm")).alias("snapshot_at"),
    "line_id", "line_name",
    F.col("severity").try_cast("int").alias("severity"),
    "status", "reason",
).dropDuplicates(["snapshot_at", "line_id", "status", "reason"])
save(line_status, "line_status")

# COMMAND ----------

journey_count = spark.table(f"{silver}.journeys").count()
assert journey_count > 0, "No valid journeys: check the quarantine table for reasons"
display(spark.table(f"{silver}.journeys_quarantine").groupBy("reject_reason").count())