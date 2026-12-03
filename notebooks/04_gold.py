# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 04 - Gold: answer business questions
# MAGIC Gold is arranged as a **star schema**: *fact* tables hold things that happened,
# MAGIC *dimension* tables describe them (when, where, what the weather was).
# MAGIC
# MAGIC The business rules are listed in `docs/business_rules.md`. The numbers behind them
# MAGIC are set in one place below, so they are easy to change and explain.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("env", "dev")
catalog = dbutils.widgets.get("catalog")
env = dbutils.widgets.get("env")
silver = f"{catalog}.ltl_{env}_silver"
gold = f"{catalog}.ltl_{env}_gold"

MIN_SECONDS = 60              # shorter hires are treated as false starts
MAX_SECONDS = 24 * 60 * 60    # longer hires are treated as docking faults
PEAK_HOURS = [7, 8, 9, 16, 17, 18]
RAINY_MM = 1.0
HEAVY_RAIN_MM = 5.0
MILD_C = 10
WARM_C = 20
COMPLETE_DAY_SHARE = 0.10     # a day needs at least this share of the median day's journeys
GOOD_SEVERITIES = [10, 18]    # TfL codes for "Good Service" and "No Issues"


def save(df, table):
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{gold}.{table}")
    print(table, spark.table(f"{gold}.{table}").count(), "rows")


def date_key(column):
    """2025-05-01 -> 20250501"""
    return F.date_format(column, "yyyyMMdd").cast("int")


def station_code(column):
    """Make station codes comparable: drop stray quotes and leading zeros."""
    return F.regexp_replace(F.regexp_replace(F.trim(column), "'", ""), "^0+", "")

# COMMAND ----------

# MAGIC %md ## Dimensions

# COMMAND ----------

journeys = (spark.table(f"{silver}.journeys")
            .withColumn("date", F.to_date("started_at"))
            .withColumn("start_code", station_code(F.col("start_station_id")))
            .withColumn("end_code", station_code(F.col("end_station_id"))))
footfall = spark.table(f"{silver}.station_footfall")
status = spark.table(f"{silver}.line_status").withColumn("date", F.to_date("snapshot_at"))

# dim_date: an unbroken calendar covering the journeys and the status snapshots
first_day = journeys.agg(F.min("date")).first()[0]
last_day = max(journeys.agg(F.max("date")).first()[0], status.agg(F.max("date")).first()[0])
calendar = spark.sql(f"SELECT explode(sequence(DATE'{first_day}', DATE'{last_day}')) AS date")

dim_date = (calendar.join(spark.table(f"{silver}.bank_holidays"), "date", "left")
    .withColumn("date_key", date_key("date"))
    .withColumn("year", F.year("date"))
    .withColumn("month", F.month("date"))
    .withColumn("month_name", F.date_format("date", "MMMM"))
    .withColumn("day_name", F.date_format("date", "EEEE"))
    .withColumn("day_type",
                F.when(F.col("holiday_name").isNotNull(), "Bank holiday")
                 .when(F.dayofweek("date").isin(1, 7), "Weekend")
                 .otherwise("Weekday")))
save(dim_date, "dim_date")

# COMMAND ----------

# dim_station: one row per cycle docking station, with its location from BikePoint
seen = (journeys.select(F.col("start_code").alias("station_code"),
                        F.col("start_station_name").alias("station_name"), "started_at")
        .unionByName(journeys.select(F.col("end_code").alias("station_code"),
                                     F.col("end_station_name").alias("station_name"), "started_at"))
        .filter("station_code IS NOT NULL AND station_code != ''"))
newest = Window.partitionBy("station_code").orderBy(F.col("started_at").desc(), "station_name")
stations = (seen.withColumn("_rank", F.row_number().over(newest))
            .filter("_rank = 1").select("station_code", "station_name"))

locations = (spark.table(f"{silver}.bikepoints")
             .withColumn("station_code", station_code(F.col("terminal_name")))
             .select("station_code", "latitude", "longitude", "docks")
             .dropDuplicates(["station_code"]))

save(stations.join(locations, "station_code", "left")
     .withColumn("station_key", F.xxhash64("station_code"))
     .withColumn("has_location", F.col("latitude").isNotNull()), "dim_station")

# COMMAND ----------

save(footfall.select("station_name").distinct()
     .withColumn("rail_station_key", F.xxhash64("station_name")), "dim_rail_station")

save(status.select("line_id", "line_name").dropDuplicates(["line_id"])
     .withColumn("line_key", F.xxhash64("line_id")), "dim_line")

dim_weather = (spark.table(f"{silver}.weather_daily")
    .withColumn("date_key", date_key("date"))
    .withColumn("rain_band",
                F.when(F.col("rain_mm").isNull(), "Unknown")
                 .when(F.col("rain_mm") < RAINY_MM, "Dry")
                 .when(F.col("rain_mm") < HEAVY_RAIN_MM, "Light rain")
                 .otherwise("Heavy rain"))
    .withColumn("temperature_band",
                F.when(F.col("temp_max_c").isNull(), "Unknown")
                 .when(F.col("temp_max_c") < MILD_C, "Cold")
                 .when(F.col("temp_max_c") < WARM_C, "Mild")
                 .otherwise("Warm")))
save(dim_weather, "dim_weather")

# COMMAND ----------

# MAGIC %md ## Facts

# COMMAND ----------

# fact_journey: one row per genuine hire
valid = journeys.filter(F.col("duration_seconds").between(MIN_SECONDS, MAX_SECONDS))
print("Journeys excluded by the duration rule:", journeys.count() - valid.count())

day_type = spark.table(f"{gold}.dim_date").select("date", "day_type")
fact_journey = (valid.join(day_type, "date", "left").select(
    "journey_id",
    date_key("date").alias("date_key"),
    F.hour("started_at").alias("start_hour"),
    F.xxhash64("start_code").alias("start_station_key"),
    # Hires with no recorded end station get an empty key
    F.when(F.col("end_code") != "", F.xxhash64("end_code")).alias("end_station_key"),
    "bike_model",
    "duration_seconds",
    ((F.col("day_type") == "Weekday") & F.hour("started_at").isin(PEAK_HOURS)).alias("is_peak"),
    F.coalesce(F.col("start_code") == F.col("end_code"), F.lit(False)).alias("is_round_trip"),
    F.upper(F.coalesce("bike_model", F.lit(""))).contains("EBIKE").alias("is_ebike"),
))
save(fact_journey, "fact_journey")

# COMMAND ----------

# fact_station_footfall: one row per rail station per day, limited to days we have cycle data
cycle_days = journeys.select("date").distinct()
save(footfall.join(cycle_days, "date", "left_semi").select(
    date_key("date").alias("date_key"),
    F.xxhash64("station_name").alias("rail_station_key"),
    "entries", "exits",
), "fact_station_footfall")

# fact_line_status: one row per line status message per snapshot
save(status.select(
    date_key("date").alias("date_key"),
    "snapshot_at",
    F.xxhash64("line_id").alias("line_key"),
    "severity", "status", "reason",
    (~F.col("severity").isin(GOOD_SEVERITIES)).alias("is_disrupted"),
), "fact_line_status")

# COMMAND ----------

# MAGIC %md ## Daily summary for reporting

# COMMAND ----------

cycling = spark.table(f"{gold}.fact_journey").groupBy("date_key").agg(
    F.count("*").alias("journeys"),
    F.round(F.avg("duration_seconds") / 60, 1).alias("avg_minutes"))
rail = spark.table(f"{gold}.fact_station_footfall").groupBy("date_key").agg(
    F.sum("entries").alias("rail_entries"), F.sum("exits").alias("rail_exits"))

summary = (cycling.join(spark.table(f"{gold}.dim_date"), "date_key", "left")
           .join(spark.table(f"{gold}.dim_weather").drop("date"), "date_key", "left")
           .join(rail, "date_key", "left"))

# Files often contain a few stray journeys from neighbouring days; do not average those
median_day = summary.approxQuantile("journeys", [0.5], 0.001)[0]
save(summary.withColumn("is_complete_day", F.col("journeys") >= COMPLETE_DAY_SHARE * median_day),
     "daily_summary")

# COMMAND ----------

# Safety checks: stop here if the star schema is broken
for table, key in [("dim_date", "date_key"), ("dim_station", "station_key"),
                   ("dim_rail_station", "rail_station_key"), ("dim_weather", "date_key"),
                   ("dim_line", "line_key")]:
    df = spark.table(f"{gold}.{table}")
    assert df.count() == df.select(key).distinct().count(), f"{table}.{key} is not unique"

orphans = spark.table(f"{gold}.fact_journey").join(
    spark.table(f"{gold}.dim_station"),
    F.col("start_station_key") == F.col("station_key"), "left_anti").count()
assert orphans == 0, f"{orphans} journeys point to a missing station"

missing = spark.table(f"{gold}.daily_summary").filter("is_complete_day AND temp_max_c IS NULL").count()
if missing:
    print(f"WARNING: {missing} days have no weather. Re-run notebook 01 with matching dates.")
display(spark.table(f"{gold}.daily_summary").orderBy("date"))