# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02 - Bronze: keep what we received
# MAGIC Think of bronze as a photocopy of the source files. We do **not** fix anything here.
# MAGIC We only add which file each row came from and when it was loaded.
# MAGIC
# MAGIC The tables are rebuilt from all landed files each time, so re-running never doubles the data.

# COMMAND ----------

import json
import re
from functools import reduce
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("env", "dev")
catalog = dbutils.widgets.get("catalog")
env = dbutils.widgets.get("env")
landing = f"/Volumes/{catalog}/ltl_{env}_bronze/landing"
bronze = f"{catalog}.ltl_{env}_bronze"

# COMMAND ----------

def clean_name(name):
    """'Total duration (ms)' -> 'total_duration_ms'. Delta dislikes spaces and brackets."""
    return re.sub(r"[^0-9a-z]+", "_", name.strip().lower()).strip("_")


def list_files(folder, suffix):
    files = [f.path for f in dbutils.fs.ls(f"{landing}/{folder}") if f.name.lower().endswith(suffix)]
    if not files:
        raise FileNotFoundError(f"No {suffix} files in {landing}/{folder}")
    return sorted(files)


def save(df, table):
    (df.withColumn("_loaded_at", F.current_timestamp())
       .write.mode("overwrite").option("overwriteSchema", "true")
       .saveAsTable(f"{bronze}.{table}"))
    print(table, spark.table(f"{bronze}.{table}").count(), "rows")

# COMMAND ----------

def load_csv_folder(folder, table):
    # Each file is read on its own because the column layout can differ between files
    frames = []
    for path in list_files(folder, ".csv"):
        df = spark.read.option("header", True).option("quote", '"').option("escape", '"').csv(path)
        df = df.toDF(*[clean_name(c) for c in df.columns])
        frames.append(df.withColumn("_source_file", F.lit(path)))
    save(reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), frames), table)


load_csv_folder("cycle", "cycle_journeys")
load_csv_folder("footfall", "station_footfall")

# COMMAND ----------

def read_json(path):
    with open(path.replace("dbfs:", "")) as f:
        return json.load(f)


weather_rows = []
for path in list_files("weather", ".json"):
    daily = read_json(path)["daily"]
    for i, day in enumerate(daily["time"]):
        values = [daily[k][i] for k in ["temperature_2m_max", "temperature_2m_min",
                                        "precipitation_sum", "wind_speed_10m_max"]]
        weather_rows.append([day] + [None if v is None else str(v) for v in values] + [path])

save(spark.createDataFrame(
    weather_rows,
    "date string, temp_max_c string, temp_min_c string, rain_mm string, wind_max_kmh string, _source_file string",
), "weather_daily")

# COMMAND ----------

holiday_rows = []
for path in list_files("holidays", ".json"):
    for event in read_json(path)["england-and-wales"]["events"]:
        holiday_rows.append((event["date"], event["title"], path))

save(spark.createDataFrame(holiday_rows, "date string, title string, _source_file string"), "bank_holidays")

# COMMAND ----------

bikepoint_rows = []
for path in list_files("bikepoints", ".json"):
    for point in read_json(path):
        extra = {p["key"]: p.get("value") for p in point.get("additionalProperties", [])}
        bikepoint_rows.append((point["id"], point["commonName"], extra.get("TerminalName"),
                               str(point["lat"]), str(point["lon"]), extra.get("NbDocks"), path))

save(spark.createDataFrame(
    bikepoint_rows,
    "bikepoint_id string, name string, terminal_name string, lat string, lon string, docks string, _source_file string",
), "bikepoints")

# COMMAND ----------

status_rows = []
for path in list_files("line_status", ".json"):
    snapshot = re.search(r"(\d{8}T\d{4})", path.split("/")[-1])
    if not snapshot:
        raise ValueError(f"Name this file like line_status_20261203T1100.json: {path}")
    for line in read_json(path):
        for status in line["lineStatuses"]:
            status_rows.append((snapshot.group(1), line["id"], line["name"], str(status["statusSeverity"]),
                                status["statusSeverityDescription"], status.get("reason"), path))

save(spark.createDataFrame(
    status_rows,
    "snapshot_at string, line_id string, line_name string, severity string, "
    "status string, reason string, _source_file string",
), "line_status")