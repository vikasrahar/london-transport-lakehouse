# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 00 - Setup
# MAGIC This prepares the workspace before any data arrives:
# MAGIC - three schemas, one for each medallion layer (bronze, silver, gold)
# MAGIC - one "landing" folder where raw files are dropped
# MAGIC
# MAGIC It is safe to run as many times as you like.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("env", "dev")
catalog = dbutils.widgets.get("catalog")
env = dbutils.widgets.get("env")

# COMMAND ----------

for layer in ["bronze", "silver", "gold"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.ltl_{env}_{layer}")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.ltl_{env}_bronze.landing")

# COMMAND ----------

landing = f"/Volumes/{catalog}/ltl_{env}_bronze/landing"
for folder in ["cycle", "footfall", "bikepoints", "line_status", "weather", "holidays"]:
    dbutils.fs.mkdirs(f"{landing}/{folder}")

print("Upload files under:", landing)