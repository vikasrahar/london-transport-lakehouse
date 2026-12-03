# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 05 - Report: KPIs, charts and findings
# MAGIC Reads the gold tables, draws the charts and writes the results into `README.md`,
# MAGIC so the GitHub page shows what the project found. Every number comes from your data.
# MAGIC
# MAGIC After running it, **commit and push** to publish the update.

# COMMAND ----------

import os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("env", "dev")
catalog = dbutils.widgets.get("catalog")
env = dbutils.widgets.get("env")
gold = f"{catalog}.ltl_{env}_gold"

# This notebook sits in <repo>/notebooks, so the repo is one folder up
repo = os.path.dirname(os.getcwd())
assert os.path.exists(f"{repo}/README.md"), "Run this notebook from inside the Git folder"
os.makedirs(f"{repo}/docs/images", exist_ok=True)

# COMMAND ----------

daily = (spark.table(f"{gold}.daily_summary").filter("is_complete_day")
         .orderBy("date").toPandas())
trips = spark.table(f"{gold}.fact_journey").join(
    spark.table(f"{gold}.daily_summary").filter("is_complete_day").select("date_key", "day_type"), "date_key")

totals = trips.agg(
    F.count("*").alias("journeys"),
    F.percentile_approx("duration_seconds", 0.5).alias("median_seconds"),
    F.avg(F.col("is_ebike").cast("int")).alias("ebike_share"),
).first()
peak_share = trips.filter("day_type = 'Weekday'").agg(F.avg(F.col("is_peak").cast("int"))).first()[0]

by_hour = trips.groupBy("day_type", "start_hour").count().toPandas()
top_docks = (trips.groupBy(F.col("start_station_key").alias("station_key")).count()
             .join(spark.table(f"{gold}.dim_station"), "station_key")
             .orderBy(F.desc("count"), "station_name").limit(10).toPandas())
top_rail = (spark.table(f"{gold}.fact_station_footfall")
            .join(spark.table(f"{gold}.daily_summary").filter("is_complete_day").select("date_key"), "date_key")
            .groupBy("rail_station_key").agg(F.sum(F.col("entries") + F.col("exits")).alias("taps"))
            .join(spark.table(f"{gold}.dim_rail_station"), "rail_station_key")
            .orderBy(F.desc("taps"), "station_name").limit(10).toPandas())

# COMMAND ----------

BLUE, GREY = "#1f5fbf", "#9aa5b1"


def finish(figure, name):
    figure.tight_layout()
    figure.savefig(f"{repo}/docs/images/{name}.png", dpi=130)
    display(figure)
    plt.close(figure)


fig, (top, bottom) = plt.subplots(2, 1, figsize=(9, 5.5), sharex=True, height_ratios=[3, 1])
top.plot(daily["date"], daily["journeys"], color=BLUE, marker="o", markersize=3)
top.set_title("Cycle hires per day, with rainfall")
top.set_ylabel("Journeys")
top.set_ylim(bottom=0)
bottom.bar(daily["date"], daily["rain_mm"], color=GREY)
bottom.set_ylabel("Rain (mm)")
fig.autofmt_xdate()
finish(fig, "daily_journeys")

days_per_type = daily.groupby("day_type").size()
fig, ax = plt.subplots(figsize=(9, 4))
for kind, group in by_hour.groupby("day_type"):
    hourly = group.set_index("start_hour")["count"].reindex(range(24), fill_value=0)
    ax.plot(hourly.index, hourly / days_per_type[kind], label=kind)
ax.set_title("Average hires by hour of day")
ax.set_xlabel("Hour")
ax.set_ylabel("Journeys per day")
ax.legend()
finish(fig, "hourly_pattern")

for data, value, title, name in [
    (top_docks, "count", "Busiest cycle docking stations (hires started)", "top_docks"),
    (top_rail, "taps", "Busiest rail stations (entry and exit taps)", "top_rail"),
]:
    fig, ax = plt.subplots(figsize=(9, 4.5))
    ax.barh(data["station_name"][::-1], data[value][::-1], color=BLUE)
    ax.set_title(title)
    finish(fig, name)

# COMMAND ----------

def average(frame):
    return frame["journeys"].mean()


def compare(label_a, a, label_b, b):
    """Say how two groups of days differ, and how many days each is based on."""
    if len(a) == 0 or len(b) == 0:
        return f"- Not enough data yet to compare {label_a} with {label_b}."
    change = (average(a) - average(b)) / average(b)
    direction = "more" if change >= 0 else "fewer"
    return (f"- {label_a.capitalize()} averaged **{abs(change):.0%} {direction}** hires than {label_b} "
            f"({average(a):,.0f} vs {average(b):,.0f}; {len(a)} vs {len(b)} days).")


weekdays = daily[daily["day_type"] == "Weekday"]
findings = [
    # Weather is compared on weekdays only, so weekends do not distort the result
    compare("rainy weekdays", weekdays[weekdays["rain_mm"] >= 1.0],
            "dry weekdays", weekdays[weekdays["rain_mm"] < 1.0]),
    compare("weekend days", daily[daily["day_type"] == "Weekend"], "weekdays", weekdays),
    compare("bank holidays", daily[daily["day_type"] == "Bank holiday"], "weekdays", weekdays),
]
if peak_share is not None:
    findings.append(f"- **{peak_share:.0%}** of weekday hires started in peak hours.")

kpis = [
    ("Period", f"{daily['date'].min()} to {daily['date'].max()} ({len(daily)} days)"),
    ("Total hires", f"{totals['journeys']:,}"),
    ("Average hires per day", f"{average(daily):,.0f}"),
    ("Median hire length", f"{totals['median_seconds'] / 60:.0f} minutes"),
    ("E-bike share", f"{totals['ebike_share']:.0%}"),
    ("Busiest docking station", top_docks["station_name"].iloc[0]),
    ("Busiest rail station", top_rail["station_name"].iloc[0] if len(top_rail) else "No data"),
]

results = "\n".join(
    ["### Key numbers", "", "| KPI | Value |", "|---|---|"]
    + [f"| {k} | {v} |" for k, v in kpis]
    + ["", "### Findings", ""] + findings
    + ["", "These are patterns in a short period, not proof of cause.", "",
       "### Charts", ""]
    + [f"![{n.replace('_', ' ')}](docs/images/{n}.png)\n"
       for n in ["daily_journeys", "hourly_pattern", "top_docks", "top_rail"]]
)

# Only the text between the two markers is replaced
START, END = "<!-- RESULTS START -->", "<!-- RESULTS END -->"
with open(f"{repo}/README.md") as f:
    readme = f.read()
before, rest = readme.split(START)
after = rest.split(END)[1]
with open(f"{repo}/README.md", "w") as f:
    f.write(f"{before}{START}\n{results}\n{END}{after}")
print(results)