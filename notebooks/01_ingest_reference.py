# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Collect the data
# MAGIC This notebook downloads files and saves them, untouched, into the landing folder.
# MAGIC
# MAGIC | Source | What it tells us |
# MAGIC |---|---|
# MAGIC | TfL station footfall | How many people tapped in and out of each rail station, per day |
# MAGIC | TfL BikePoint | Where each cycle docking station is and how many docks it has |
# MAGIC | TfL line status | Which Tube lines are disrupted right now |
# MAGIC | Open-Meteo | Daily weather in central London |
# MAGIC | GOV.UK | Bank holidays |
# MAGIC
# MAGIC **Cycle journey CSVs are the sixth source.** Upload those by hand into `landing/cycle`.
# MAGIC
# MAGIC If a download fails (Free Edition only allows some websites), open the printed link
# MAGIC in your browser, save the file and upload it to the printed folder.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("env", "dev")
dbutils.widgets.text("start_date", "2025-05-01")
dbutils.widgets.text("end_date", "2025-05-31")
catalog = dbutils.widgets.get("catalog")
env = dbutils.widgets.get("env")
start_date = dbutils.widgets.get("start_date")
end_date = dbutils.widgets.get("end_date")
landing = f"/Volumes/{catalog}/ltl_{env}_bronze/landing"

# COMMAND ----------

from datetime import datetime, timezone
import requests

# The time is part of the file name so we can build a history of line status snapshots
now = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M")

sources = {
    f"{landing}/footfall/stationfootfall_2025_2026.csv":
        "https://content.tfl.gov.uk/stationfootfall-2025-2026.csv",
    f"{landing}/bikepoints/bikepoints.json":
        "https://api.tfl.gov.uk/BikePoint",
    f"{landing}/line_status/line_status_{now}.json":
        "https://api.tfl.gov.uk/Line/Mode/tube/Status",
    f"{landing}/weather/weather_{start_date}_{end_date}.json": (
        "https://archive-api.open-meteo.com/v1/archive?latitude=51.51&longitude=-0.13"
        f"&start_date={start_date}&end_date={end_date}"
        "&daily=temperature_2m_max,temperature_2m_min,precipitation_sum,wind_speed_10m_max"
        "&timezone=Europe%2FLondon"
    ),
    f"{landing}/holidays/bank_holidays.json":
        "https://www.gov.uk/bank-holidays.json",
}

for path, url in sources.items():
    try:
        response = requests.get(url, timeout=120)
        response.raise_for_status()
        with open(path, "wb") as f:
            f.write(response.content)
        print("Saved", path)
    except Exception as error:
        print(f"FAILED ({type(error).__name__}).\n  Open: {url}\n  Upload as: {path}")
