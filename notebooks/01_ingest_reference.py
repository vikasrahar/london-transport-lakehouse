# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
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

# COMMAND ----------

# Cycle journeys: file names contain their dates, so read TfL's file list
# and download every file that overlaps start_date to end_date
import re
import xml.etree.ElementTree as ET
from datetime import date, datetime
from urllib.parse import quote
import requests

LIST_URL = "https://s3-eu-west-1.amazonaws.com/cycling.data.tfl.gov.uk/"
FILE_URL = "https://cycling.data.tfl.gov.uk/"
XML_NS = "{http://s3.amazonaws.com/doc/2006-03-01/}"


def list_cycle_files():
    params = {"list-type": "2", "prefix": "usage-stats/"}
    while True:
        response = requests.get(LIST_URL, params=params, timeout=60)
        response.raise_for_status()
        page = ET.fromstring(response.content)
        for key in page.iter(f"{XML_NS}Key"):
            yield key.text
        token = page.findtext(f"{XML_NS}NextContinuationToken")
        if not token:
            return
        params["continuation-token"] = token  # the list continues on another page


def file_date(text):
    """'01May2025' -> date(2025, 5, 1). Returns None if the date cannot be read.
    TfL's older file names are not consistent: some shorten or lengthen the month."""
    parts = re.fullmatch(r"(\d{2})([A-Za-z]+)(\d{2}|\d{4})", text)
    if not parts:
        return None
    day, word, year = parts.groups()
    word = word.lower()
    months = ["january", "february", "march", "april", "may", "june", "july",
              "august", "september", "october", "november", "december"]
    # 'fe', 'feb' and 'sept' each match one month; 'ju' matches two, so it is rejected
    matches = [number for number, name in enumerate(months, 1)
               if name.startswith(word) or word.startswith(name[:3])]
    if len(matches) != 1:
        return None
    try:
        return date(int(year) + (2000 if len(year) == 2 else 0), matches[0], int(day))
    except ValueError:
        return None


def overlaps(key, first, last):
    dates = re.search(r"JourneyDataExtract(\d{2}[A-Za-z]+\d{2,4})-(\d{2}[A-Za-z]+\d{2,4})\.csv$", key)
    if not dates:
        return False
    start, end = file_date(dates[1]), file_date(dates[2])
    if start is None or end is None:
        print("Skipped, unreadable date in file name:", key)
        return False
    return start <= last and end >= first


try:
    first, last = date.fromisoformat(start_date), date.fromisoformat(end_date)
    wanted = [key for key in list_cycle_files() if overlaps(key, first, last)]
    if not wanted:
        print("No cycle files match these dates")
    for key in wanted:
        response = requests.get(FILE_URL + quote(key), timeout=600)
        response.raise_for_status()
        name = key.split("/")[-1]
        with open(f"{landing}/cycle/{name}", "wb") as f:
            f.write(response.content)
        print("Saved", name)
except requests.RequestException as error:
    print(f"FAILED ({type(error).__name__}).\n  Download by hand from {FILE_URL}\n  Upload into: {landing}/cycle")