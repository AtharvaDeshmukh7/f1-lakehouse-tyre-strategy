# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 13_openf1_bronze_functions
# MAGIC Settings and helper functions for OpenF1 ingestion.
# MAGIC
# MAGIC **Definitions only.** `%run` executes every cell in a notebook, so nothing is loaded here.

# COMMAND ----------

import time
import requests
import pandas as pd
from datetime import datetime
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

# COMMAND ----------

# Settings

BASE_URL       = "https://api.openf1.org/v1"
SESSIONS_TABLE = "f1.bronze.openf1_sessions"
LOG_TABLE      = "f1.bronze.openf1_load_log"

ENDPOINTS = {
    "laps":         "f1.bronze.openf1_laps",
    "stints":       "f1.bronze.openf1_stints",
    "pit":          "f1.bronze.openf1_pit",
    "drivers":      "f1.bronze.openf1_drivers",
    "race_control": "f1.bronze.openf1_race_control",
}

# COMMAND ----------

# API call: a 404 means "no data for this session", so it returns an empty list

def fetch_openf1(endpoint, params):
    r = requests.get(f"{BASE_URL}/{endpoint}", params=params, timeout=30)
    if r.status_code == 404:
        return []
    r.raise_for_status()
    return r.json()

# COMMAND ----------

# Records -> Spark DataFrame. Bronze keeps every column as a string:
# mixed and null values break Spark type inference, and Silver does the casting.
# List and dict columns (for example segments_sector_*) are dropped.

def to_bronze_df(records):
    pdf = pd.DataFrame(records)
    if pdf.empty:
        return None

    nested_cols = [c for c in pdf.columns
                   if pdf[c].apply(lambda v: isinstance(v, (list, dict))).any()]
    pdf = pdf.drop(columns=nested_cols)

    pdf  = pdf.astype(object).where(pd.notnull(pdf), None)
    rows = [[None if v is None else str(v) for v in r]
            for r in pdf.itertuples(index=False)]

    schema = StructType([StructField(c, StringType(), True) for c in pdf.columns])
    return (spark.createDataFrame(rows, schema)
                 .withColumn("ingested_at", F.lit(datetime.now().isoformat())))

# COMMAND ----------

# Load log = the incremental watermark per endpoint and session.
# LOADED and NO_DATA count as done. FAILED sessions are retried on the next run.

def loaded_sessions(endpoint):
    if not spark.catalog.tableExists(LOG_TABLE):
        return set()
    rows = (spark.table(LOG_TABLE)
                 .filter(f"endpoint = '{endpoint}' AND status IN ('LOADED', 'NO_DATA')")
                 .select("session_key").collect())
    return {r.session_key for r in rows}


def log_load(endpoint, session_key, status, rows, error=None):
    (spark.createDataFrame(
        [(endpoint, str(session_key), status, int(rows), error, datetime.now().isoformat())],
        "endpoint string, session_key string, status string, rows int, error string, logged_at string")
          .write.format("delta").mode("append").saveAsTable(LOG_TABLE))

# COMMAND ----------

# Load one endpoint for every session that is not done yet

def load_endpoint(endpoint, session_keys):
    table      = ENDPOINTS[endpoint]
    todo       = [k for k in session_keys if k not in loaded_sessions(endpoint)]
    rows_added = 0

    for key in todo:
        try:
            records = fetch_openf1(endpoint, {"session_key": key})
            df      = to_bronze_df(records)

            if df is None:
                log_load(endpoint, key, "NO_DATA", 0)
            else:
                n = df.count()
                (df.write.format("delta").mode("append")
                   .option("mergeSchema", "true").saveAsTable(table))
                log_load(endpoint, key, "LOADED", n)
                rows_added += n

            time.sleep(0.5)  # stay under the API rate limit

        except Exception as e:
            log_load(endpoint, key, "FAILED", 0, str(e)[:500])
            print(f"FAILED {endpoint} session {key}: {e}")

    return len(todo), rows_added
