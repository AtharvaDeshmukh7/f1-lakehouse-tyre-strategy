# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 14_openf1_bronze_ingestion
# MAGIC Loads OpenF1 race sessions, then laps, stints, pit stops, drivers and race control into Bronze.
# MAGIC
# MAGIC Incremental: sessions that are already loaded are skipped, so re-running adds nothing.
# MAGIC To add a season, put it in `SEASONS` and run the notebook again.

# COMMAND ----------

# MAGIC %run ./13_openf1_bronze_functions

# COMMAND ----------

SEASONS = [2023]   # add 2024 later

# COMMAND ----------

# Step 1: race sessions (one row per race; sprints are excluded by session_name)

for season in SEASONS:
    sessions_pdf = pd.DataFrame(fetch_openf1("sessions", {"year": season, "session_name": "Race"}))
    df = spark.createDataFrame(sessions_pdf)

    if spark.catalog.tableExists(SESSIONS_TABLE):
        existing = [r.session_key for r in spark.table(SESSIONS_TABLE).select("session_key").collect()]
        if existing:
            df = df.filter(~F.col("session_key").isin(existing))

    new_count = df.count()
    (df.write.format("delta").mode("append")
       .option("mergeSchema", "true").saveAsTable(SESSIONS_TABLE))
    print(f"{season}: {len(sessions_pdf)} sessions found, {new_count} new")

# COMMAND ----------

# Step 2: sessions to process (cancelled races, such as Imola 2023, have no data)

session_keys = [
    str(r.session_key)
    for r in (spark.table(SESSIONS_TABLE)
                   .filter(F.col("year").isin(SEASONS) & (F.col("is_cancelled") == False))
                   .select("session_key").collect())
]
print("Sessions to process:", len(session_keys))

# COMMAND ----------

# Step 3: load every endpoint

for endpoint in ENDPOINTS:
    processed, rows_added = load_endpoint(endpoint, session_keys)
    print(f"{endpoint:<13} {processed:>3} sessions processed, {rows_added:>6} rows added")

# COMMAND ----------

# Check: the log should show only LOADED and NO_DATA. FAILED sessions are retried on the next run.

display(spark.sql(f"""
    SELECT endpoint, status, COUNT(*) AS sessions, SUM(rows) AS rows
    FROM {LOG_TABLE}
    GROUP BY endpoint, status
    ORDER BY endpoint, status
"""))

# COMMAND ----------

latest = (spark.table(LOG_TABLE)
          .filter(F.col("session_key").isin(session_keys))
          .groupBy("endpoint", "session_key")
          .agg(F.max_by("status", "logged_at").alias("status")))

failed = latest.filter("status = 'FAILED'").count()
if failed > 0:
    raise Exception(f"OpenF1 Bronze: {failed} endpoint/session loads FAILED")
print("OpenF1 Bronze OK: no failed loads")
