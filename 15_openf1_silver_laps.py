# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 15_openf1_silver_laps
# MAGIC Builds `f1.silver.openf1_laps`: every lap gets a compound and a tyre age, and is flagged as clean or not.
# MAGIC
# MAGIC Self-contained: it rebuilds Silver from Bronze each run, so a session restart only needs **Run all**.

# COMMAND ----------

from pyspark.sql import functions as F, Window

SILVER_TABLE = "f1.silver.openf1_laps"

# COMMAND ----------

# Step 1: cast types (Bronze stores everything as strings)

laps = spark.table("f1.bronze.openf1_laps").select(
    F.col("session_key").cast("int").alias("session_key"),
    F.col("driver_number").cast("int").alias("driver_number"),
    F.col("lap_number").cast("int").alias("lap_number"),
    F.to_timestamp("date_start").alias("lap_start_time"),
    F.col("lap_duration").cast("double").alias("lap_time_sec"),
    (F.col("is_pit_out_lap") == "True").alias("is_pit_out_lap"),
)

stints = spark.table("f1.bronze.openf1_stints").select(
    F.col("session_key").cast("int").alias("session_key"),
    F.col("driver_number").cast("int").alias("driver_number"),
    F.col("stint_number").cast("int").alias("stint_number"),
    F.col("lap_start").cast("int").alias("lap_start"),
    F.col("lap_end").cast("int").alias("lap_end"),
    F.col("compound"),
    F.col("tyre_age_at_start").cast("int").alias("tyre_age_at_start"),
)

# COMMAND ----------

# Step 2: extend each driver's last stint to the driver's final lap.
# OpenF1 ends the last stint a few laps early. No pit stop follows it,
# so those laps were run on the same tyres. Extended stints are flagged.

w_driver = Window.partitionBy("session_key", "driver_number")

driver_last_lap = (laps.groupBy("session_key", "driver_number")
                       .agg(F.max("lap_number").alias("driver_last_lap")))

stints_fixed = (
    stints
    .withColumn("max_stint_end", F.max("lap_end").over(w_driver))
    .join(driver_last_lap, ["session_key", "driver_number"], "left")
    .withColumn("is_extended",
        (F.col("lap_end") == F.col("max_stint_end")) &
        (F.col("driver_last_lap") > F.col("lap_end")))
    .withColumn("lap_end",
        F.when(F.col("is_extended"), F.col("driver_last_lap")).otherwise(F.col("lap_end")))
    .drop("max_stint_end", "driver_last_lap")
)

# COMMAND ----------

# Step 3: join laps to stints (range join on lap number), derive tyre age and flags

w_lap = Window.partitionBy("session_key", "driver_number").orderBy("lap_number")

silver_laps = (
    laps.alias("l")
    .join(
        stints_fixed.alias("s"),
        (F.col("l.session_key")    == F.col("s.session_key")) &
        (F.col("l.driver_number")  == F.col("s.driver_number")) &
        F.col("l.lap_number").between(F.col("s.lap_start"), F.col("s.lap_end")),
        "left")
    .select(
        "l.session_key", "l.driver_number", "l.lap_number", "l.lap_start_time",
        "l.lap_time_sec", "l.is_pit_out_lap",
        "s.stint_number", "s.compound", "s.is_extended",
        (F.col("s.tyre_age_at_start") + (F.col("l.lap_number") - F.col("s.lap_start"))).alias("tyre_age"))
    .withColumn("is_pit_in_lap",
        F.coalesce(F.lead("is_pit_out_lap").over(w_lap), F.lit(False)))
    .withColumn("is_lap1",         F.col("lap_number") == 1)
    .withColumn("is_missing_time", F.col("lap_time_sec").isNull())
    .withColumn("is_dry_compound", F.col("compound").isin("SOFT", "MEDIUM", "HARD"))
    .withColumn("is_clean_lap",
        ~F.col("is_lap1") & ~F.col("is_pit_out_lap") & ~F.col("is_pit_in_lap") &
        ~F.col("is_missing_time") & F.col("is_dry_compound"))
)

# COMMAND ----------

# Step 4: safety car, VSC and red flag periods from race control

rc = spark.table("f1.bronze.openf1_race_control")

events = (
    rc.filter((F.col("category") == "SafetyCar") | (F.col("flag") == "RED"))
      .select(
          F.col("session_key").cast("int").alias("session_key"),
          F.col("lap_number").cast("int").alias("lap_number"),
          F.to_timestamp("date").alias("ts"),
          "message")
      .withColumn("event_type",
          F.when(F.col("message").isin("SAFETY CAR DEPLOYED", "VIRTUAL SAFETY CAR DEPLOYED"), "START")
           .when(F.col("message") == "RED FLAG", "RED")
           .when(F.col("message").isin("SAFETY CAR IN THIS LAP", "VIRTUAL SAFETY CAR ENDING"), "END")
           .otherwise("OTHER"))
      .filter("event_type != 'OTHER'")
)

w_race = Window.partitionBy("session_key").orderBy("ts")

# A period runs from its start lap to the lap of the next event in that race.
# A red flag covers its own lap and the next one.
periods = (
    events
    .withColumn("next_lap", F.lead("lap_number").over(w_race))
    .filter(F.col("event_type").isin("START", "RED"))
    .withColumn("end_lap",
        F.when(F.col("event_type") == "RED", F.col("lap_number") + 1)
         .otherwise(F.coalesce(F.col("next_lap"), F.col("lap_number") + 1)))
    .select("session_key", F.col("lap_number").alias("start_lap"), "end_lap")
)

# One row per neutralised lap number. It applies to every driver in that race.
neutral_laps = (
    periods
    .withColumn("lap_number", F.explode(F.sequence("start_lap", "end_lap")))
    .select("session_key", "lap_number").distinct()
    .withColumn("is_neutralised", F.lit(True))
)

# COMMAND ----------

# Step 5: mark neutralised laps, update the clean flag, write Silver

silver_final = (
    silver_laps
    .join(neutral_laps, ["session_key", "lap_number"], "left")
    .withColumn("is_neutralised", F.coalesce(F.col("is_neutralised"), F.lit(False)))
    .withColumn("is_clean_lap",   F.col("is_clean_lap") & ~F.col("is_neutralised"))
)

(silver_final.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true").saveAsTable(SILVER_TABLE))

# COMMAND ----------

# Step 6: quality gate. The notebook stops here if Silver is wrong.

silver = spark.table(SILVER_TABLE)
total  = silver.count()

checks = {
    "row count matches Bronze laps": total == laps.count(),
    "every lap has a compound":      silver.filter(F.col("compound").isNull()).count() == 0,
    "lap key is unique":             silver.dropDuplicates(["session_key", "driver_number", "lap_number"]).count() == total,
}

for name, ok in checks.items():
    print(("PASS" if ok else "FAIL"), "-", name)

if not all(checks.values()):
    raise Exception("Silver quality gate failed")

display(silver.groupBy("is_neutralised", "is_clean_lap").count()
              .orderBy("is_neutralised", "is_clean_lap"))
