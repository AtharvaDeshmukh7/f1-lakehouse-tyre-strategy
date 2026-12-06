# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 16_openf1_gold_tyre_strategy
# MAGIC Gold layer for tyre strategy.
# MAGIC
# MAGIC | Table | Grain |
# MAGIC |---|---|
# MAGIC | `fact_lap` | one row per driver, lap and race |
# MAGIC | `dim_driver`, `dim_race`, `dim_compound` | context |
# MAGIC | `agg_tyre_degradation` | one row per race and compound |
# MAGIC | `agg_pit_loss` | one row per race |
# MAGIC | `recommended_pit_window` | one row per race and dry compound |
# MAGIC
# MAGIC **Notes:** the slope is an observed raw proxy and is not fuel-corrected.
# MAGIC The pit window is descriptive: it shows the stint lengths drivers actually ran.

# COMMAND ----------

from pyspark.sql import functions as F, Window

GOLD = "f1.gold"

# COMMAND ----------

# fact_lap: finest grain, so the clean-lap definition can always be recalculated

silver_laps = spark.table("f1.silver.openf1_laps")

fact_lap = silver_laps.select(
    "session_key", "driver_number", "lap_number", "stint_number",
    "compound", "tyre_age", "lap_time_sec",
    "is_clean_lap", "is_pit_in_lap", "is_pit_out_lap", "is_neutralised",
)

(fact_lap.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true").saveAsTable(f"{GOLD}.fact_lap"))

print("fact_lap rows:", spark.table(f"{GOLD}.fact_lap").count())

# COMMAND ----------

# dim_race: one row per race (cancelled races excluded)

sessions = spark.table("f1.bronze.openf1_sessions")

dim_race = (
    sessions
    .filter((F.col("session_name") == "Race") & (F.col("is_cancelled") == False))
    .select(
        F.col("session_key").cast("int").alias("session_key"),
        F.col("meeting_key").cast("int").alias("meeting_key"),
        F.col("year").cast("int").alias("season"),
        "country_name", "location", "circuit_short_name",
        F.to_timestamp("date_start").alias("race_start"))
    .dropDuplicates(["session_key"])
)

(dim_race.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true").saveAsTable(f"{GOLD}.dim_race"))

print("dim_race rows:", spark.table(f"{GOLD}.dim_race").count())

# COMMAND ----------

# dim_driver: one row per season and driver number, so a team change in a later season keeps its history

season_of_session = sessions.select(
    F.col("session_key").cast("int").alias("session_key"),
    F.col("year").cast("int").alias("season"))

dim_driver = (
    spark.table("f1.bronze.openf1_drivers")
    .select(
        F.col("session_key").cast("int").alias("session_key"),
        F.col("driver_number").cast("int").alias("driver_number"),
        "full_name", "name_acronym", "team_name", "country_code")
    .join(season_of_session, "session_key")
    .select("season", "driver_number", "full_name", "name_acronym", "team_name", "country_code")
    .dropDuplicates(["season", "driver_number"])
)

(dim_driver.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true").saveAsTable(f"{GOLD}.dim_driver"))

print("dim_driver rows:", spark.table(f"{GOLD}.dim_driver").count())

# COMMAND ----------

# dim_compound: five values, so it is defined here instead of read from a source

dim_compound = spark.createDataFrame(
    [("SOFT", "DRY"), ("MEDIUM", "DRY"), ("HARD", "DRY"),
     ("INTERMEDIATE", "WET"), ("WET", "WET")],
    ["compound", "tyre_category"])

(dim_compound.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true").saveAsTable(f"{GOLD}.dim_compound"))

# COMMAND ----------

# agg_tyre_degradation: slope of lap time against tyre age, clean laps only.
# Observed raw proxy. Fuel burn can push the slope negative.

fact     = spark.table(f"{GOLD}.fact_lap")
dim_race = spark.table(f"{GOLD}.dim_race")

agg_tyre_degradation = (
    fact.filter(F.col("is_clean_lap"))
        .groupBy("session_key", "compound")
        .agg(
            F.count("*").alias("clean_laps"),
            F.regr_slope("lap_time_sec", "tyre_age").alias("degradation_sec_per_lap"),
            F.avg("lap_time_sec").alias("avg_lap_time_sec"),
            F.avg("tyre_age").alias("avg_tyre_age"))
        .filter(F.col("clean_laps") >= 30)
        .join(dim_race.select("session_key", "season", "circuit_short_name", "country_name"),
              "session_key", "left")
)

(agg_tyre_degradation.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true").saveAsTable(f"{GOLD}.agg_tyre_degradation"))

print("agg_tyre_degradation rows:", spark.table(f"{GOLD}.agg_tyre_degradation").count())

# COMMAND ----------

# agg_pit_loss: (in-lap + out-lap) minus two normal laps, per stop, then the median per race.
# Stops under safety car, VSC or red flag are excluded. Losses outside 10-60 s are treated as outliers
# (an assumed cap). Races with fewer than 5 measured stops are dropped.

base = (fact.filter(F.col("is_clean_lap"))
            .groupBy("session_key", "driver_number")
            .agg(F.expr("percentile_approx(lap_time_sec, 0.5)").alias("median_clean_lap")))

valid = (~F.col("is_neutralised")) & F.col("lap_time_sec").isNotNull()

in_lap = (fact.filter(F.col("is_pit_in_lap") & valid)
              .select("session_key", "driver_number", "lap_number",
                      F.col("lap_time_sec").alias("in_lap_time")))

# the out-lap is the lap after the in-lap, so its lap number is shifted back by 1
out_lap = (fact.filter(F.col("is_pit_out_lap") & valid)
               .select("session_key", "driver_number",
                       (F.col("lap_number") - 1).alias("lap_number"),
                       F.col("lap_time_sec").alias("out_lap_time")))

stops = (
    in_lap.join(out_lap, ["session_key", "driver_number", "lap_number"])
          .join(base, ["session_key", "driver_number"])
          .withColumn("pit_loss_sec",
              F.col("in_lap_time") + F.col("out_lap_time") - 2 * F.col("median_clean_lap"))
          .filter(F.col("pit_loss_sec").between(10, 60))
)

agg_pit_loss = (
    stops.groupBy("session_key")
         .agg(F.expr("percentile_approx(pit_loss_sec, 0.5)").alias("median_pit_loss_sec"),
              F.count("*").alias("stops_measured"))
         .filter(F.col("stops_measured") >= 5)
         .join(dim_race.select("session_key", "season", "circuit_short_name", "country_name"),
               "session_key", "left")
)

(agg_pit_loss.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true").saveAsTable(f"{GOLD}.agg_pit_loss"))

print("agg_pit_loss rows:", spark.table(f"{GOLD}.agg_pit_loss").count())

# COMMAND ----------

# recommended_pit_window: stint lengths drivers actually ran per race and dry compound.
# Excluded: each driver's last stint (ends because the race ends), stints that ended under a
# safety car / VSC / red flag, wet compounds, and stints shorter than 5 laps (assumed minimum).

stints = (
    fact.filter(F.col("compound").isin("SOFT", "MEDIUM", "HARD"))
        .groupBy("session_key", "driver_number", "stint_number", "compound")
        .agg(F.count("*").alias("stint_laps"),
             F.max_by("is_neutralised", "lap_number").alias("ended_under_neutral"))
)

w_driver = Window.partitionBy("session_key", "driver_number")

stints = (
    stints
    .withColumn("last_stint", F.max("stint_number").over(w_driver))
    .filter(F.col("stint_number") < F.col("last_stint"))
    .filter(~F.col("ended_under_neutral"))
    .filter(F.col("stint_laps") >= 5)
)

window_df = (
    stints.groupBy("session_key", "compound")
          .agg(F.count("*").alias("stints_observed"),
               F.expr("percentile_approx(stint_laps, 0.25)").alias("stint_p25"),
               F.expr("percentile_approx(stint_laps, 0.5)").alias("stint_median"),
               F.expr("percentile_approx(stint_laps, 0.75)").alias("stint_p75"))
          .filter(F.col("stints_observed") >= 5)
)

deg  = spark.table(f"{GOLD}.agg_tyre_degradation").select("session_key", "compound", "degradation_sec_per_lap")
pit  = spark.table(f"{GOLD}.agg_pit_loss").select("session_key", "median_pit_loss_sec")
race = spark.table(f"{GOLD}.dim_race").select("session_key", "season", "circuit_short_name", "country_name")

recommended = (
    window_df
    .join(deg,  ["session_key", "compound"], "left")
    .join(pit,  "session_key", "left")
    .join(race, "session_key", "left")
    .withColumn("confidence",
        F.when(F.col("stints_observed") >= 15, "high")
         .when(F.col("stints_observed") >= 8,  "medium")
         .otherwise("low"))
)

(recommended.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true").saveAsTable(f"{GOLD}.recommended_pit_window"))

# COMMAND ----------

# Check: p25 <= median <= p75 in every row, and see the final table

result = spark.table(f"{GOLD}.recommended_pit_window")
bad = result.filter(~((F.col("stint_p25") <= F.col("stint_median")) &
                      (F.col("stint_median") <= F.col("stint_p75")))).count()
print("recommended_pit_window rows:", result.count(), "| rows out of order:", bad)

display(result.select(
    "circuit_short_name", "compound", "stints_observed",
    "stint_p25", "stint_median", "stint_p75",
    "degradation_sec_per_lap", "median_pit_loss_sec", "confidence")
    .orderBy("circuit_short_name", "compound"))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) FROM f1.gold.recommended_pit_window;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT compound, stints_observed, stint_p25, stint_median, stint_p75
# MAGIC FROM f1.gold.recommended_pit_window
# MAGIC WHERE circuit_short_name = 'Zandvoort';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) FROM f1.gold.dim_driver;
