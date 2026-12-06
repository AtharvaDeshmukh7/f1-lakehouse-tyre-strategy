# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# dependencies = [
#   "psycopg2-binary",
# ]
# ///
# MAGIC %md
# MAGIC # 12_master_orchestration
# MAGIC Runs the whole pipeline in order:
# MAGIC
# MAGIC 1. Bronze: API and S3 ingestion
# MAGIC 2. Silver: cleaning and typing
# MAGIC 3. Gold: aggregated tables
# MAGIC 4. SCD Type 2: driver nationality history
# MAGIC 5. OpenF1 tyre strategy: Bronze, Silver, Gold
# MAGIC
# MAGIC **Hard stop:** if a stage has a failure, the notebook raises an error and the next stage does not run.
# MAGIC Every stage is written to the PostgreSQL run log (`pipeline_logs`).

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

# MAGIC %run ./01_metadata_config

# COMMAND ----------

# MAGIC %run ./02_ingestion_functions

# COMMAND ----------

# MAGIC %run ./04_Audit_logging_postgres

# COMMAND ----------

# MAGIC %run ./05_schema_registry

# COMMAND ----------

# MAGIC %run ./07_silver_transformations

# COMMAND ----------

# MAGIC %run ./09_gold_transformations

# COMMAND ----------

# MAGIC %run ./11_scd_type2_drivers

# COMMAND ----------

from datetime import datetime

# Silver: entity -> (transform function, target table)
silver_entities = {
    "drivers":       (transform_drivers,       "f1.silver.drivers"),
    "constructors":  (transform_constructors,  "f1.silver.constructors"),
    "circuits":      (transform_circuits,      "f1.silver.circuits"),
    "races":         (transform_races,         "f1.silver.races"),
    "s3_races_data": (transform_s3_races,      "f1.silver.s3_races"),
}

# Gold: entity -> (transform function, target table)
gold_entities = {
    "driver_alltime_stats":      (transform_driver_alltime_stats,      "f1.gold.driver_alltime_stats"),
    "constructor_alltime_stats": (transform_constructor_alltime_stats, "f1.gold.constructor_alltime_stats"),
    "2023_circuit_summary":      (transform_2023_circuit_summary,      "f1.gold.circuit_summary_2023"),
}


def run_layer(layer_name, entities):
    """Transform and write every entity of a layer. Each one is logged to PostgreSQL.
    Raises an error at the end if any entity failed, so the next stage does not run."""
    failures = []

    for entity, (transform_func, table) in entities.items():
        start = datetime.now()
        try:
            df = transform_func()
            (df.write.format("delta").mode("overwrite")
               .option("overwriteSchema", "true").saveAsTable(table))
            row_count = df.count()

            print(f"SUCCESS: {entity} -> {table} ({row_count} rows)")
            log_run(entity, table, start, datetime.now(), "SUCCESS", row_count, None)

        except Exception as e:
            print(f"FAILED: {entity} - {e}")
            log_run(entity, table, start, datetime.now(), "FAILED", 0, str(e)[:500])
            failures.append(entity)

    if failures:
        raise Exception(f"{layer_name} failed for: {failures}")


def run_stage(name, path, timeout=3600):
    """Run another notebook as its own job and log the stage to PostgreSQL.
    If that notebook raises an error (for example the Silver quality gate), this raises too."""
    start = datetime.now()
    try:
        dbutils.notebook.run(path, timeout)
        log_run(name, path, start, datetime.now(), "SUCCESS", None, None)
    except Exception as e:
        log_run(name, path, start, datetime.now(), "FAILED", None, str(e)[:500])
        raise

# COMMAND ----------

pipeline_start = datetime.now()

print("=" * 60)
print("STARTING FULL PIPELINE RUN")
print("=" * 60)

# COMMAND ----------

# STAGE 1: BRONZE
# ingest_entity() catches its own errors and returns None on failure, so one failed source
# does not stop the others. The check after the loop then stops the pipeline.

print("\n--- STAGE 1: BRONZE INGESTION ---")

results = {c["entity"]: ingest_entity(c) for c in pipeline_config}

failed = [entity for entity, rows in results.items() if rows is None]
if failed:
    raise Exception(f"Bronze failed for: {failed}")

# COMMAND ----------

# STAGE 2: SILVER

print("\n--- STAGE 2: SILVER TRANSFORMATION ---")
run_layer("Silver", silver_entities)

# COMMAND ----------

# STAGE 3: GOLD

print("\n--- STAGE 3: GOLD TRANSFORMATION ---")
run_layer("Gold", gold_entities)

# COMMAND ----------

# STAGE 4: SCD TYPE 2 (drivers)
# First run creates the table. Later runs compare today's nationality with the current row.

print("\n--- STAGE 4: SCD TYPE 2 (DRIVERS) ---")

scd2_table = "f1.silver.drivers_scd2"
start = datetime.now()

try:
    if spark.catalog.tableExists(scd2_table):
        update_scd2()
    else:
        initialize_scd2()
    log_run("drivers_scd2", scd2_table, start, datetime.now(), "SUCCESS", None, None)

except Exception as e:
    log_run("drivers_scd2", scd2_table, start, datetime.now(), "FAILED", None, str(e)[:500])
    raise

# COMMAND ----------

# STAGE 5: OPENF1 TYRE STRATEGY
# Each notebook runs as its own job. The load is incremental, so a re-run adds nothing.

print("\n--- STAGE 5: OPENF1 TYRE STRATEGY ---")

run_stage("openf1_bronze", "./14_openf1_bronze_ingestion")
run_stage("openf1_silver", "./15_openf1_silver_laps")
run_stage("openf1_gold",   "./16_openf1_gold_tyre_strategy")

# COMMAND ----------

duration = (datetime.now() - pipeline_start).total_seconds()

print("\n" + "=" * 60)
print(f"PIPELINE COMPLETE: total time {duration:.2f} seconds")
print("=" * 60)

# COMMAND ----------

statements = [
    "COMMENT ON TABLE f1.gold.fact_lap IS 'One row per driver, lap and race (OpenF1, 2023). Finest grain, so the clean-lap rule can be recalculated'",
    "COMMENT ON TABLE f1.gold.agg_tyre_degradation IS 'Slope of lap time against tyre age per race and compound, clean laps only. Observed raw proxy, not fuel-corrected'",
    "COMMENT ON TABLE f1.gold.agg_pit_loss IS 'Median time lost per pit stop per race, from in-lap plus out-lap minus two normal laps'",
    "COMMENT ON TABLE f1.gold.recommended_pit_window IS 'Stint lengths drivers actually ran per race and dry compound (25th, 50th, 75th percentile). Descriptive, not an optimal-strategy model'",
    "ALTER TABLE f1.gold.agg_tyre_degradation ALTER COLUMN degradation_sec_per_lap COMMENT 'Seconds added per extra lap of tyre age. Can be negative because fuel burn hides tyre wear'",
    "ALTER TABLE f1.gold.recommended_pit_window ALTER COLUMN confidence COMMENT 'high = 15 or more stints, medium = 8 or more, otherwise low'",
]

for s in statements:
    try:
        spark.sql(s)
        print("OK    ", s[:70])
    except Exception as e:
        print("FAILED", s[:70], "|", str(e)[:150])

# COMMAND ----------

# MAGIC %sql
# MAGIC GRANT USE CATALOG ON CATALOG f1 TO `account users`

# COMMAND ----------

# MAGIC %sql
# MAGIC GRANT USE SCHEMA ON SCHEMA f1.gold TO `account users`

# COMMAND ----------

# MAGIC %sql
# MAGIC GRANT SELECT ON TABLE f1.gold.recommended_pit_window TO `account users`

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW GRANTS ON TABLE f1.gold.recommended_pit_window