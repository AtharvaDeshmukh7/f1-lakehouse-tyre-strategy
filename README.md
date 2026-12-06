# F1 Data Lakehouse: Tyre Strategy Analytics

A Databricks pipeline that loads F1 data from two REST APIs and an S3 CSV into Bronze, Silver and Gold Delta tables in Unity Catalog, and ends in a dashboard on tyre stint lengths and pit stop cost.

**Stack:** Databricks (serverless), PySpark, Delta Lake, Unity Catalog, PostgreSQL (Neon), AWS S3, Python

> This is a learning and portfolio project. It answers one question for the 2023 season: how long did drivers run each tyre, and what does a pit stop cost? It does not recommend what a team should do in a race.


## Architecture

```mermaid
flowchart LR
    subgraph SRC["Sources"]
        A1["Jolpica F1 API (2023)"]
        A2["S3 CSV (1950 onwards)"]
        A3["OpenF1 API (2023)"]
    end

    subgraph BRONZE["Bronze: raw"]
        B1["Reference tables"]
        B2["OpenF1 tables"]
    end

    subgraph SILVER["Silver: cleaned and typed"]
        S1["Reference tables"]
        S2["openf1_laps"]
    end

    subgraph GOLD["Gold: business ready"]
        G1["All-time driver and team stats"]
        G2["Star schema and tyre tables"]
    end

    A1 --> B1
    A2 --> B1
    A3 --> B2
    B1 --> S1
    B2 --> S2
    S1 --> G1
    S2 --> G2
    G2 --> D["Dashboard"]

    B1 -.-> R["Schema registry (Delta)"]
    B1 -.-> L[("PostgreSQL run log")]
    S1 -.-> L
    G1 -.-> L
    B2 -.-> LL["OpenF1 load log (Delta)"]
    S1 --> SCD["SCD Type 2: driver nationality"]
```

Solid arrows are the data flow. Dotted arrows are checks and logs that run alongside it.

## Run order

```mermaid
flowchart TD
    M["12_master_orchestration"] --> P1["Stage 1: Bronze ingestion"]
    P1 --> P2["Stage 2: Silver"]
    P2 --> P3["Stage 3: Gold"]
    P3 --> P4["Stage 4: SCD Type 2"]
    P4 --> P5["Stage 5: OpenF1 notebooks 14, 15, 16"]
    P1 -.->|"failure"| X["Run stops"]
    P2 -.->|"failure"| X
    P3 -.->|"failure"| X
    P5 -.->|"failure"| X
```

Each stage writes its result to the PostgreSQL run log. If a stage fails, the run stops and the next stage does not start.

## Gold star schema (tyre strategy)

```mermaid
erDiagram
    DIM_RACE ||--o{ FACT_LAP : "session_key"
    DIM_DRIVER ||--o{ FACT_LAP : "season and driver_number"
    DIM_COMPOUND ||--o{ FACT_LAP : "compound"

    FACT_LAP {
        int session_key FK
        int driver_number FK
        int lap_number
        int stint_number
        string compound FK
        int tyre_age
        double lap_time_sec
        boolean is_clean_lap
        boolean is_pit_in_lap
        boolean is_pit_out_lap
        boolean is_neutralised
    }
    DIM_RACE {
        int session_key PK
        int season
        string circuit_short_name
        string country_name
        timestamp race_start
    }
    DIM_DRIVER {
        int season PK
        int driver_number PK
        string full_name
        string team_name
    }
    DIM_COMPOUND {
        string compound PK
        string tyre_category
    }
```

`fact_lap` has one row per driver, lap and race. Three analysis tables are built from it.

| Table | Grain | Purpose |
|---|---|---|
| `agg_tyre_degradation` | race, compound | Slope of lap time against tyre age (clean laps only) |
| `agg_pit_loss` | race | Median time lost per pit stop |
| `recommended_pit_window` | race, dry compound | 25th, 50th and 75th percentile of the stint lengths drivers ran |

## Two pipelines in one project

**1. Reference data (Jolpica API and S3 CSV)**
- One config list and one `ingest_entity()` function load every source. Adding a source means adding one config entry.
- Silver has one transform function per entity, because the cleaning rules differ.
- Gold has all-time driver stats, all-time team stats and a 2023 circuit summary.
- A schema drift check compares each source with its last registered schema. An added column is `auto_approved`. A removed or retyped column is `pending_review`.
- SCD Type 2 keeps the history of driver nationality.

**2. Tyre strategy (OpenF1 API)**
- Loads sessions, laps, stints, pit stops, drivers and race control.
- Incremental by race session. A load log records every session, so a re-run adds nothing.
- Silver joins laps to stints to get the compound and tyre age. It flags laps that are not clean racing laps: lap 1, pit in and out laps, missing times, wet tyres, and safety car, VSC and red flag periods.
- A quality gate stops the Silver notebook if the row count, the compound or the lap key is wrong.

## Numbers (2023)

| Item | Value |
|---|---|
| Races | 22 (Imola was cancelled) |
| Laps loaded | 24,479 |
| Clean racing laps | 20,738 |
| Pit window rows | 40 |
| Reference data per run | about 23,250 rows |

## Repo structure

| Notebook | Role |
|---|---|
| `00_config.example` | Template for the credentials file. The real `00_config` is not in this repo. |
| `01_metadata_config` | Source list for the reference pipeline |
| `02_ingestion_functions` | `ingest_entity()` |
| `03_run_bronze_ingestion` | Runs Bronze on its own |
| `04_Audit_logging_postgres` | `log_run()`, which writes the PostgreSQL run log |
| `05_schema_registry` | Schema drift check and classification |
| `07_silver_transformations`, `08_run_silver_transformation` | Silver transforms and runner |
| `09_gold_transformations`, `10_run_gold_transformation` | Gold tables and runner |
| `11_scd_type2_drivers` | SCD Type 2 functions |
| `12_master_orchestration` | Runs everything in order and stops on failure |
| `13_openf1_bronze_functions` | OpenF1 helpers and the load log |
| `14_openf1_bronze_ingestion` | Incremental OpenF1 load into Bronze |
| `15_openf1_silver_laps` | Lap cleaning, flags and the quality gate |
| `16_openf1_gold_tyre_strategy` | Star schema and aggregate tables |
| `dashboards/f1_tyre_strategy.lvdash.json` | AI/BI dashboard source: tyre stints, pit cost and lap quality |
| `dashboards/f1_tyre_strategy.lvdash.json` | AI/BI dashboard source: tyre stints, pit cost and lap quality |

## How to run

1. Create the catalog and schemas: `f1.bronze`, `f1.silver`, `f1.gold`, `f1.governance`.
2. Copy `00_config.example` to a notebook named `00_config` and fill in your AWS keys and PostgreSQL settings. Do not commit it.
3. Create the `pipeline_logs` table in PostgreSQL:
   ```sql
   CREATE TABLE IF NOT EXISTS pipeline_logs (
       log_id SERIAL PRIMARY KEY,
       entity VARCHAR(100), bronze_table VARCHAR(100),
       start_time TIMESTAMP, end_time TIMESTAMP,
       status VARCHAR(20), rows_processed INTEGER, error_message TEXT
   );
   ```
4. Add `%pip install "psycopg[binary]"` as the first cell of `12_master_orchestration` (or add the library to the notebook environment).
5. Import all notebooks into one workspace folder.
6. Run `12_master_orchestration` with Run all.
7. Run it a second time. The schema registry should say "No drift detected", and OpenF1 Bronze should add 0 rows.

## Limits

- The data is small, so this shows the design and not scale.
- The slope is an observed raw value and is not fuel-corrected. Many slopes are negative because fuel burn hides tyre wear.
- The pit window is descriptive: it shows the stint lengths drivers actually ran. It is not an optimal-strategy model.
- Two assumptions: pit loss values outside 10 to 60 seconds are treated as outliers, and stints under 5 laps are excluded.
- OpenF1 has no pit data for the first 6 races of 2023, so pit cost covers fewer races. Races with fewer than 5 measured stops are dropped.
- OpenF1 Bronze loads incrementally. Silver and Gold are full rebuilds.
- `pending_review` is recorded in the registry but does not block the load.
- The schema drift check and the SCD Type 2 table cover the reference data only, not OpenF1.
- In the historical results, a null `laps` or `time` is labelled DNF, and drivers who never started are not separated.
- Driver names in the historical data are not cleaned.
- Only 2023 is loaded.

## Where Unity Catalog fits

Unity Catalog holds the tables and handles access control and table comments. The schema registry and the PostgreSQL run log cover source-side changes and per-run results, which Unity Catalog does not capture.

## Author

Atharva Deshmukh
