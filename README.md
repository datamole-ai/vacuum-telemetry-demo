# From instrument file to trusted data product: microscope vacuum telemetry

A deliberately small, end-to-end example of how raw instrument data becomes something the
business can rely on. Vacuum readings from the electron and ion columns of microscopes arrive as
CSV files. Minutes later, with nobody pressing a button, they are in a checked, documented table
and on a service dashboard. The whole pipeline is about 70 lines of code.

All data in `data/` is invented. Serial numbers, readings and limits do not describe real
instruments, and the sites are Thermo Fisher locations, not customers.

## The idea in one picture

```mermaid
flowchart LR
    files[/"CSV files<br/>in the landing zone"/]

    subgraph bronze["BRONZE: raw, complete, traceable"]
        readings[readings]
    end

    subgraph silver["SILVER: trusted, each fact stored once, checked"]
        microscope[microscope]
        beam_column[beam_column]
        pressure[pressure]
    end

    subgraph gold["GOLD: a data product, built for one consumer"]
        product[vacuum_health_product]
    end

    dashboard(["Vacuum health<br/>dashboard"])

    files -- "Auto Loader" --> readings
    readings --> microscope & beam_column & pressure
    microscope & beam_column & pressure --> product
    product --> dashboard
```

## The concepts it demonstrates

- **Medallion architecture.** Data improves step by step: raw (bronze), trusted (silver), ready
  for use (gold). Each layer has one job, so problems are easy to locate and raw data is never lost.
- **Auto Loader.** New files are detected and loaded automatically. The platform keeps the record
  of which files were processed, so no file is loaded twice or missed.
- **Event-driven.** A file arriving in the landing zone starts the pipeline. Nothing is scheduled,
  and no compute runs while there is nothing to process.
- **Declarative pipelines** (Lakeflow Spark Declarative Pipelines). The code states what each
  table should contain. The platform decides the order of execution, loads each new file once,
  keeps the other tables up to date, and handles compute, retries and lineage (the record of
  which table was built from which).
- **Data quality as part of the pipeline.** Rules are written next to the table they protect.
  Every run reports how many rows passed and failed, so quality is measured, not assumed.
- **Data product.** The gold table is the thing consumers use. It is described in the catalog,
  built for one purpose, and hides how the data was collected and cleaned.
- **Everything as code** (Declarative Automation Bundles). Schemas, storage, the pipeline, its
  trigger and the dashboard are declared in this project, called a bundle, and deployed with one
  command. The setup is repeatable, reviewable and under version control.

The pipeline is `src/transformations/vacuum.py`. Everything else is deployment configuration.

## Before you deploy

- The catalog `demonstrator` exists, and you may create schemas in it.
- Serverless pipelines are enabled, and you may create pipelines, jobs and dashboards.
- A SQL warehouse named `Serverless Starter Warehouse` exists. If yours has another name, deploy
  with `--var warehouse_id=<id>`.
- A recent Databricks CLI, logged in to the right workspace. To be safe, pin the workspace URL in
  `databricks.yml` (see the commented lines there).
- In Git Bash on Windows, run `export MSYS_NO_PATHCONV=1` first, or the `dbfs:/Volumes/...` paths
  below get rewritten. Uploading in the UI (Catalog > `demonstrator` > `bronze` > `landing`) also works.

## Deploy and prepare (before the audience arrives)

```bash
databricks bundle validate
databricks bundle deploy

# Load the morning's history. Do not start the pipeline by hand; the files start it.
LANDING=dbfs:/Volumes/demonstrator/bronze/landing
databricks fs cp data/vacuum_history.csv $LANDING/
databricks fs cp data/vacuum_0900.csv $LANDING/
```

Deploy at least 15 minutes ahead. Wait until the pipeline update has completed, then open the
`Vacuum health` dashboard: every line is flat, except the Glacios, which is slowly creeping up.

## The live demo

```bash
databricks fs cp data/vacuum_1000.csv $LANDING/     # or drag the file into the volume in the UI
```

Expect 2 to 5 minutes from upload to updated tables: the trigger checks about once a minute, then
serverless compute starts, then the update runs. Use that time to explain; see the running order.

| Time | What to show and say |
|------|----------------------|
| 0:00 | The dashboard. "The Glacios is drifting. Will our service team see a problem before the customer phones?" |
| 0:45 | `data/vacuum_1000.csv`. Point at three rows: a reading of 0 (gauge switched off), a reading with no column serial number, and 4e-4 Pa on the Glacios. "What should happen to each?" |
| 1:30 | Drop the file into the landing zone. "That is the last thing I touch." |
| 1:45 | While it runs: the picture above, then `vacuum.py`. Three blocks, one per layer. Read one quality rule aloud. |
| 3:30 | Still waiting: compare `bronze.readings` and `silver.pressure` for the Talos. Raw, it looks a hundred times better than the Krios; it just reports in millibar. |
| 4:30 | The job `vacuum_on_file_arrival`: the run was started by the file. |
| 5:00 | The pipeline. See the talking points below. |
| 6:15 | Refresh the dashboard. The Glacios line jumps. |
| 7:15 | Catalog > `gold.vacuum_health_product` > Lineage: every number traces back to a file. |
| 8:00 | `databricks.yml` and `resources/`: "all of this is one command, in version control." |

What to point out in the pipeline:

1. **Event-driven.** Nobody started the run; the arriving file did.
2. **The graph.** Nobody wrote the order of execution; it follows from the table definitions.
3. **Incremental ingestion.** This run loaded 8 new rows into bronze, not all 61.
4. **One unit.** The Talos reports in millibar; `silver.pressure` holds pascal only.
5. **Stored once.** The Helios DualBeam is one microscope with two columns, electron and ion.
   `silver.beam_column` holds each column once, however many readings it has.
6. **Data quality.** On `silver.pressure`, this run drops 2 readings (the zero reading and the one
   with no column serial number) and counts 1 as suspicious (4e-4 Pa on the Glacios) while keeping
   it, because it might be real. Nothing is lost: the dropped rows are still in `bronze.readings`.
   The row with no serial number is also rejected from `silver.beam_column`.
7. **Data product.** `gold.vacuum_health_product` joins the model back into one table. The
   suspicious reading is visible to the consumer: the Glacios at 10:00 shows a peak of 4e-4 Pa and
   `suspicious_readings = 1`.

Close with: "One file arrived. Nobody pressed anything. Minutes later it is on the service
dashboard, bad readings removed, units reconciled, and every number traceable to its file."

## Rehearsing and resetting

Auto Loader remembers every file it has loaded, so uploading the same file again loads nothing.
To run the demo again, start from scratch:

```bash
databricks bundle destroy
databricks bundle deploy
```

To rehearse without waiting for the trigger, pause the job (Jobs & Pipelines >
`vacuum_on_file_arrival` > Pause) and start the pipeline with `databricks bundle run vacuum_telemetry`
once at least one file is in the landing zone. Do not use this live; it removes the event-driven point.

## What a production version would add

The demo shows the principles and leaves out what would distract from them:

- **Environments.** Separate test and production targets, deployed automatically after review.
- **Keys and history.** The silver model would enforce one row per microscope and column, and
  track changes over time, such as a column being replaced.
- **Vacuum sections.** A real instrument has several gauges per column (gun, column, specimen
  chamber); the demo keeps one reading per column.
- **Access control and ownership.** Permissions per layer, and a named owner and a guaranteed
  shape for each data product.
- **Alerts.** The owner would be notified when a run fails or quality rules start failing.
- **Real thresholds.** The "suspicious pressure" limit here is illustrative, not a service limit.
