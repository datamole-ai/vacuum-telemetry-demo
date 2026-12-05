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

## What each layer holds

| Table | Contents |
|-------|----------|
| `bronze.readings` | Every delivered row, unchanged, with the file it came from and when it arrived |
| `silver.microscope` | One row per microscope: serial number, model, site |
| `silver.beam_column` | One row per electron or ion column, linked to its microscope |
| `silver.pressure` | One row per valid pressure reading, always in pascal |
| `gold.vacuum_health_product` | Per microscope, beam type and hour: lowest and highest pressure, number of readings, number of suspicious readings |

Four quality rules guard `silver.pressure`. Readings with no column serial number, an unknown
unit, or a pressure of zero or less are left out of silver; they remain in bronze. Readings above
an illustrative limit of 1e-4 Pa are kept and counted as suspicious.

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

## What is in this project

| Path | What it is |
|------|------------|
| `src/transformations/vacuum.py` | The pipeline: all five tables, bronze to gold |
| `src/dashboards/vacuum_health.lvdash.json` | The dashboard: one chart of peak pressure per hour |
| `resources/vacuum.pipeline.yml` | The schemas, the landing zone and the pipeline |
| `resources/vacuum.job.yml` | The trigger that starts the pipeline when a file arrives |
| `resources/vacuum.dashboard.yml` | The dashboard's deployment settings |
| `databricks.yml` | The bundle: name, variables and deployment target |
| `data/` | Three sample deliveries: a morning of history and two later files, the last with faulty readings |
| `walkthrough.md` | The presenter's guide: preparation, running order and expected results |

## Deploy and run

The catalog `demonstrator` and a SQL warehouse must already exist; the bundle creates
everything else.

```bash
databricks bundle deploy
databricks fs cp data/vacuum_history.csv dbfs:/Volumes/demonstrator/bronze/landing/
```

Copying a file into the landing zone starts the pipeline. `databricks bundle destroy` removes
everything again. Prerequisites, the demo itself and troubleshooting are in `walkthrough.md`.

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
