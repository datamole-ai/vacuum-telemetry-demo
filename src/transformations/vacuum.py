"""Vacuum telemetry: landing files -> BRONZE (raw) -> SILVER (trusted) -> GOLD (data product).

This file declares WHAT each table contains. The platform works out the order of execution,
what is new since the last run, and the compute.
Each `comment=` is published to the catalog, so the documentation travels with the data.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

LANDING_PATH = spark.conf.get("landing_path")  # set in resources/vacuum.pipeline.yml
SUSPICIOUS_PA = 1e-4  # illustrative limit, not a real service limit
RAW_COLUMNS = (  # everything is read as text: bronze does not interpret the data
    "measured_at STRING, microscope_serial STRING, microscope_model STRING, site STRING, "
    "column_serial STRING, beam_type STRING, pressure STRING, unit STRING"
)


# BRONZE: keep everything, change nothing.
# Auto Loader notices new files and reads each one exactly once.
@dp.table(
    name="bronze.readings",
    comment="Raw vacuum telemetry exactly as delivered. Synthetic demo data.",
)
def readings():
    return (
        spark.readStream.format("cloudFiles")  # "cloudFiles" = Auto Loader
        .option("cloudFiles.format", "csv")
        .option("header", True)
        .schema(RAW_COLUMNS)
        .load(LANDING_PATH)
        .select(
            "*",
            F.col("_metadata.file_path").alias("source_file"),
            F.current_timestamp().alias("ingested_at"),
        )
    )


# SILVER: one trusted model, each fact stored once (3rd normal form), cleaned and checked.
# A microscope has columns (electron or ion); a column has pressure readings.
# Quality rules sit next to the table they protect; every run reports passes and failures.
@dp.materialized_view(name="silver.microscope", comment="One row per microscope.")
def microscope():
    return (
        spark.read.table("bronze.readings")
        .select("microscope_serial", "microscope_model", "site")
        .distinct()
    )


@dp.materialized_view(name="silver.beam_column", comment="One row per electron or ion column.")
@dp.expect_or_drop("has_column_serial", "column_serial IS NOT NULL")  # no serial, no column
def beam_column():
    return (
        spark.read.table("bronze.readings")
        .select("column_serial", "microscope_serial", "beam_type")
        .distinct()
    )


# Readings are only ever added, so this is a streaming table: each run handles only new rows.
@dp.table(name="silver.pressure", comment="One pressure reading per column, always in pascal.")
@dp.expect_or_drop("has_column_serial", "column_serial IS NOT NULL")  # unusable: dropped
@dp.expect_or_drop("readable_pressure", "pressure_pa IS NOT NULL")  # unknown unit: dropped
@dp.expect_or_drop("positive_pressure", "pressure_pa > 0")  # gauge off or faulty: dropped
@dp.expect("plausible_pressure", f"pressure_pa < {SUSPICIOUS_PA}")  # maybe real: kept, counted
def pressure():
    # Instruments report in different units; silver speaks pascal only (1 mbar = 100 Pa).
    to_pascal = F.when(F.col("unit") == "mbar", 100).when(F.col("unit") == "Pa", 1)
    value = F.expr("try_cast(pressure AS DOUBLE)")
    return spark.readStream.table("bronze.readings").select(
        "column_serial",
        F.try_to_timestamp("measured_at").alias("measured_at"),
        F.round(value * to_pascal, 12).alias("pressure_pa"),
    )


# GOLD: a data product, built for one consumer: a vacuum dashboard for service teams.
# It joins the model back into one ready-to-use table.
@dp.materialized_view(
    name="gold.vacuum_health_product",
    comment="Data product: base and peak vacuum pressure (Pa) per microscope, beam type and hour. "
    "Synthetic demo data.",
)
def vacuum_health_product():
    hour = F.date_trunc("hour", "measured_at").alias("hour")
    return (
        spark.read.table("silver.pressure")
        .join(spark.read.table("silver.beam_column"), "column_serial")
        .join(spark.read.table("silver.microscope"), "microscope_serial")
        .groupBy("site", "microscope_model", "microscope_serial", "beam_type", hour)
        .agg(
            F.min("pressure_pa").alias("min_pressure_pa"),
            F.max("pressure_pa").alias("max_pressure_pa"),
            F.count("*").alias("reading_count"),
            F.count_if(F.col("pressure_pa") >= SUSPICIOUS_PA).alias("suspicious_readings"),
        )
    )
