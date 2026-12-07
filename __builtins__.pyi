# For the local editor only: Databricks provides `spark` at runtime, so the code never imports it.
from pyspark.sql import SparkSession

spark: SparkSession
