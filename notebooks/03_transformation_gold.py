# Databricks notebook source
# MAGIC %md
# MAGIC # 03 – Gold: Event-Log und Case-Tabelle für Celonis
# MAGIC
# MAGIC Alle Zeitstempel stammen unverändert aus den Quelldaten. Varianten, Engpässe,
# MAGIC Rework und Compliance werden bewusst erst in Celonis mit PQL berechnet.

# COMMAND ----------

from pyspark.sql.functions import col, count, first
from pyspark.sql.functions import max as spark_max
from pyspark.sql.functions import min as spark_min

silver = spark.table("workspace.default.silver_bpic_2019")

activities = silver.select(
    col("case_concept_name").alias("CASE_KEY"),
    col("concept_name").alias("ACTIVITY_EN"),
    col("time_timestamp").alias("EVENT_TIME"),
    col("event_number_in_case").alias("SORTING_FLAG"),
    "user",
    "org_resource",
)

cases = (
    silver.groupBy(col("case_concept_name").alias("CASE_KEY"))
    .agg(
        spark_min("time_timestamp").alias("CASE_START"),
        spark_max("time_timestamp").alias("CASE_END"),
        count("*").alias("EVENT_COUNT"),
        first("case_vendor").alias("VENDOR"),
        first("case_company").alias("COMPANY"),
        first("case_document_type").alias("DOCUMENT_TYPE"),
        first("case_spend_area_text").alias("SPEND_AREA"),
    )
    .withColumn("CASE_DURATION_HOURS", (col("CASE_END").cast("long") - col("CASE_START").cast("long")) / 3600)
)

assert activities.count() == silver.count()
assert cases.count() == silver.select("case_concept_name").distinct().count()

for name, df in {"activities": activities, "cases": cases}.items():
    df.write.format("delta").mode("overwrite").saveAsTable(f"workspace.default.gold_bpic_{name}")
    df.coalesce(1).write.option("header", "true").mode("overwrite").csv(
        f"/Volumes/workspace/default/p2p/gold_export/{name}"
    )
    print(f"{name}: {df.count()} Zeilen")
