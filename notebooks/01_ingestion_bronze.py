# Databricks notebook source
# MAGIC %md
# MAGIC # 01 – Bronze: Rohdaten einlesen (BPI Challenge 2019)
# MAGIC
# MAGIC Keine inhaltliche Transformation. Nur Spaltennamen technisch bereinigen,
# MAGIC Herkunfts-Metadaten ergänzen und partitioniert als Delta-Tabelle speichern.

# COMMAND ----------

import re
import uuid

from pyspark.sql.functions import col, current_timestamp, lit, month, to_timestamp, year

SOURCE_PATH = "/Volumes/workspace/default/p2p/bpic2019/BPI_Challenge_2019.csv"
TARGET = "workspace.default.bronze_bpic_2019"

bronze = spark.read.option("header", "true").option("inferSchema", "true").csv(SOURCE_PATH)


def _canon(name: str) -> str:
    """Delta erlaubt keine Leer- und Sonderzeichen in Spaltennamen."""
    return re.sub(r"_+", "_", re.sub(r"[ ,;{}()\n\t=:.\-]", "_", name)).strip("_").lower()


for old in bronze.columns:
    if old != _canon(old):
        bronze = bronze.withColumnRenamed(old, _canon(old))

bronze = (
    bronze.withColumn("ingestion_timestamp", current_timestamp())
    .withColumn("source_file", col("_metadata.file_path"))
    .withColumn("pipeline_run_id", lit(str(uuid.uuid4())))
    .withColumn("event_year", year(to_timestamp(col("time_timestamp"))))
    .withColumn("event_month", month(to_timestamp(col("time_timestamp"))))
)

# Prüfen, aber nicht filtern
for field in ["case_concept_name", "concept_name", "time_timestamp"]:
    print(f"{field}: {bronze.filter(col(field).isNull()).count()} Nullwerte")

rows = bronze.count()
bronze.write.format("delta").mode("overwrite").partitionBy("event_year", "event_month").saveAsTable(TARGET)
assert spark.table(TARGET).count() == rows
print(f"{TARGET}: {rows} Zeilen")
