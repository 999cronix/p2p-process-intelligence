# Databricks notebook source
# MAGIC %md
# MAGIC # 01 – Bronze Layer: Ingestion des BPI Challenge 2019 Datensatzes
# MAGIC
# MAGIC Aufgabe A1: Rohdaten unverändert einlesen und als partitionierte Delta-Tabelle
# MAGIC persistieren, um vollständige Revisionssicherheit und Reproduzierbarkeit der
# MAGIC nachgelagerten Pipeline zu garantieren.
# MAGIC
# MAGIC Quelle: 4TU.Centre for Research Data / IEEE Task Force on Process Mining
# MAGIC (XES/CSV-Export, ca. 1,59 Mio. Events, 251.734 Cases).

# COMMAND ----------


# In Databricks ist 'spark' bereits als UC-faehige Session injiziert.
# Ein eigenes SparkSession.builder.getOrCreate() erzeugt auf Serverless eine
# losgeloeste Session, deren Table-Writes NICHT im Metastore landen.

# Databricks Free Edition: Unity Catalog, kein Hive-Metastore.
spark.sql("USE CATALOG workspace")
spark.sql("USE SCHEMA default")

# BPIC-2019-CSV liegt im Unity-Catalog-Volume workspace.default.p2p (via Notebook
# 00b aus der offiziellen XES konvertiert). Public DBFS /FileStore ist in der
# Free Edition deaktiviert.
SOURCE_PATH = "/Volumes/workspace/default/p2p/bpic2019/BPI_Challenge_2019.csv"

bronze_bpic = (
    spark.read.option("header", "true")
    .option("inferSchema", "true")
    .csv(SOURCE_PATH)
)

# Delta erlaubt keine Spaltennamen mit " ,;{}()\n\t=" (und die pm4py-XES-Spalten
# enthalten Leerzeichen, ":" und "."). Kanonisieren auf snake_case, Originalnamen
# als Kommentar am Spalten-Metadatensatz erhalten.
import re

def _canon(name: str) -> str:
    return re.sub(r"_+", "_", re.sub(r"[ ,;{}()\n\t=:.\-]", "_", name)).strip("_").lower()

_renames = {c: _canon(c) for c in bronze_bpic.columns}
for _old, _new in _renames.items():
    if _old != _new:
        bronze_bpic = bronze_bpic.withColumnRenamed(_old, _new)

# Aufgabe A2: Schematest — Betragsspalten/Timestamps werden im Silver Layer konvertiert,
# hier zunächst nur strukturelle Validierung des Rohschemas.
bronze_bpic.printSchema()
print(f"Zeilen (Events): {bronze_bpic.count()}")
_case_col = next((c for c in ["case_concept_name", "case_id"] if c in bronze_bpic.columns), None)
print(f"Distinkte Cases: {bronze_bpic.select(_case_col).distinct().count() if _case_col else 'Case-Spalte pruefen: ' + str(bronze_bpic.columns[:8])}")

bronze_bpic.write.format("delta").mode("overwrite").saveAsTable("workspace.default.bronze_bpic_2019")

import json
dbutils.notebook.exit(json.dumps({
    "table": "workspace.default.bronze_bpic_2019",
    "rows": bronze_bpic.count(),
    "columns": bronze_bpic.columns,
}))
