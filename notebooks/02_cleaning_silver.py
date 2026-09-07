# Databricks notebook source
# MAGIC %md
# MAGIC # 02 – Silver Layer: Konsolidierung und Business-Logik
# MAGIC
# MAGIC Aufgaben A3/A4: zusammengesetzter Case-Key auf Positionsbasis, Storno-Filterung.
# MAGIC Case ID wird zwingend auf Positionsbasis definiert, da unterschiedliche Positionen
# MAGIC desselben Belegkopfs abweichende Liefer-/Rechnungszeitpunkte aufweisen können.

# COMMAND ----------

from pyspark.sql.functions import col, concat_ws

# In Databricks ist 'spark' bereits als UC-faehige Session injiziert.
# Ein eigenes SparkSession.builder.getOrCreate() erzeugt auf Serverless eine
# losgeloeste Session, deren Table-Writes NICHT im Metastore landen.

# Databricks Free Edition: Unity Catalog, kein Hive-Metastore.
spark.sql("USE CATALOG workspace")
spark.sql("USE SCHEMA default")

# Aufgabe A3: Primärschlüssel-Generierung (CASE_KEY = EBELN-EBELP)
# Aufgabe A4: Filterung von Stornobuchungen (z. B. NETPR <= 0, gegenläufige
# Materialbelege Bewegungsart 101/102)
silver_cases = (
    spark.table("workspace.default.bronze_sap_ekpo")
    .filter(col("NETPR") > 0)
    .withColumn("CASE_KEY", concat_ws("-", col("EBELN"), col("EBELP")))
)

# TODO Aufgabe A4 (Erweiterung): gegenläufige Materialbelege (101 Wareneingang /
# 102 Storno) identifizieren und ausgeglichene Buchungspaare eliminieren, sobald
# reale Materialbeleg-Bewegungsarten aus BPIC bzw. Änderungsbelegen vorliegen.

# TODO Aufgabe A5: Änderungsbeleg-Rekonstruktion (Change Price, Change Quantity)
# aus Belegkopf-/Positionsversionen (CDPOS/CDHDR-Analogon) ableiten.

silver_cases.write.format("delta").mode("overwrite").saveAsTable("workspace.default.silver_p2p_cases")

print(f"silver_p2p_cases geschrieben: {silver_cases.count()} Zeilen | Spalten: {silver_cases.columns}")

import json
dbutils.notebook.exit(json.dumps({
    "table": "workspace.default.silver_p2p_cases",
    "rows": silver_cases.count(),
    "columns": silver_cases.columns,
}))
