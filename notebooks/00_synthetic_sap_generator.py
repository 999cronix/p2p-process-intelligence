# Databricks notebook source
# MAGIC %md
# MAGIC # 00 – Synthetischer SAP-ERP-Datengenerator
# MAGIC
# MAGIC Reine Event-Logs (wie BPIC 2019) verdecken, wie Rohdaten in der Praxis strukturiert
# MAGIC sind: In echten SAP-Systemen existieren Aktivitäten nicht als fertige Tabellenzeilen,
# MAGIC sondern müssen aus relationalen Kopf- (EKKO, BKPF), Positions- (EKPO, BSEG) und
# MAGIC Änderungsbelegtabellen (CDPOS, CDHDR) rekonstruiert werden.
# MAGIC
# MAGIC Dieses Notebook erzeugt eine normalisierte, SAP-ähnliche Positionstabelle (EKPO) als
# MAGIC Ergänzung zum realen BPIC-2019-Datensatz — für Aufgabe A1/A3 im Aufgabenkatalog.

# COMMAND ----------

from pyspark.sql.functions import col, lit, expr, rand, when, to_date, date_add

# In Databricks ist 'spark' bereits als UC-faehige Session injiziert.
# Ein eigenes SparkSession.builder.getOrCreate() erzeugt auf Serverless eine
# losgeloeste Session, deren Table-Writes NICHT im Metastore landen.

# Databricks Free Edition: Unity Catalog, kein Hive-Metastore. Zieldatenbank fixieren,
# damit unqualifizierte saveAsTable-Aufrufe in workspace.default landen.
spark.sql("USE CATALOG workspace")
spark.sql("USE SCHEMA default")

# Konfiguration: Erzeugung von 50.000 Bestellpositionen
NUM_ITEMS = 50000

df_raw_cases = spark.range(1, NUM_ITEMS + 1).toDF("ITEM_COUNTER")

# Simulation der Positionstabelle EKPO, verknüpft mit Belegkopfdaten EKKO
df_ekpo = (
    df_raw_cases
    .withColumn("EBELN", expr("1000000000 + floor(ITEM_COUNTER / 3)"))
    .withColumn("EBELP", expr("(ITEM_COUNTER % 3 + 1) * 10"))
    .withColumn("BSART", when(rand() < 0.75, "NB").otherwise("FO"))
    .withColumn("BUKRS", when(rand() < 0.6, "1000").otherwise("2000"))
    .withColumn("LIFNR", expr("concat('VEND_', floor(rand() * 400 + 1))"))
    .withColumn("MATKL", expr("concat('MAT_GRP_', floor(rand() * 25 + 1))"))
    .withColumn("NETPR", expr("round(rand() * 8000 + 100, 2)"))
    .withColumn("MENGE", expr("round(rand() * 50 + 1, 0)"))
    .withColumn("AEDAT", expr("date_add(to_date('2024-01-01'), cast(floor(rand() * 180) as int))"))
)

# Persistierung der simulierten ERP-Rohdaten in der Bronze-Schicht
df_ekpo.write.format("delta").mode("overwrite").saveAsTable("workspace.default.bronze_sap_ekpo")

print(f"bronze_sap_ekpo geschrieben: {df_ekpo.count()} Zeilen | Spalten: {df_ekpo.columns}")

# Databricks Free Edition Serverless: Metastore-Writes einer Notebook-Task werden nur
# dann verlaesslich committet, wenn die Task mit dbutils.notebook.exit() sauber
# beendet wird. Der Rueckgabewert erscheint zudem als Task-Output im Job-Run.
import json
dbutils.notebook.exit(json.dumps({
    "table": "workspace.default.bronze_sap_ekpo",
    "rows": df_ekpo.count(),
    "columns": df_ekpo.columns,
}))
