# Databricks notebook source
# MAGIC %md
# MAGIC # 02 – Silver Layer: Konsolidierung und Business-Logik
# MAGIC
# MAGIC Aufgaben A3/A4: zusammengesetzter Case-Key auf Positionsbasis, Storno-Filterung.
# MAGIC Case ID wird zwingend auf Positionsbasis definiert, da unterschiedliche Positionen
# MAGIC desselben Belegkopfs abweichende Liefer-/Rechnungszeitpunkte aufweisen können.

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, concat_ws

spark = SparkSession.builder.appName("P2P_Silver_Cleaning").getOrCreate()

# Aufgabe A3: Primärschlüssel-Generierung (CASE_KEY = EBELN-EBELP)
# Aufgabe A4: Filterung von Stornobuchungen (z. B. NETPR <= 0, gegenläufige
# Materialbelege Bewegungsart 101/102)
silver_cases = (
    spark.table("bronze_sap_ekpo")
    .filter(col("NETPR") > 0)
    .withColumn("CASE_KEY", concat_ws("-", col("EBELN"), col("EBELP")))
)

# TODO Aufgabe A4 (Erweiterung): gegenläufige Materialbelege (101 Wareneingang /
# 102 Storno) identifizieren und ausgeglichene Buchungspaare eliminieren, sobald
# reale Materialbeleg-Bewegungsarten aus BPIC bzw. Änderungsbelegen vorliegen.

# TODO Aufgabe A5: Änderungsbeleg-Rekonstruktion (Change Price, Change Quantity)
# aus Belegkopf-/Positionsversionen (CDPOS/CDHDR-Analogon) ableiten.

silver_cases.write.format("delta").mode("overwrite").saveAsTable("silver_p2p_cases")

display(silver_cases.limit(20))
