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

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("P2P_Bronze_Ingestion").getOrCreate()

# TODO: Pfad anpassen, sobald die BPIC-2019-CSV in DBFS/Volume liegt
SOURCE_PATH = "/FileStore/tables/BPI_Challenge_2019.csv"

bronze_bpic = (
    spark.read.option("header", "true")
    .option("inferSchema", "true")
    .csv(SOURCE_PATH)
)

# Aufgabe A2: Schematest — Betragsspalten/Timestamps werden im Silver Layer konvertiert,
# hier zunächst nur strukturelle Validierung des Rohschemas.
bronze_bpic.printSchema()
print(f"Zeilen (Events): {bronze_bpic.count()}")
print(f"Distinkte Cases: {bronze_bpic.select('case concept:name').distinct().count() if 'case concept:name' in bronze_bpic.columns else 'Spaltenname prüfen'}")

bronze_bpic.write.format("delta").mode("overwrite").saveAsTable("bronze_bpic_2019")
