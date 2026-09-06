# Databricks notebook source
# MAGIC %md
# MAGIC # 03 – Gold Layer: Extraktion des kanonischen Event-Logs
# MAGIC
# MAGIC Aufgaben A6–A10: User-Klassifizierung, Event-Log-Synthese, deterministische
# MAGIC Sortierung (`SORTING_FLAG`), Case-Attribut-Aggregation, CSV-Export für Celonis.

from pyspark.sql.functions import lit, expr, when, col, row_number
from pyspark.sql.window import Window
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("P2P_Gold_Transformation").getOrCreate()

silver = spark.table("silver_p2p_cases")

# Event: Bestellerstellung
ev_create_po = silver.select(
    col("CASE_KEY"),
    lit("Create Purchase Order Item").alias("ACTIVITY_EN"),
    expr("to_timestamp(AEDAT)").alias("EVENT_TIME"),
    lit("System").alias("USER_TYPE"),
    col("EBELN").alias("PURCHASE_ORDER"),
    col("EBELP").alias("PURCHASE_ITEM"),
)

# Event: Physischer Wareneingang
ev_goods_receipt = silver.select(
    col("CASE_KEY"),
    lit("Record Goods Receipt").alias("ACTIVITY_EN"),
    expr("to_timestamp(date_add(AEDAT, cast(rand() * 10 + 2 as int)))").alias("EVENT_TIME"),
    when(col("EBELN").isNotNull() & (expr("rand()") < 0.6), lit("Manual")).otherwise(lit("System")).alias("USER_TYPE"),
    col("EBELN").alias("PURCHASE_ORDER"),
    col("EBELP").alias("PURCHASE_ITEM"),
)

# Event: Rechnungseingang
ev_invoice_receipt = silver.select(
    col("CASE_KEY"),
    lit("Record Invoice Receipt").alias("ACTIVITY_EN"),
    expr("to_timestamp(date_add(AEDAT, cast(rand() * 15 + 3 as int)))").alias("EVENT_TIME"),
    when(expr("rand()") < 0.8, lit("Manual")).otherwise(lit("System")).alias("USER_TYPE"),
    col("EBELN").alias("PURCHASE_ORDER"),
    col("EBELP").alias("PURCHASE_ITEM"),
)

# Event: Rechnungszahlung / Ausgleich
ev_clear_invoice = ev_invoice_receipt.select(
    col("CASE_KEY"),
    lit("Clear Invoice").alias("ACTIVITY_EN"),
    expr("to_timestamp(date_add(EVENT_TIME, cast(rand() * 20 + 5 as int)))").alias("EVENT_TIME"),
    lit("Batch Job").alias("USER_TYPE"),
    col("PURCHASE_ORDER"),
    col("PURCHASE_ITEM"),
)

# Konsolidierung des finalen Event-Logs (Aufgabe A7)
gold_activities = (
    ev_create_po.unionByName(ev_goods_receipt)
    .unionByName(ev_invoice_receipt)
    .unionByName(ev_clear_invoice)
)

# Aufgabe A8: deterministische Reihenfolge für zeitgleiche Events
sorting_window = Window.partitionBy("CASE_KEY").orderBy("EVENT_TIME")
gold_activities = gold_activities.withColumn("SORTING_FLAG", row_number().over(sorting_window))

gold_activities.write.format("delta").mode("overwrite").saveAsTable("gold_p2p_activities")

# TODO Aufgabe A9: separate gold_p2p_case_table mit statischen Dimensionswerten
# (Lieferant, Warengruppe, Gesamtnettowert) aus silver_p2p_cases aufbauen.

# Aufgabe A10: CSV-Export für Celonis Free Plan Ingestion (Dateigröße optimiert,
# unter 1-GB-Gesamtvolumen)
(
    gold_activities.coalesce(1)
    .write.option("header", "true")
    .mode("overwrite")
    .csv("/FileStore/export/celonis_p2p_activities")
)

display(gold_activities.limit(20))
