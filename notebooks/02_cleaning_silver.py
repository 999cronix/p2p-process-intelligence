# Databricks notebook source
# MAGIC %md
# MAGIC # 02 – Silver: Bereinigung
# MAGIC
# MAGIC Typen erzwingen, deduplizieren, Zeitstempel-Ausreißer entfernen, Texte
# MAGIC standardisieren, Hilfsspalten ableiten. Jede entfernte Zeile wird abgeglichen.

# COMMAND ----------

import uuid

from pyspark.sql.functions import col, current_timestamp, lit, row_number, to_date, trim, when
from pyspark.sql.functions import min as spark_min
from pyspark.sql.types import StringType
from pyspark.sql.window import Window

SOURCE = "workspace.default.bronze_bpic_2019"
TARGET = "workspace.default.silver_bpic_2019"
KEY = ["case_concept_name", "concept_name", "time_timestamp"]

bronze = spark.table(SOURCE)
bronze_rows = bronze.count()

# Explizite Typen statt inferSchema
casts = {
    "time_timestamp": "timestamp",
    "cumulative_net_worth_eur": "double",
    "case_purchasing_document": "long",
    "case_item": "long",
    "case_gr_based_inv_verif": "boolean",
    "case_goods_receipt": "boolean",
}
silver = bronze
for name, dtype in casts.items():
    silver = silver.withColumn(name, col(name).cast(dtype))

# Deduplizierung auf dem semantischen Schlüssel
silver = silver.dropDuplicates(KEY)
dedup_rows = silver.count()

# Gültiger Zeitraum: 2018 bis 2020
silver = silver.filter(to_date("time_timestamp").between("2018-01-01", "2020-12-31"))
valid_rows = silver.count()

# trim, leere Strings zu null
for field in silver.schema.fields:
    if isinstance(field.dataType, StringType):
        silver = silver.withColumn(field.name, when(trim(col(field.name)) != "", trim(col(field.name))))

silver = silver.dropna(subset=KEY)

case = Window.partitionBy("case_concept_name")
silver = (
    silver.withColumn("event_date", to_date("time_timestamp"))
    .withColumn("case_start_timestamp", spark_min("time_timestamp").over(case))
    .withColumn("event_number_in_case", row_number().over(case.orderBy("time_timestamp", "concept_name")))
    .withColumn("silver_ingestion_timestamp", current_timestamp())
    .withColumn("silver_pipeline_run_id", lit(str(uuid.uuid4())))
)

silver.write.format("delta").mode("overwrite").partitionBy("event_year", "event_month").saveAsTable(TARGET)

# Reconciliation und Assertions
result = spark.table(TARGET)
rows = result.count()
print(f"Bronze {bronze_rows} | Duplikate {bronze_rows - dedup_rows} | "
      f"außerhalb Zeitraum {dedup_rows - valid_rows} | Nulls {valid_rows - rows} | Silver {rows}")
assert 0 < rows <= bronze_rows
assert result.dropDuplicates(KEY).count() == rows
for name in KEY:
    assert result.filter(col(name).isNull()).count() == 0
