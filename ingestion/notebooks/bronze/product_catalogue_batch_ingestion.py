# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze: product catalogue batch ingestion
# MAGIC Thin entry point. All logic lives in `src/ecommerce_ingestion/bronze_csv.py`.

# COMMAND ----------

import os
import sys
import uuid

# Make the bundle's src/ folder importable (notebook runs from notebooks/bronze/).
sys.path.append(os.path.abspath("../../src"))

from ecommerce_ingestion.bronze_csv import ingest_product_catalogue

# COMMAND ----------

dbutils.widgets.text("source_path", "")
dbutils.widgets.text("checkpoint_path", "")
dbutils.widgets.text("target_table", "")
dbutils.widgets.text("batch_id", "")

source_path = dbutils.widgets.get("source_path")
checkpoint_path = dbutils.widgets.get("checkpoint_path")
target_table = dbutils.widgets.get("target_table")
batch_id = dbutils.widgets.get("batch_id") or str(uuid.uuid4())

missing = [n for n, v in {
    "source_path": source_path,
    "checkpoint_path": checkpoint_path,
    "target_table": target_table,
}.items() if not v]
if missing:
    raise ValueError(f"Missing required parameters: {missing}")

# COMMAND ----------

ingest_product_catalogue(spark, source_path, checkpoint_path, target_table, batch_id)
print(f"Ingestion finished: {target_table} (batch_id={batch_id})")