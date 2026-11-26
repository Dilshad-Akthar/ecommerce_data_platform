# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: curated product catalogue

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../../src"))

from ecommerce_ingestion.gold_pipeline import run_gold_pipeline

# COMMAND ----------

dbutils.widgets.text("batch_id", "")
dbutils.widgets.text("source_table", "")
dbutils.widgets.text("target_table", "")

batch_id = dbutils.widgets.get("batch_id")
source_table = dbutils.widgets.get("source_table")
target_table = dbutils.widgets.get("target_table")

if not source_table or not target_table or not batch_id:
    raise ValueError("Missing required parameters: source_table, target_table, or batch_id")

# COMMAND ----------

run_gold_pipeline(
    spark,
    source_table,
    target_table,
    batch_id,
)

# COMMAND ----------
