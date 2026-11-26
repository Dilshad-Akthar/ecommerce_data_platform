# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: curated product catalogue

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../../src"))

from ecommerce_ingestion.gold_pipeline import run_gold_pipeline

# COMMAND ----------

dbutils.widgets.text("source_table", "")
dbutils.widgets.text("target_table", "")

source_table = dbutils.widgets.get("source_table")
target_table = dbutils.widgets.get("target_table")

if not source_table or not target_table:
    raise ValueError("source_table and target_table are required")

# COMMAND ----------

run_gold_pipeline(spark, source_table, target_table)
