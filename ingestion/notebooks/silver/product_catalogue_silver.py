# Databricks notebook source
# MAGIC %md
# MAGIC # Silver: product catalogue transformation

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../../src"))

from ecommerce_ingestion.silver_pipeline import run_silver_pipeline

# COMMAND ----------

dbutils.widgets.text("source_table", "")
dbutils.widgets.text("target_table", "")

source_table = dbutils.widgets.get("source_table")
target_table = dbutils.widgets.get("target_table")

if not source_table or not target_table:
    raise ValueError("source_table and target_table are required")

# COMMAND ----------

run_silver_pipeline(spark, source_table, target_table)
