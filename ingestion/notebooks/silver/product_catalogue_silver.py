# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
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
dbutils.widgets.text("batch_id", "")

source_table = dbutils.widgets.get("source_table")
target_table = dbutils.widgets.get("target_table")
batch_id = dbutils.widgets.get("batch_id")

if not source_table or not target_table or not batch_id:
    raise ValueError("source_table, target_table and batch_id are required")

# COMMAND ----------

run_silver_pipeline(spark, source_table, target_table, batch_id)