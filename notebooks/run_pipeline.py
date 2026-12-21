# Databricks notebook source
# MAGIC %md
# MAGIC # Supply Chain Lakehouse
# MAGIC Runs Bronze, Silver and Gold into Unity Catalog (`workspace.*`).

# COMMAND ----------

import sys

dbutils.widgets.text(
    "src_path", "/Workspace/Users/soumya1698@gmail.com/supply-chain-lakehouse/src"
)
sys.path.append(dbutils.widgets.get("src_path"))

# COMMAND ----------

from lakehouse.databricks_pipeline import run

run(spark)
