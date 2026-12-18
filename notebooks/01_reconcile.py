# Databricks notebook source
import sys
from pathlib import Path

sys.path.insert(0, str(Path.cwd().parent))
from retail.cloud import run

dbutils.widgets.text("catalog", "retail_demo")  # noqa: F821
run(spark, dbutils.widgets.get("catalog"))  # noqa: F821
