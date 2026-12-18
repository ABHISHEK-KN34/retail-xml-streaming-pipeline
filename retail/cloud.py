"""Databricks entry point. Use one checkpoint per immutable feed."""

import re
from abc import ABC, abstractmethod

from pyspark.sql import functions as F

from .model import publish, timed


class SourceReader(ABC):
    @abstractmethod
    def stream(self, spark, path):
        """Return a streaming DataFrame of source documents."""


class XMLAutoLoader(SourceReader):
    def stream(self, spark, path):
        # Preserve the entire envelope, including files with no valid row tags.
        return (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "binaryFile")
            .option("cloudFiles.maxFilesPerTrigger", 100)
            .option("pathGlobFilter", "*.xml")
            .load(path)
            .select(
                F.col("path").alias("source"),
                F.sha2("content", 256).alias("file_hash"),
                F.decode("content", "UTF-8").alias("xml"),
                F.current_timestamp().alias("ingested_at"),
            )
        )


class CatalogLake:
    def __init__(self, catalog):
        if not re.fullmatch("[a-zA-Z_][a-zA-Z_0-9]*", catalog):
            raise ValueError("Expected a simple Unity Catalog identifier")
        self.catalog = catalog

    @timed
    def write(self, name, frame):
        frame.write.format("delta").mode("overwrite").saveAsTable(f"{self.catalog}.{name}")


def run(spark, catalog, reader=None):
    lake = CatalogLake(catalog)
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    volume = f"/Volumes/{catalog}/bronze"
    bronze = f"{catalog}.bronze.transactions"
    files = (reader or XMLAutoLoader()).stream(spark, f"{volume}/landing")
    query = (
        files.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{volume}/state/retail_xml_v1")
        .trigger(availableNow=True)
        .toTable(bronze)
    )
    query.awaitTermination()
    publish(spark.table(bronze), lake)
