"""Small, single-writer demo using Spark SQL and delta-rs on Windows or Unix."""

import argparse
import hashlib
import logging
import os
from pathlib import Path

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.pandas.types import to_arrow_schema

from .model import publish


class LocalLake:
    def __init__(self, root):
        self.root = Path(root)

    def path(self, name):
        return self.root.joinpath(*name.split("."))

    def ingest(self, spark, inbox):
        path = self.path("bronze.transactions")
        rows = (
            DeltaTable(str(path)).to_pyarrow_table(engine="datafusion").to_pylist()
            if (path / "_delta_log").exists()
            else []
        )
        known = {r["source"]: r["file_hash"] for r in rows}
        new = []
        for file in sorted(Path(inbox).glob("*.xml")):
            raw = file.read_bytes()
            fingerprint = hashlib.sha256(raw).hexdigest()
            if file.name in known:
                if known[file.name] != fingerprint:
                    raise ValueError(f"Immutable landing file changed: {file.name}")
                continue
            new.append(
                {"source": file.name, "file_hash": fingerprint, "xml": raw.decode("utf-8-sig")}
            )
        if new:
            write_deltalake(str(path), pa.Table.from_pylist(new), mode="append")
        rows.extend(new)
        if not rows:
            raise ValueError("No XML files found")
        print(f"Bronze: {len(new)} new, {len(rows)} total")
        # Build JVM literals to avoid Python workers and Windows Hadoop binaries.
        return (
            spark.range(1)
            .select(
                F.explode(
                    F.array(
                        *[F.struct(*[F.lit(v).alias(k) for k, v in row.items()]) for row in rows]
                    )
                ).alias("doc")
            )
            .select("doc.*")
        )

    def write(self, name, frame):
        schema = to_arrow_schema(frame.schema)
        if "order_ts" in frame.columns:
            frame = frame.withColumn("order_ts", F.unix_micros("order_ts"))
        rows = frame.collect()
        table = pa.Table.from_pylist([r.asDict() for r in rows], schema=schema)
        write_deltalake(str(self.path(name)), table, mode="overwrite")
        print(f"{name}: {len(rows)} rows")
        if name.startswith("gold"):
            for row in sorted(rows):
                print(row.event_date, row.store_id, row.orders, "orders | INR", row.collected_inr)


def session():
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

    return (
        SparkSession.builder.master("local[2]")
        .appName("Retail reconciliation")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--inbox", type=Path, default="data/inbox")
    parser.add_argument("--lake", type=Path, default="lakehouse")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    spark = session()
    try:
        lake = LocalLake(args.lake)
        publish(lake.ingest(spark, args.inbox), lake)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
