from datetime import date
from decimal import Decimal
from pathlib import Path
from shutil import copy

import pytest
from deltalake import DeltaTable

from retail.local import LocalLake, session
from retail.model import checked, classify, publish
from retail.report import render

BASE = Path("data/inbox/retail_txn_0001.xml")


@pytest.fixture(scope="module")
def spark():
    s = session()
    yield s
    s.stop()


def read(lake, name, version=None):
    return (
        DeltaTable(str(lake.path(name)), version=version)
        .to_pyarrow_table(engine="datafusion")
        .to_pylist()
    )


def test_two_arrivals_and_replay(tmp_path, spark):
    lake = LocalLake(tmp_path / "delta")
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    for f in BASE.parent.glob("retail_txn*.xml"):
        copy(f, inbox)
    publish(lake.ingest(spark, inbox), lake)
    gold = "gold.daily_store_sales"
    initial = read(lake, gold)
    assert {r["store_id"]: r["collected_inr"] for r in initial} == {
        "ST-001": Decimal("446.00"),
        "WEB-INDIA": Decimal("141.08"),
    }
    assert read(lake, "silver.quarantine") == []
    assert len(read(lake, "silver.line_items")) == 3
    for f in Path("examples").glob("demo*.xml"):
        copy(f, inbox)
    copy(BASE, inbox / "retry.xml")
    publish(lake.ingest(spark, inbox), lake)
    assert lake.ingest(spark, inbox).count() == 5
    assert len(read(lake, "bronze.transactions")) == 5
    assert len(read(lake, "silver.orders")) == 3
    assert len(read(lake, "silver.payments")) == 4
    assert {r["reason"] for r in read(lake, "silver.quarantine")} == {
        "payment_mismatch",
        "duplicate_order",
    }
    assert sum(r["collected_inr"] for r in read(lake, gold)) == Decimal("1033.08")
    assert sum(r["orders"] for r in read(lake, gold) if r["event_date"] == date(2025, 9, 27)) == 1
    assert len(read(lake, gold, 0)) == 2
    report = render(lake.root)
    assert "1,033.08" in report and "Payment mismatch" in report
    publish(lake.ingest(spark, inbox), lake)
    assert sum(r["collected_inr"] for r in read(lake, gold)) == Decimal("1033.08")
    assert len(read(lake, "silver.quarantine")) == 2
    (inbox / "retry.xml").write_text("changed")
    with pytest.raises(ValueError, match="Immutable"):
        lake.ingest(spark, inbox)


def test_conflicts_and_document_errors(tmp_path, spark):
    sample = BASE.read_text()
    docs = {
        "one": sample,
        "two": sample.replace("CARD", "CASH"),
        "bad": "<Transactions><Transaction>",
        "legacy": "<Transactions><Transaction><StoreID>1</StoreID></Transaction></Transactions>",
        "empty": "<Transactions/>",
        "qty": sample.replace("<qty>2", "<qty>0"),
        "precision": sample.replace("120.50", "120.501"),
        "currency": sample.replace("INR", "USD"),
        "time": sample.replace("2025-09-26", "2025-02-30"),
    }
    for name, xml in docs.items():
        (tmp_path / f"{name}.xml").write_text(xml)
    result = classify(checked(LocalLake(tmp_path / "lake").ingest(spark, tmp_path)))
    assert {r.source.split(".")[0]: r.reason for r in result.collect()} == {
        "one": "conflicting_order",
        "two": "conflicting_order",
        "bad": "invalid_document",
        "legacy": "missing_identity",
        "empty": "invalid_document",
        "qty": "invalid_item",
        "precision": "invalid_item",
        "currency": "invalid_payment",
        "time": "invalid_timestamp",
    }


def test_multiple_transactions(tmp_path, spark):
    content = BASE.read_text().split("<Transactions>")[1].split("</Transactions>")[0]
    (tmp_path / "batch.xml").write_text(
        "<Transactions>" + content + content.replace("1001", "1005") + "</Transactions>"
    )
    result = checked(LocalLake(tmp_path / "lake").ingest(spark, tmp_path))
    assert [(r.position, r.reason) for r in result.orderBy("position").collect()] == [
        (0, None),
        (1, None),
    ]
