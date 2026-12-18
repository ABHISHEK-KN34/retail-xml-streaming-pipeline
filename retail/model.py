"""Shared Spark transformations. One record per transaction until validation."""

import logging
from functools import wraps
from time import perf_counter

from pyspark.sql import Window
from pyspark.sql import functions as F

LOG = logging.getLogger("retail")

# Keep the corrupt-record column last. Spark XML maps the parsed array by position.
SCHEMA = """

Transaction ARRAY<STRUCT<
 order_id: STRING, order_ts: STRING, channel: STRING,
 customer: STRUCT<customer_id:STRING>,
 store: STRUCT<store_id:STRING,name:STRING,city:STRING,state:STRING,country:STRING>,
 items: STRUCT<item:ARRAY<STRUCT<sku:STRING,name:STRING,qty:STRING,
   unit_price:STRING,discount:STRING,tax:STRING>>>,
 payments: STRUCT<payment:ARRAY<STRUCT<method:STRING,amount:STRING,currency:STRING>>>,
 totals: STRUCT<subtotal:STRING,total_discount:STRING,total_tax:STRING,grand_total:STRING>
>>, _corrupt_record STRING
"""


def timed(fn):
    @wraps(fn)
    def measure(*args, **kwargs):
        start = perf_counter()
        try:
            return fn(*args, **kwargs)
        finally:
            LOG.info("stage=%s seconds=%.2f", fn.__name__, perf_counter() - start)

    return measure


def money(field):
    return f"case when {field} rlike '^[0-9]{{1,10}}([.][0-9]{{1,2}})?$' then try_cast({field} as decimal(12,2)) end"


def checked(bronze):
    parsed = bronze.withColumn("doc", F.from_xml("xml", SCHEMA, {"mode": "PERMISSIVE"}))
    rows = parsed.select(
        "source",
        "file_hash",
        "doc._corrupt_record",
        F.posexplode_outer("doc.Transaction").alias("position", "tx"),
    )
    typed = rows.selectExpr(
        "source",
        "file_hash",
        "position",
        "_corrupt_record",
        "tx.*",
        "try_cast(tx.order_ts as timestamp) as instant",
        f"""transform(tx.items.item, i -> named_struct('sku',trim(i.sku),'item_name',i.name,
        'qty',case when i.qty rlike '^[1-9][0-9]{{0,4}}$' then try_cast(i.qty as int) end,
        'unit_price',{money("i.unit_price")},'discount',{money("i.discount")},'tax',{money("i.tax")})) as lines""",
        f"""transform(tx.payments.payment, p -> named_struct('method',trim(p.method),
        'currency',p.currency,'amount',{money("p.amount")})) as tenders""",
        *[
            f"{money('tx.totals.' + k)} as {k}"
            for k in ("subtotal", "total_discount", "total_tax", "grand_total")
        ],
    )
    rules = {
        "invalid_document": "_corrupt_record is null and position is not null",
        "missing_identity": "length(trim(order_id))>0 and length(trim(store.store_id))>0 and length(trim(channel))>0",
        "invalid_timestamp": "instant is not null and order_ts rlike '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})$'",
        "invalid_item": """size(lines)>0 and forall(lines, i -> length(i.sku)>0 and i.qty>0
          and i.unit_price>=0 and i.discount between 0 and i.qty*i.unit_price and i.tax>=0)""",
        "invalid_payment": """size(tenders)>0 and forall(tenders, p -> length(p.method)>0
          and p.currency='INR' and p.amount>0)""",
        "subtotal_mismatch": "subtotal * 100 = aggregate(lines, 0L, (a,i) -> a + cast(i.qty*i.unit_price*100 as bigint))",
        "discount_mismatch": "total_discount * 100 = aggregate(lines, 0L, (a,i) -> a + cast(i.discount*100 as bigint))",
        "tax_mismatch": "total_tax * 100 = aggregate(lines, 0L, (a,i) -> a + cast(i.tax*100 as bigint))",
        "total_mismatch": "grand_total = subtotal-total_discount+total_tax",
        "payment_mismatch": "grand_total * 100 = aggregate(tenders, 0L, (a,p) -> a + cast(p.amount*100 as bigint))",
    }
    reason = F.lit(None).cast("string")
    for label, sql in reversed(rules.items()):
        reason = F.when(F.expr(sql), reason).otherwise(F.lit(label))
    return typed.withColumn("order_id", F.trim("order_id")).withColumn("reason", reason)


def classify(rows):
    # Only valid payloads participate in conflict detection.
    group = Window.partitionBy("order_id")
    signature = F.when(
        F.col("reason").isNull(),
        F.sha2(
            F.to_json(
                F.struct(
                    "instant", "channel", "store", "customer", "lines", "tenders", "grand_total"
                )
            ),
            256,
        ),
    )
    ranked = rows.withColumn("signature", signature).withColumn(
        "seq",
        F.row_number().over(
            group.orderBy(F.col("signature").asc_nulls_last(), "source", "file_hash", "position")
        ),
    )
    return ranked.withColumn(
        "reason",
        F.coalesce(
            "reason",
            F.when(
                F.min("signature").over(group) != F.max("signature").over(group),
                "conflicting_order",
            ).when(F.col("seq") > 1, "duplicate_order"),
        ),
    )


def tables(df):
    valid = df.where("reason is null")
    orders = valid.selectExpr(
        "order_id",
        "instant as order_ts",
        "to_date(from_utc_timestamp(instant,'Asia/Kolkata')) as event_date",
        "channel",
        "trim(store.store_id) as store_id",
        "store.name as store_name",
        "store.city as store_city",
        "store.state",
        "store.country",
        "customer.customer_id",
        "subtotal",
        "total_discount",
        "total_tax",
        "grand_total",
        "source",
    )
    yield "silver.orders", orders
    yield (
        "silver.line_items",
        valid.selectExpr("order_id", "posexplode(lines) as (line_no,i)").selectExpr(
            "order_id",
            "line_no",
            "i.*",
            "i.qty*i.unit_price as line_subtotal",
            "i.qty*i.unit_price-i.discount+i.tax as line_total",
        ),
    )
    yield (
        "silver.payments",
        valid.selectExpr("order_id", "posexplode(tenders) as (payment_no,p)").selectExpr(
            "order_id", "payment_no", "p.*"
        ),
    )
    yield (
        "silver.quarantine",
        df.where("reason is not null").select(
            "source", "file_hash", "position", "order_id", "reason"
        ),
    )
    yield (
        "gold.daily_store_sales",
        orders.groupBy("event_date", "store_id").agg(
            F.count("*").alias("orders"),
            F.sum("subtotal").alias("merchandise"),
            F.sum("total_discount").alias("discounts"),
            F.sum("total_tax").alias("tax_collected"),
            F.sum("grand_total").alias("collected_inr"),
            F.round(F.avg("grand_total"), 2).alias("avg_order_inr"),
        ),
    )


@timed
def publish(bronze, sink):
    evaluated = checked(bronze).persist()
    decisions = classify(evaluated).persist()
    try:
        for name, frame in tables(decisions):
            sink.write(name, frame)
    finally:
        decisions.unpersist()
        evaluated.unpersist()
