from delta.tables import DeltaTable
from pyspark.sql.functions import col, lit, current_timestamp

target = DeltaTable.forPath(spark, "/mnt/silver/dim_customer")

# 1. Stage updates (rows that exist & changed) + brand new rows
staged = (source_df.alias("s")
    .join(target.toDF().filter("is_current = true").alias("t"), "cust_id", "left")
    .filter("t.cust_id IS NULL OR s.address <> t.address")
    .selectExpr("NULL as merge_key", "s.*")
    .unionByName(source_df.selectExpr("cust_id as merge_key", "*"))
)

# 2. Execute Merge
(target.alias("t").merge(staged.alias("s"), "t.cust_id = s.merge_key AND t.is_current = true")
    .whenMatchedUpdate(condition="t.address <> s.address", set={
        "is_current": lit(False),
        "end_date": current_timestamp()
    })
    .whenNotMatchedInsert(values={
        "cust_id": "s.cust_id",
        "address": "s.address",
        "is_current": lit(True),
        "start_date": current_timestamp(),
        "end_date": lit(None)
    }).execute()
)
