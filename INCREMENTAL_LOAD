max_wm = spark.sql("SELECT COALESCE(MAX(updated_at), '1900-01-01') FROM bronze.orders").collect()[0][0]

inc_df = (spark.read.format("jdbc")
    .option("url", jdbc_url)
    .option("query", f"SELECT * FROM dbo.orders WHERE updated_at > '{max_wm}'")
    .load()
)
