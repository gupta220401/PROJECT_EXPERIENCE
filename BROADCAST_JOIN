from pyspark.sql.functions import broadcast
joined_df = large_fact_df.join(broadcast(small_dim_df), "branch_id", "left")
