from pyspark.sql.window import Window
from pyspark.sql.functions import row_number, desc

w = Window.partitionBy("txn_id").orderBy(desc("updated_at"))
dedup_df = raw_df.withColumn("rn", row_number().over(w)).filter("rn = 1").drop("rn")
