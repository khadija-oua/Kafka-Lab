from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (SparkSession.builder
         .appName("aggregate_gold")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog",
                 "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .getOrCreate())

bronze = spark.read.format("delta").load("hdfs://namenode:9000/delta/financial_bronze")

gold = (bronze
        .withColumn("ts_hour", F.date_trunc("hour", F.col("timestamp")))
        .groupBy("symbol", "ts_hour")
        .agg(
            F.avg("price").alias("avg_price"),
            F.min("price").alias("min_price"),
            F.max("price").alias("max_price"),
            F.count("*").alias("tick_count"),
        ))

(gold.write
     .format("delta")
     .mode("overwrite")
     .save("hdfs://namenode:9000/delta/financial_gold"))

print("Gold table written successfully.")
spark.stop()