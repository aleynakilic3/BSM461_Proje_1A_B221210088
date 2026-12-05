from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("gec30-kaynak").getOrCreate()
df = (spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", "kafka:29092")
      .option("subscribe", "satislar-gec30")
      .option("startingOffsets", "earliest")
      .load()
      .select(F.col("value").cast("string").alias("payload")))

q = (df.writeStream.format("parquet").outputMode("append")
     .option("path", "s3a://islenmis/deney_gec30_kaynak")
     .option("checkpointLocation", "s3a://islenmis/_cp_gec30_kaynak")
     .trigger(availableNow=True)
     .start())
q.awaitTermination()

print("Kaynak kayit sayisi:", spark.read.parquet("s3a://islenmis/deney_gec30_kaynak").count())
spark.stop()
