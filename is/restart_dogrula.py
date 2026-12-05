from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
df = spark.read.parquet("s3a://islenmis/akis/satis_olaylar/")
toplam = df.count()
tekil = df.select("olay_zamani", "siparis_id").distinct().count()
print(f"S3 Akis Toplam Satir: {toplam} | Tekil (olay_zamani, siparis_id): {tekil} | Tekrar: {toplam - tekil}")
