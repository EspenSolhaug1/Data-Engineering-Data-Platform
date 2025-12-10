from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("TestKafka").getOrCreate()

df = spark.read.format("kafka") \
    .option("kafka.bootstrap.servers", "192.168.96.1:9092") \
    .option("subscribe", "iot_sensors") \
    .option("startingOffsets", "earliest") \
    .load()

df.selectExpr("CAST(value AS STRING)").show(10, truncate=False)
