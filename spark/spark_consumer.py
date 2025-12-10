#!/usr/bin/env python3
"""
Spark micro-batch consumer: reads from Kafka topic 'iot_sensors',
parses JSON events, and writes partitioned Parquet files locally.
"""
import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_date
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType

def main(bootstrap_server, topic, output_path):
    # Create Spark session
    spark = SparkSession.builder \
        .appName("IoT Kafka Consumer") \
        .getOrCreate()

    # Define JSON schema
    schema = StructType([
        StructField("timestamp", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("temperature", DoubleType(), True),
        StructField("humidity", DoubleType(), True),
        StructField("battery", IntegerType(), True),
        StructField("location", StringType(), True)
    ])

    # Read from Kafka (micro-batch)
    df = spark.read \
        .format("kafka") \
        .option("kafka.bootstrap.servers", bootstrap_server) \
        .option("subscribe", topic) \
        .option("startingOffsets", "earliest") \
        .load()

    # Convert value from bytes to string and parse JSON
    df_parsed = df.selectExpr("CAST(value AS STRING) as json_str") \
                  .select(from_json(col("json_str"), schema).alias("data")) \
                  .select("data.*")

    # Add date column for partitioning
    df_partitioned = df_parsed.withColumn("date", to_date(col("timestamp")))

    # Write to Parquet partitioned by date
    df_partitioned.write.mode("append") \
        .partitionBy("date") \
        .parquet(output_path)

    print(f"Batch written to {output_path}")
    spark.stop()

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap-server", default="localhost:9092")
    parser.add_argument("--topic", default="iot_sensors")
    parser.add_argument("--output-path", default="./data/output")
    args = parser.parse_args()

    main(args.bootstrap_server, args.topic, args.output_path)
