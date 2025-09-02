from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, avg, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
from pyspark.sql.types import LongType
import json

spark = (SparkSession.builder
    .appName("StockMarketSimulation")
    # .config("spark.hadoop.fs.defaultFS", "hdfs://hadoop-namenode:9000")  # Disabled HDFS
    .config("spark.kafka.security.protocol", "PLAINTEXT")
    .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
    .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")  # Reduce logging noise

schema = StructType([
    StructField("ticker", StringType(), True),
    StructField("timestamp", LongType(), True),
    StructField("open", DoubleType(), True),
    StructField("high", DoubleType(), True),
    StructField("low", DoubleType(), True),
    StructField("close", DoubleType(), True),
    StructField("volume", IntegerType(), True)
])

df = (spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", "kafka:9092")
      .option("subscribe", "ticks.raw")
      .option("startingOffsets", "latest")
      .option("kafka.security.protocol", "PLAINTEXT")
      .load())


parsed = (df.selectExpr("CAST(value AS STRING)")
            .select(from_json(col("value"), schema).alias("data"))
            .select("data.*")
            # ms → timestamp
            .withColumn("event_time", (col("timestamp")/1000).cast("timestamp"))
            # ✅ tell Spark how late data can arrive
            .withWatermark("event_time", "5 minutes"))


candles = (parsed
    .groupBy(window(col("event_time"), "1 minute"), col("ticker"))
    .agg(avg("close").alias("avg_close"), avg("volume").alias("avg_volume")))


query1 = (candles.writeStream
    .format("parquet")
    .option("path", "/tmp/candles")
    .option("checkpointLocation", "/tmp/checkpoints/candles")
    .outputMode("append")
    .start())


predictions = candles.withColumn("predicted_price", col("avg_close") + 0.5)
print("Predictions DataFrame Schema:")
predictions.printSchema()

def send_to_kafka(df, epoch_id):
    rows = [json.loads(j) for j in df.toJSON().collect()]
    from kafka import KafkaProducer
    p = KafkaProducer(bootstrap_servers=["kafka:9092"],
                      value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                      api_version=(3, 6, 2))  # Match Kafka broker version
    print(f"✅ Sending {len(rows)} predictions to Kafka")
    for r in rows:
        p.send("predictions.next_candle", r)
    p.flush()  # Ensure messages are sent

print("Starting streaming queries...")

# Query 1: Write to parquet
query1 = (candles.writeStream
    .format("parquet")
    .option("path", "/tmp/candles")
    .option("checkpointLocation", "/tmp/checkpoints/candles")
    .outputMode("append")
    .start())
print("✅ Query 1 started: Writing candles to parquet")

# Query 2: Send predictions to Kafka
query2 = (predictions.writeStream
    .foreachBatch(send_to_kafka)
    .outputMode("update")
    .start())
print("✅ Query 2 started: Sending predictions to Kafka")

print("⏳ Waiting for queries to terminate...")
query1.awaitTermination()
query2.awaitTermination()
