import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StringType, BooleanType, TimestampType

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
INPUT_TOPIC = os.getenv("KAFKA_INPUT_TOPIC", "input")
PROCESSED_TOPIC = os.getenv("KAFKA_PROCESSED_TOPIC", "processed")

spark = SparkSession.builder.appName("ProcessStream").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKER) \
    .option("subscribe", INPUT_TOPIC) \
    .load()

# Parse JSON value
schema = StructType() \
    .add("meta", StructType().add("domain", StringType())) \
    .add("performer", StructType().add("user_id", StringType()).add("user_is_bot", BooleanType())) \
    .add("page_title", StringType()) \
    .add("dt", StringType())

json_df = df.selectExpr("CAST(value AS STRING)").alias("json") \
    .select(from_json(col("value"), schema).alias("data"))

filtered_df = json_df.filter(
    (col("data.meta.domain").isin("en.wikipedia.org", "www.wikidata.org", "commons.wikimedia.org")) &
    (~col("data.performer.user_is_bot"))
)

query = filtered_df.selectExpr("CAST(to_json(data) AS STRING) as value") \
    .writeStream.format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKER) \
    .option("topic", PROCESSED_TOPIC) \
    .option("checkpointLocation", "/tmp/spark-checkpoint-processed") \
    .start()

query.awaitTermination()
