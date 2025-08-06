import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StringType, BooleanType, TimestampType

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
PROCESSED_TOPIC = os.getenv("KAFKA_PROCESSED_TOPIC", "processed")

CASSANDRA_HOST = os.getenv("CASSANDRA_HOST", "cassandra")
CASSANDRA_KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "wiki")
CASSANDRA_TABLE = os.getenv("CASSANDRA_TABLE", "page_creations")

spark = SparkSession.builder \
    .appName("WriteToCassandra") \
    .config("spark.cassandra.connection.host", CASSANDRA_HOST) \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

df = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKER) \
    .option("subscribe", PROCESSED_TOPIC) \
    .load()

schema = StructType() \
    .add("meta", StructType().add("domain", StringType())) \
    .add("performer", StructType().add("user_id", StringType())) \
    .add("page_title", StringType()) \
    .add("dt", StringType())

json_df = df.selectExpr("CAST(value AS STRING)").alias("json") \
    .select(from_json(col("value"), schema).alias("data"))

result_df = json_df.select(
    col("data.performer.user_id").alias("user_id"),
    col("data.meta.domain").alias("domain"),
    col("data.dt").cast(TimestampType()).alias("created_at"),
    col("data.page_title").alias("page_title")
)

query = result_df.writeStream \
    .format("org.apache.spark.sql.cassandra") \
    .option("keyspace", CASSANDRA_KEYSPACE) \
    .option("table", CASSANDRA_TABLE) \
    .option("checkpointLocation", "/tmp/spark-checkpoint-cassandra") \
    .start()

query.awaitTermination()
