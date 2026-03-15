

from loguru import logger
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from src.base import HEART_DISEASE_SPARK_SCHEMA
from src.setting import KAFKA_BROKERS


spark = (SparkSession.builder
         .appName("MyApp")
         .config("spark.jars.packages", 
            "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1,"
            "org.apache.kafka:kafka-clients:3.6.0,"
            "org.apache.spark:spark-streaming-kafka-0-10_2.13:4.0.1")
         .master("local[*]")
        .getOrCreate())

print("Spark Session init")

df_heart_streaming_spark = (
    spark.readStream
    .format('kafka')
    .option("kafka.bootstrap.servers", KAFKA_BROKERS)
    .option("subscribe", "heart_disease")  
    .option("startingOffsets", "earliest")
    .load()
    .selectExpr('CAST(value as STRING) as json_string')
    .select(from_json(col('json_string'), HEART_DISEASE_SPARK_SCHEMA).alias('data'))
    .select('data.*')
)

query = (df_heart_streaming_spark.writeStream
    .outputMode("append")
    .format("console")
    .start())

logger.info("Streaming query started. Waiting for data...")
query.awaitTermination()