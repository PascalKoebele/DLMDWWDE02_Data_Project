
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Create SparkSession
spark = (
    SparkSession.builder
    .appName("KafkaStreaming")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Read from Kafka topic "quality-controll"
kafka_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "quality-controll")
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")
    .load()
    
)

jsom_schema = (
        StructType()
        .add("ip", StringType())
        .add("temperature", StringType())
        .add("timestamp", FloatType())
    )


# Transform the Kafka stream to extract the value and timestamp
base_df = kafka_stream.selectExpr("CAST(value as STRING)", "timestamp")
base_df.printSchema()

messages = base_df.select(from_json(col("value"), jsom_schema).alias("Value"))
messages.printSchema()

exmessages = messages.selectExpr("value.ip","CAST(value.temperature AS INT) as temperature","value.timestamp")
exmessages.printSchema()
# Values are sent to the Kafka topic "aggregation" for further processing
ds = exmessages \
    .selectExpr("to_json(struct(*)) AS value") \
    .select("value") \
    .writeStream \
    .format("kafka") \
    .outputMode("append") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("topic","aggregation") \
    .option(
            "checkpointLocation",
            "/tmp/spark-checkpoint"
        ) \
    .start()

ds.awaitTermination()
