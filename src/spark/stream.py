
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Spark Session erstellen
spark = (
    SparkSession.builder
    .appName("KafkaStreaming")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Daten aus Kafka lesen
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
        .add("value", StringType())
        .add("timestamp", FloatType())
    )


# Kafka-Nachricht enthält zunächst Bytes
# Wir wandeln den Nachrichteninhalt in einen String um
base_df = kafka_stream.selectExpr("CAST(value as STRING)", "timestamp")
base_df.printSchema()

messages = base_df.select(from_json(col("value"), jsom_schema).alias("Value"))
messages.printSchema()

exmessages = messages.selectExpr("value.ip","CAST(value.value AS INT) as value","value.timestamp")
exmessages.printSchema()
# Ergebnisse ausgeben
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
