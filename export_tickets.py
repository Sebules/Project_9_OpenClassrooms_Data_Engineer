from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import *

# Création de la session Spark  
spark = SparkSession\
    .builder\
    .appName("Redpanda Export Tickets valides")\
    .getOrCreate()

# lecture du flux de données depuis le topic Redpanda "tickets-validity"
df_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:19092") \
    .option("subscribe", "tickets-validity") \
    .option("startingOffsets", "earliest") \
    .load()

# Définition du schéma JSON pour les tickets clients validés
schema = StructType([
    StructField("key", StringType()),
    StructField("demande", StringType()),
    StructField("ValidTicket", TimestampType()),
    StructField("type", DoubleType()),
    StructField("urgence", DoubleType()),
    StructField("equipe", StringType())
])

#  parser le flux de données pour extraire les informations pertinentes
df_stream_parsed = df_stream.selectExpr(
       "CAST(value AS STRING) as value_json",
       "timestamp as kafka_timestamp",
       "offset", "partition"
   ).withColumn("data", from_json(col("value_json"), schema)) \
    .select("data.*", "kafka_timestamp", "offset", "partition")

# Écriture du flux de données transformé dans un fichier Parquet
query = df_stream_parsed.writeStream \
    .format("parquet") \
    .option("path", "export_tickets_valides") \
    .option("checkpointLocation", "chkpoint_export") \
    .trigger(processingTime="30 seconds") \
    .start()

query.awaitTermination()