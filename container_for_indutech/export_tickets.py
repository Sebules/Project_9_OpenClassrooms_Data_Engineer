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
    .option("kafka.bootstrap.servers", "redpanda-indutech-0:9092") \
    .option("subscribe", "tickets-validity") \
    .option("startingOffsets", "earliest") \
    .load()

# Définition du schéma JSON pour les tickets clients validés
schema = StructType([    
    StructField("demande", StringType()),
    StructField("validTicket", StringType()),
    StructField("type", StringType()),
    StructField("urgence", StringType()),
    StructField("equipe", StringType())
])

#  parser le flux de données pour extraire les informations pertinentes
df_stream_parsed = df_stream.selectExpr(
        "CAST(key AS STRING) as kafka_key",
       "CAST(value AS STRING) as value_json",
       "timestamp as kafka_timestamp",
       "offset", "partition"
   ).withColumn("data", from_json(col("value_json"), schema)) \
    .select("data.*", "kafka_key", "kafka_timestamp", "offset", "partition")

# Écriture du flux de données transformé dans un fichier Parquet
query = df_stream_parsed.writeStream \
    .format("parquet") \
    .option("path", "/app/export_tickets_valides") \
    .option("checkpointLocation", "/app/chkpoint_export") \
    .start()

query.awaitTermination()