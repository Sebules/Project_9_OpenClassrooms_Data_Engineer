import struct

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Création de la session Spark
spark = SparkSession\
    .builder\
    .appName("count_tickets_equipe")\
    .getOrCreate()

#  Lecture du flux de données depuis le topic Redpanda "tickets-validity"
df = spark\
    .readStream\
    .format("kafka")\
    .option("kafka.bootstrap.servers", "redpanda-indutech-0:9092")\
    .option("subscribe", "tickets-validity")\
    .option("startingOffsets", "earliest")\
    .load()

# Définition du schéma JSON pour les tickets clients validés
jsonschema = StructType([StructField("demande", StringType()),
                         StructField("key", StringType()),
                         StructField("validTicket", StringType()),
                         StructField("type", StringType()),
                         StructField("urgence", StringType()),
                         StructField("equipe", StringType())])

# Transformation du flux de données pour extraire les informations pertinentes et compter le nombre de tickets par équipe
df_parsed = df.select(
    from_json(col("value").cast("string"), jsonschema).alias("data")).select("data.*")

# Comptage du nombre de tickets par équipe
df_count = df_parsed.groupBy("equipe").agg(count("*").alias("nombre_tickets"))

# Transformation du flux de données pour créer les colonnes "key" et "value" pour l'écriture dans le topic Kafka "tickets-par-equipe"
df_count_with_key = df_count.select(
    col("equipe").alias("key"),
    to_json(struct("equipe", "nombre_tickets")).alias("value")
)

# Écriture du flux de données transformé dans le topic Kafka "tickets-par-equipe"
query_count = df_count_with_key \
    .writeStream \
    .outputMode("complete") \
    .format('kafka')\
    .option('kafka.bootstrap.servers', 'redpanda-indutech-0:9092')\
    .option("truncate", "false") \
    .option('topic', 'tickets-par-equipe')\
    .option('checkpointLocation', '/app/chkpoint_count')\
    .start()

query_count.awaitTermination()