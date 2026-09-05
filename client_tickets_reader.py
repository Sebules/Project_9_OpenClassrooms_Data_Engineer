from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Création de la session Spark
spark = SparkSession\
    .builder\
    .appName("Client Tickets Reader")\
    .getOrCreate()

# Lecture du flux de données depuis le topic Redpanda "client_tickets"
df = spark\
    .readStream\
    .format("kafka")\
    .option("kafka.bootstrap.servers", "localhost:19092")\
    .option("subscribe", "client_tickets")\
    .option("startingOffsets", "earliest")\
    .load()

# Définition du schéma JSON pour les tickets clients
jsonschema = StructType([StructField("id", IntegerType()),
                         StructField("id_client", IntegerType()),
                         StructField("date_et_heure", StringType()),
                         StructField("demande", StringType()),
                         StructField("type_demande", StringType()),
                         StructField("priorite", StringType())])

# Transformation du flux de données pour extraire les informations pertinentes et déterminer la validité des tickets
df = df\
    .select(from_json(col("value").cast(StringType()), jsonschema).alias("value"))\
    .select("value.*")\
    .withColumn('validTicket', when((col('id') > 1) & (col('id_client') > 1), "Yes").otherwise("No"))\
    .withColumn("type", when(col("type_demande") == "réclamation", "R").when(col("type_demande") == "information", "I").when(col("type_demande") == "suggestion", "S").otherwise("Unknown"))\
    .withColumn("urgence", when(col("priorite") == "basse", "3").when(col("priorite") == "moyenne", "2").when(col("priorite") == "haute", "1").otherwise("Unknown"))\
    .withColumn("value", to_json(struct(col("demande"), col("validTicket"), col("type"), col("urgence")))) # Création d'une nouvelle colonne "value" contenant les informations pertinentes sous forme de JSON

# Écriture du flux de données transformé dans le topic Kafka "tickets-validity"
query = df\
    .select("value")\
    .writeStream\
    .format('kafka')\
    .option('kafka.bootstrap.servers', 'localhost:19092')\
    .option('topic', 'tickets-validity')\
    .option('checkpointLocation', 'chkpoint')\
    .start()

query.awaitTermination()