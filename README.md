# Gérez des tickets clients avec Redpanda et PySpark
# Manage Customer Tickets with Redpanda and PySpark

> 🇫🇷 [Version française](#-français) · 🇬🇧 [English version](#-english)

---

## 🇫🇷 Français

### Contexte

Ce projet est un **Proof of Concept (POC)** réalisé pour InduTech, une entreprise venant de migrer vers **AWS** et **Redpanda**. L'objectif est de mettre en place un pipeline de données temps réel pour ingérer, traiter et analyser des tickets clients.

Chaque ticket contient :
- l'ID du ticket
- l'ID du client
- la date et l'heure de création
- la demande
- le type de demande
- la priorité

### Vue d'ensemble du pipeline

Le pipeline repose sur **4 scripts Python** qui se relaient autour de 3 topics Redpanda :

| # | Script | Rôle | Lit depuis | Écrit dans |
|---|---|---|---|---|
| 1 | `producer_tickets.py` | Génère des tickets aléatoires et les publie | — | topic `client_tickets` |
| 2 | `client_tickets_reader.py` | Valide et enrichit chaque ticket (validité, type court, urgence, équipe) | topic `client_tickets` | topic `tickets-validity` |
| 3 | `count_tickets_equipe.py` | Agrège le nombre de tickets par équipe | topic `tickets-validity` | topic `tickets-par-equipe` |
| 4 | `export_tickets.py` | Exporte les tickets validés en fichiers Parquet pour analyse | topic `tickets-validity` | fichiers Parquet (`export_tickets_valides/`) |

### Schéma du pipeline

```mermaid
flowchart TB
    P["1️⃣ producer_tickets.py\n(confluent-kafka)\nGénère des tickets aléatoires\n(id, id_client, demande, type_demande, priorite)"]

    T1[["Topic Redpanda\nclient_tickets"]]

    R["2️⃣ client_tickets_reader.py\n(PySpark Structured Streaming)\n- validTicket (Yes/No)\n- type (R/I/S)\n- urgence (1/2/3)\n- equipe (SAV/Support/Development)"]

    T2[["Topic Redpanda\ntickets-validity"]]

    C["3️⃣ count_tickets_equipe.py\n(PySpark, outputMode complete)\ngroupBy(equipe).count()"]
    E["4️⃣ export_tickets.py\n(PySpark writeStream)\nformat parquet"]

    T3[["Topic Redpanda\ntickets-par-equipe"]]
    PQ[("Fichiers Parquet\nexport_tickets_valides/")]
    PD["Analyse Pandas\n(pd.read_parquet)"]

    P -->|produce| T1
    T1 -->|readStream kafka| R
    R -->|writeStream kafka| T2
    T2 -->|readStream kafka| C
    T2 -->|readStream kafka| E
    C -->|writeStream kafka| T3
    E -->|writeStream parquet| PQ
    PQ --> PD

    style T1 fill:#fdebd0,stroke:#e67e22
    style T2 fill:#fdebd0,stroke:#e67e22
    style T3 fill:#fdebd0,stroke:#e67e22
    style R fill:#d6eaf8,stroke:#2980b9
    style C fill:#d6eaf8,stroke:#2980b9
    style E fill:#d6eaf8,stroke:#2980b9
    style PQ fill:#d5f5e3,stroke:#27ae60
    style PD fill:#d5f5e3,stroke:#27ae60
```

Le pipeline complet est ensuite conteneurisé via `docker-compose.yml` : un cluster Redpanda à 3 brokers + une console d'administration + 4 services applicatifs (`producer`, `tickets-reader`, `tickets-equipe`, `exporter`), chacun démarrant après vérification de santé (`healthcheck`) du service dont il dépend.

### Détail des 4 scripts

#### 1. `producer_tickets.py` — Génération des tickets

Génère des tickets clients aléatoires (ID ticket, ID client, date/heure, demande, type de demande, priorité) et les publie dans Redpanda via `confluent-kafka`.

```python
from confluent_kafka import Producer
import json
import time
import random

conf = {"bootstrap.servers": "redpanda-indutech-0:9092"}
producer = Producer(conf)

def delivery_report(err, msg):
    if err is not None:
        print(f"Echec de l'envoi dans Redpanda: {err}")
    else:
        print(f"Message envoyé dans Redpanda: topic={msg.topic()} partition={msg.partition()} offset={msg.offset()}")

topic = "client_tickets"

for i in range(1, 100):
    for j in range(random.randint(1, 10000)):
        ticket = {
            "id": i,
            "id_client": j,
            "date_et_heure": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime()),
            "demande": f"Demande du client {j} pour le ticket {i}",
            "type_demande": random.choice(["réclamation", "information", "suggestion"]),
            "priorite": random.choice(["basse", "moyenne", "haute"])
        }
        producer.produce(
            topic=topic,
            key=f"{i}-{j}-{time.strftime('%Y-%m-%d %H:%M:%S', time.localtime())}",
            value=json.dumps(ticket).encode('utf-8'),
            callback=delivery_report
        )
        producer.poll(0)
        time.sleep(1)
producer.flush()
```

#### 2. `client_tickets_reader.py` — Validation & enrichissement

Lit le flux du topic `client_tickets`, parse le JSON selon un schéma défini, puis enrichit chaque ticket avec :
- `validTicket` : `Yes` si `id > 1` et `id_client > 1`, sinon `No` ;
- `type` : version courte du type de demande (`R`, `I`, `S`) ;
- `urgence` : traduction de la priorité en niveau numérique (`1` = haute, `2` = moyenne, `3` = basse) ;
- **`equipe`** : équipe de support assignée selon le type de demande (`réclamation` → Équipe SAV, `information` → Équipe Support, `suggestion` → Équipe Development).

Le résultat est republié dans le topic `tickets-validity`.

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

spark = SparkSession.builder.appName("Client Tickets Reader").getOrCreate()

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "redpanda-indutech-0:9092") \
    .option("subscribe", "client_tickets") \
    .option("startingOffsets", "earliest") \
    .load()

jsonschema = StructType([
    StructField("id", IntegerType()),
    StructField("id_client", IntegerType()),
    StructField("date_et_heure", StringType()),
    StructField("demande", StringType()),
    StructField("type_demande", StringType()),
    StructField("priorite", StringType())
])

df = df \
    .select(from_json(col("value").cast(StringType()), jsonschema).alias("value")) \
    .select("value.*") \
    .withColumn('validTicket', when((col('id') > 1) & (col('id_client') > 1), "Yes").otherwise("No")) \
    .withColumn("type", when(col("type_demande") == "réclamation", "R")
                        .when(col("type_demande") == "information", "I")
                        .when(col("type_demande") == "suggestion", "S")
                        .otherwise("Unknown")) \
    .withColumn("urgence", when(col("priorite") == "basse", "3")
                          .when(col("priorite") == "moyenne", "2")
                          .when(col("priorite") == "haute", "1")
                          .otherwise("Unknown")) \
    .withColumn("equipe", when(col("type_demande") == "réclamation", "Equipe SAV")
                         .when(col("type_demande") == "information", "Equipe Support")
                         .when(col("type_demande") == "suggestion", "Equipe Development")
                         .otherwise("Unknown")) \
    .withColumn("key", concat(col("id").cast(StringType()), lit("-"), col("id_client").cast(StringType()), lit("-"), col("date_et_heure"))) \
    .withColumn("value", to_json(struct(col("demande"), col("validTicket"), col("type"), col("urgence"), col("equipe"))))

query = df.select("key", "value") \
    .writeStream \
    .format('kafka') \
    .option('kafka.bootstrap.servers', 'redpanda-indutech-0:9092') \
    .option('topic', 'tickets-validity') \
    .option('checkpointLocation', '/app/chkpoint') \
    .start()

query.awaitTermination()
```

#### 3. `count_tickets_equipe.py` — Répartition par équipe

Lit le flux `tickets-validity`, parse le JSON, puis **agrège en temps réel le nombre de tickets par équipe** (`groupBy("equipe").count()`), et republie ce comptage (mis à jour en continu, `outputMode("complete")`) dans le topic `tickets-par-equipe`.

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

spark = SparkSession.builder.appName("count_tickets_equipe").getOrCreate()

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "redpanda-indutech-0:9092") \
    .option("subscribe", "tickets-validity") \
    .option("startingOffsets", "earliest") \
    .load()

jsonschema = StructType([
    StructField("demande", StringType()),
    StructField("key", StringType()),
    StructField("validTicket", StringType()),
    StructField("type", StringType()),
    StructField("urgence", StringType()),
    StructField("equipe", StringType())
])

df_parsed = df.select(from_json(col("value").cast("string"), jsonschema).alias("data")).select("data.*")

# Comptage du nombre de tickets par équipe
df_count = df_parsed.groupBy("equipe").agg(count("*").alias("nombre_tickets"))

df_count_with_key = df_count.select(
    col("equipe").alias("key"),
    to_json(struct("equipe", "nombre_tickets")).alias("value")
)

query_count = df_count_with_key \
    .writeStream \
    .outputMode("complete") \
    .format('kafka') \
    .option('kafka.bootstrap.servers', 'redpanda-indutech-0:9092') \
    .option('topic', 'tickets-par-equipe') \
    .option('checkpointLocation', '/app/chkpoint_count') \
    .start()

query_count.awaitTermination()
```

Exemple de résultat consultable sur le topic `tickets-par-equipe` :

```json
{"equipe":"Equipe SAV","nombre_tickets":4}
{"equipe":"Equipe Support","nombre_tickets":4}
{"equipe":"Equipe Development","nombre_tickets":2}
```

#### 4. `export_tickets.py` — Export Parquet

Lit également le flux `tickets-validity`, ajoute les métadonnées Kafka (`kafka_key`, `kafka_timestamp`, `offset`, `partition`), puis **écrit en continu les tickets validés au format Parquet** dans le dossier `export_tickets_valides/`, avec un `checkpointLocation` dédié pour garantir la tolérance aux pannes (reprise sans perte ni doublon en cas de redémarrage).

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import *

spark = SparkSession.builder.appName("Redpanda Export Tickets valides").getOrCreate()

df_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "redpanda-indutech-0:9092") \
    .option("subscribe", "tickets-validity") \
    .option("startingOffsets", "earliest") \
    .load()

schema = StructType([
    StructField("demande", StringType()),
    StructField("validTicket", StringType()),
    StructField("type", StringType()),
    StructField("urgence", StringType()),
    StructField("equipe", StringType())
])

df_stream_parsed = df_stream.selectExpr(
        "CAST(key AS STRING) as kafka_key",
        "CAST(value AS STRING) as value_json",
        "timestamp as kafka_timestamp",
        "offset", "partition"
    ).withColumn("data", from_json(col("value_json"), schema)) \
     .select("data.*", "kafka_key", "kafka_timestamp", "offset", "partition")

query = df_stream_parsed.writeStream \
    .format("parquet") \
    .option("path", "/app/export_tickets_valides") \
    .option("checkpointLocation", "/app/chkpoint_export") \
    .start()

query.awaitTermination()
```

Les fichiers Parquet exportés sont ensuite relus et explorés avec pandas :

```python
import pandas as pd
df = pd.read_parquet("export_tickets_valides")  # lit tout le dossier automatiquement
df.head()
```

### Étape 1 — Configurer Redpanda

- Installation via Docker et le `docker-compose.yml` officiel Redpanda (quickstart mono-broker).
- Création du topic : `docker exec -it redpanda-0 rpk topic create client_tickets`
- Console d'administration accessible sur `http://localhost:8080/`.

### Étape 4 — Conteneurisation complète

Le `docker-compose.yml` final déploie :
- un **cluster Redpanda à 3 brokers** (`redpanda-indutech-0/1/2`) avec `healthcheck` sur chaque nœud ;
- une **console Redpanda** pour l'administration ;
- 4 services applicatifs, orchestrés dans l'ordre du pipeline grâce à `depends_on` :
  1. `producer` (attend que Redpanda et `tickets-reader` soient prêts) ;
  2. `tickets-reader` (job Spark, script `client_tickets_reader.py`) ;
  3. `tickets-equipe` (job Spark, script `count_tickets_equipe.py`, démarre après la fin du producteur) ;
  4. `exporter` (job Spark, script `export_tickets.py`, démarre après `tickets-equipe`).

Deux Dockerfiles sont utilisés :
- `Dockerfile.pyspark` (basé sur `apache/spark:4.2.0-scala2.13-java25-python3-ubuntu`) pour les 3 jobs Spark ;
- `Dockerfile.producer` (basé sur `python:3.12-slim`) pour le producteur.

### Structure du projet

```
container_for_indutech/
│   .python-version
│   client_tickets_reader.py
│   count_tickets_equipe.py
│   docker-compose.yml
│   Dockerfile.producer
│   Dockerfile.pyspark
│   export_tickets.py
│   main.py
│   producer_tickets.py
│   pyproject.toml
│   README.md
│   requirements.txt
│   uv.lock
│
└───export_tickets_valides/
```

### Commandes utiles de débogage

```powershell
# Repartir sur un checkpoint propre
Remove-Item -Recurse -Force chkpoint_count

# Réinitialiser complètement l'environnement Docker
docker compose down -v --rmi all --remove-orphans
docker compose up -d --build
```

### Prérequis

- Docker / Docker Compose
- Python 3.12 + `confluent-kafka`, `pandas`, `pyarrow`
- Java (requis par Spark) et PySpark (`pip install pyspark`)
- Environnement virtuel Python dédié pour Spark (recommandé en local, non nécessaire avec Docker)

---

## 🇬🇧 English

### Context

This project is a **Proof of Concept (POC)** built for InduTech, a company that just migrated to **AWS** and **Redpanda**. The goal is to set up a real-time data pipeline to ingest, process, and analyze customer support tickets.

Each ticket contains:
- ticket ID
- customer ID
- creation date and time
- the request text
- request type
- priority

### Pipeline overview

The pipeline is built around **4 Python scripts** that hand data off to each other through 3 Redpanda topics:

| # | Script | Role | Reads from | Writes to |
|---|---|---|---|---|
| 1 | `producer_tickets.py` | Generates random tickets and publishes them | — | `client_tickets` topic |
| 2 | `client_tickets_reader.py` | Validates and enriches each ticket (validity, short type, urgency, assigned team) | `client_tickets` topic | `tickets-validity` topic |
| 3 | `count_tickets_equipe.py` | Aggregates the ticket count per team | `tickets-validity` topic | `tickets-par-equipe` topic |
| 4 | `export_tickets.py` | Exports validated tickets to Parquet files for analysis | `tickets-validity` topic | Parquet files (`export_tickets_valides/`) |

### Pipeline diagram

```mermaid
flowchart TB
    P["1️⃣ producer_tickets.py\n(confluent-kafka)\nGenerates random tickets\n(id, id_client, demande, type_demande, priorite)"]

    T1[["Redpanda topic\nclient_tickets"]]

    R["2️⃣ client_tickets_reader.py\n(PySpark Structured Streaming)\n- validTicket (Yes/No)\n- type (R/I/S)\n- urgence (1/2/3)\n- equipe (SAV/Support/Development)"]

    T2[["Redpanda topic\ntickets-validity"]]

    C["3️⃣ count_tickets_equipe.py\n(PySpark, outputMode complete)\ngroupBy(equipe).count()"]
    E["4️⃣ export_tickets.py\n(PySpark writeStream)\nparquet format"]

    T3[["Redpanda topic\ntickets-par-equipe"]]
    PQ[("Parquet files\nexport_tickets_valides/")]
    PD["Pandas analysis\n(pd.read_parquet)"]

    P -->|produce| T1
    T1 -->|readStream kafka| R
    R -->|writeStream kafka| T2
    T2 -->|readStream kafka| C
    T2 -->|readStream kafka| E
    C -->|writeStream kafka| T3
    E -->|writeStream parquet| PQ
    PQ --> PD

    style T1 fill:#fdebd0,stroke:#e67e22
    style T2 fill:#fdebd0,stroke:#e67e22
    style T3 fill:#fdebd0,stroke:#e67e22
    style R fill:#d6eaf8,stroke:#2980b9
    style C fill:#d6eaf8,stroke:#2980b9
    style E fill:#d6eaf8,stroke:#2980b9
    style PQ fill:#d5f5e3,stroke:#27ae60
    style PD fill:#d5f5e3,stroke:#27ae60
```

The full pipeline is then containerized via `docker-compose.yml`: a 3-broker Redpanda cluster + an admin console + 4 application services (`producer`, `tickets-reader`, `tickets-equipe`, `exporter`), each starting only once its dependency's `healthcheck` passes.

### The 4 scripts in detail

#### 1. `producer_tickets.py` — Ticket generation

Generates random customer tickets (ticket ID, customer ID, timestamp, request text, request type, priority) and publishes them to Redpanda via `confluent-kafka`.

```python
from confluent_kafka import Producer
import json
import time
import random

conf = {"bootstrap.servers": "redpanda-indutech-0:9092"}
producer = Producer(conf)

def delivery_report(err, msg):
    if err is not None:
        print(f"Failed to deliver to Redpanda: {err}")
    else:
        print(f"Message delivered to Redpanda: topic={msg.topic()} partition={msg.partition()} offset={msg.offset()}")

topic = "client_tickets"

for i in range(1, 100):
    for j in range(random.randint(1, 10000)):
        ticket = {
            "id": i,
            "id_client": j,
            "date_et_heure": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime()),
            "demande": f"Request from customer {j} for ticket {i}",
            "type_demande": random.choice(["réclamation", "information", "suggestion"]),
            "priorite": random.choice(["basse", "moyenne", "haute"])
        }
        producer.produce(
            topic=topic,
            key=f"{i}-{j}-{time.strftime('%Y-%m-%d %H:%M:%S', time.localtime())}",
            value=json.dumps(ticket).encode('utf-8'),
            callback=delivery_report
        )
        producer.poll(0)
        time.sleep(1)
producer.flush()
```

#### 2. `client_tickets_reader.py` — Validation & enrichment

Reads the `client_tickets` stream, parses the JSON against a defined schema, then enriches each ticket with:
- `validTicket`: `Yes` if `id > 1` and `id_client > 1`, otherwise `No`;
- `type`: short code for the request type (`R`, `I`, `S`);
- `urgence`: priority translated into a numeric level (`1` = high, `2` = medium, `3` = low);
- **`equipe`**: support team assigned based on request type (`réclamation` → Customer Service Team, `information` → Support Team, `suggestion` → Development Team).

The result is republished to the `tickets-validity` topic.

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

spark = SparkSession.builder.appName("Client Tickets Reader").getOrCreate()

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "redpanda-indutech-0:9092") \
    .option("subscribe", "client_tickets") \
    .option("startingOffsets", "earliest") \
    .load()

jsonschema = StructType([
    StructField("id", IntegerType()),
    StructField("id_client", IntegerType()),
    StructField("date_et_heure", StringType()),
    StructField("demande", StringType()),
    StructField("type_demande", StringType()),
    StructField("priorite", StringType())
])

df = df \
    .select(from_json(col("value").cast(StringType()), jsonschema).alias("value")) \
    .select("value.*") \
    .withColumn('validTicket', when((col('id') > 1) & (col('id_client') > 1), "Yes").otherwise("No")) \
    .withColumn("type", when(col("type_demande") == "réclamation", "R")
                        .when(col("type_demande") == "information", "I")
                        .when(col("type_demande") == "suggestion", "S")
                        .otherwise("Unknown")) \
    .withColumn("urgence", when(col("priorite") == "basse", "3")
                          .when(col("priorite") == "moyenne", "2")
                          .when(col("priorite") == "haute", "1")
                          .otherwise("Unknown")) \
    .withColumn("equipe", when(col("type_demande") == "réclamation", "Equipe SAV")
                         .when(col("type_demande") == "information", "Equipe Support")
                         .when(col("type_demande") == "suggestion", "Equipe Development")
                         .otherwise("Unknown")) \
    .withColumn("key", concat(col("id").cast(StringType()), lit("-"), col("id_client").cast(StringType()), lit("-"), col("date_et_heure"))) \
    .withColumn("value", to_json(struct(col("demande"), col("validTicket"), col("type"), col("urgence"), col("equipe"))))

query = df.select("key", "value") \
    .writeStream \
    .format('kafka') \
    .option('kafka.bootstrap.servers', 'redpanda-indutech-0:9092') \
    .option('topic', 'tickets-validity') \
    .option('checkpointLocation', '/app/chkpoint') \
    .start()

query.awaitTermination()
```

#### 3. `count_tickets_equipe.py` — Team breakdown

Reads the `tickets-validity` stream, parses the JSON, then **aggregates the ticket count per team in real time** (`groupBy("equipe").count()`), and republishes this continuously updated count (`outputMode("complete")`) to the `tickets-par-equipe` topic.

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

spark = SparkSession.builder.appName("count_tickets_equipe").getOrCreate()

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "redpanda-indutech-0:9092") \
    .option("subscribe", "tickets-validity") \
    .option("startingOffsets", "earliest") \
    .load()

jsonschema = StructType([
    StructField("demande", StringType()),
    StructField("key", StringType()),
    StructField("validTicket", StringType()),
    StructField("type", StringType()),
    StructField("urgence", StringType()),
    StructField("equipe", StringType())
])

df_parsed = df.select(from_json(col("value").cast("string"), jsonschema).alias("data")).select("data.*")

# Count tickets per team
df_count = df_parsed.groupBy("equipe").agg(count("*").alias("nombre_tickets"))

df_count_with_key = df_count.select(
    col("equipe").alias("key"),
    to_json(struct("equipe", "nombre_tickets")).alias("value")
)

query_count = df_count_with_key \
    .writeStream \
    .outputMode("complete") \
    .format('kafka') \
    .option('kafka.bootstrap.servers', 'redpanda-indutech-0:9092') \
    .option('topic', 'tickets-par-equipe') \
    .option('checkpointLocation', '/app/chkpoint_count') \
    .start()

query_count.awaitTermination()
```

Example result on the `tickets-par-equipe` topic:

```json
{"equipe":"Equipe SAV","nombre_tickets":4}
{"equipe":"Equipe Support","nombre_tickets":4}
{"equipe":"Equipe Development","nombre_tickets":2}
```

#### 4. `export_tickets.py` — Parquet export

Also reads the `tickets-validity` stream, adds Kafka metadata (`kafka_key`, `kafka_timestamp`, `offset`, `partition`), then **continuously writes the validated tickets to Parquet** in the `export_tickets_valides/` folder, using a dedicated `checkpointLocation` for fault tolerance (resume without loss or duplication after a restart).

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import *

spark = SparkSession.builder.appName("Redpanda Export Tickets valides").getOrCreate()

df_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "redpanda-indutech-0:9092") \
    .option("subscribe", "tickets-validity") \
    .option("startingOffsets", "earliest") \
    .load()

schema = StructType([
    StructField("demande", StringType()),
    StructField("validTicket", StringType()),
    StructField("type", StringType()),
    StructField("urgence", StringType()),
    StructField("equipe", StringType())
])

df_stream_parsed = df_stream.selectExpr(
        "CAST(key AS STRING) as kafka_key",
        "CAST(value AS STRING) as value_json",
        "timestamp as kafka_timestamp",
        "offset", "partition"
    ).withColumn("data", from_json(col("value_json"), schema)) \
     .select("data.*", "kafka_key", "kafka_timestamp", "offset", "partition")

query = df_stream_parsed.writeStream \
    .format("parquet") \
    .option("path", "/app/export_tickets_valides") \
    .option("checkpointLocation", "/app/chkpoint_export") \
    .start()

query.awaitTermination()
```

The exported Parquet files are then read back and explored with pandas:

```python
import pandas as pd
df = pd.read_parquet("export_tickets_valides")  # reads the whole folder automatically
df.head()
```

### Step 1 — Set up Redpanda

- Installed via Docker using Redpanda's official `docker-compose.yml` (single-broker quickstart).
- Create the topic: `docker exec -it redpanda-0 rpk topic create client_tickets`
- Admin console available at `http://localhost:8080/`.

### Step 4 — Full containerization

The final `docker-compose.yml` deploys:
- a **3-broker Redpanda cluster** (`redpanda-indutech-0/1/2`) with a `healthcheck` on each node;
- a **Redpanda console** for administration;
- 4 application services, orchestrated in pipeline order via `depends_on`:
  1. `producer` (waits for Redpanda and `tickets-reader` to be ready);
  2. `tickets-reader` (Spark job running `client_tickets_reader.py`);
  3. `tickets-equipe` (Spark job running `count_tickets_equipe.py`, starts once the producer has completed);
  4. `exporter` (Spark job running `export_tickets.py`, starts after `tickets-equipe`).

Two Dockerfiles are used:
- `Dockerfile.pyspark` (based on `apache/spark:4.2.0-scala2.13-java25-python3-ubuntu`) for the 3 Spark jobs;
- `Dockerfile.producer` (based on `python:3.12-slim`) for the producer.

### Project structure

```
container_for_indutech/
│   .python-version
│   client_tickets_reader.py
│   count_tickets_equipe.py
│   docker-compose.yml
│   Dockerfile.producer
│   Dockerfile.pyspark
│   export_tickets.py
│   main.py
│   producer_tickets.py
│   pyproject.toml
│   README.md
│   requirements.txt
│   uv.lock
│
└───export_tickets_valides/
```

### Useful debugging commands

```powershell
# Reset to a clean checkpoint
Remove-Item -Recurse -Force chkpoint_count

# Fully reset the Docker environment
docker compose down -v --rmi all --remove-orphans
docker compose up -d --build
```

### Requirements

- Docker / Docker Compose
- Python 3.12 + `confluent-kafka`, `pandas`, `pyarrow`
- Java (required by Spark) and PySpark (`pip install pyspark`)
- Dedicated Python virtual environment for Spark (recommended locally, not needed with Docker)
