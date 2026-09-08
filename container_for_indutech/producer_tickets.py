from confluent_kafka import Producer
import json
import time
import random

conf = {"bootstrap.servers": "redpanda-indutech-0:9092"} # lien externe vers le broker kafka indiqué dans le fichier docker-compose.yml
producer = Producer(conf) # création d'un producteur Kafka avec la configuration spécifiée

def delivery_report(err, msg): # fonction pour signaler la livraison des messages
    if err is not None:
        print(f"Echec de l'envoi dans Redpanda: {err}") # indique l'erreur si le message n'a pas été envoyé dans Redpanda       
    else:
        print(f"Message envoyé dans Redpanda: topic={msg.topic()} partition={msg.partition()} offset={msg.offset()}") # indique le topic, la partition et l'offset du message envoyé dans Redpanda

topic = "client_tickets" # nom du topic dans lequel on va envoyer les messages

for i in range(1,100): # boucle pour envoyer 100 messages
    for j in range(random.randint(1, 10000)): # boucle pour envoyer un nombre aléatoire numéro client
        ticket = {
            "id": i,
            "id_client":j,
            "date_et_heure": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime()),
            "demande": f"Demande du client {j} pour le ticket {i}",
            "type_demande": random.choice(["réclamation", "information", "suggestion"]),
            "priorite": random.choice(["basse", "moyenne", "haute"])

    }
    producer.produce(
        topic=topic, # topic dans lequel on va envoyer le message
        key=str(i)+"-"+str(j)+"-"+time.strftime("%Y-%m-%d %H:%M:%S", time.localtime()), # clé du message (ici l'id du ticket et l'id du client et la date et l'heure de la demande)
        value=json.dumps(ticket).encode('utf-8'), # valeur du message (ici le ticket en format JSON) et encodé en UTF-8
        callback=delivery_report # fonction de rappel pour signaler la livraison du message
    )
    producer.poll(0) # permet de traiter les messages en attente dans le buffer du producteur sinon, les messages ne seront pas envoyés tant que le buffer n'est pas plein
    time.sleep(1) # pause d'une seconde entre chaque envoi de message sinon, les messages seront envoyés trop rapidement et le producteur risque de saturer le buffer et de perdre des messages
producer.flush() # permet de vider le buffer du producteur et d'attendre que tous les messages en attente soient envoyés avant de quitter le programme