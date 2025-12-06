# Rapport TP Sémantiques Kafka

**Nom/Prénom**: Ayoub Benayyad

## Introduction
Dans ce TP, j'ai exploré les différentes sémantiques de livraison de messages avec Kafka : At-Most-Once, At-Least-Once et Exactly-Once. L'objectif était de comprendre comment configurer les producteurs et consommateurs pour obtenir ces comportements et d'observer leurs réactions face aux pannes.

## Environnement
J'ai utilisé un cluster Kafka composé de 3 brokers en mode Kraft, déployé via Docker Compose.

## 1. Création de Topic et Théorie

### Création du Topic
*   **Commande** : `docker exec -it kafka1 kafka-topics.sh --create --topic tp-semantiques --partitions 5 --replication-factor 3 --bootstrap-server localhost:9092`
*   **Méthode** : J'ai utilisé la CLI Kafka via Docker car c'est la méthode la plus directe pour scripter la création.
*   **Alternatives** : On aurait pu utiliser une UI comme Kafdrop ou l'API AdminClient en Python.

### Réponses aux questions
*   **Pourquoi RF=3 et Partitions=5 ?**
    *   **RF=3** : Pour la tolérance aux pannes. Avec un RF de 3, je peux perdre jusqu'à 2 brokers (selon la config `min.insync.replicas`) sans perdre de données.
    *   **Partitions=5** : Pour la scalabilité. Cela me permet d'avoir jusqu'à 5 consommateurs en parallèle dans mon groupe.
*   **ISR (In-Sync Replicas)** : C'est l'ensemble des réplicas qui sont à jour par rapport au leader. Seul un membre de l'ISR peut devenir leader si l'actuel tombe.
*   **min.insync.replicas** :
    *   C'est le nombre minimum de réplicas qui doivent confirmer l'écriture pour que le producteur (en `acks=all`) reçoive un succès.
    *   Par défaut c'est souvent 1.
    *   Bonne pratique : Pour RF=3, on le met souvent à 2. Ça garantit que la donnée est sur 2 disques au moins.

## 2. Comparaison des Types d'Écriture

| Type | Avantages | Inconvénients |
| :--- | :--- | :--- |
| **At Most Once** | Très rapide. | On peut perdre des messages. |
| **At Least Once** | Pas de perte de données. | On peut avoir des doublons. Un peu plus lent. |
| **Exactly Once** | Pas de perte, pas de doublons. | Plus lourd à mettre en place (transactions). |

## 3. At-Most-Once (Au plus une fois)
**Configuration** : `acks=0` côté producteur, commit manuel *avant* traitement côté consommateur.

### Observations
*   **Fonctionnement** : Le consommateur commit l'offset dès réception, puis traite le message.
*   **Test de panne** : J'ai tué le consommateur pendant le traitement (après le commit).
*   **Résultat** : Au redémarrage, le message en cours a été sauté. Il est définitivement perdu car Kafka pensait qu'il était déjà traité.

> ![Producer](./images/AtMostOnceProducer.png)
> ![Consumer](./images/AtMostOnceConsumer.png)

## 4. At-Least-Once (Au moins une fois)
**Configuration** : `acks=all` côté producteur, commit manuel *après* traitement côté consommateur.

### Observations
*   **Fonctionnement** : Le consommateur traite le message, et seulement ensuite il commit l'offset.
*   **Test de panne** : J'ai tué le consommateur juste après le traitement mais avant le commit.
*   **Résultat** : Au redémarrage, le consommateur a relu et retraité le même message. J'ai donc eu un doublon de traitement.

> ![Producer](./images/AtLeastOnceProducer.png)
> ![Consumer](./images/AtLeastOnceConsumer.png)

## 5. Exactly-Once (Exactement une fois)
**Configuration** : Utilisation des transactions (`init_transactions`, `begin_transaction`, `commit_transaction`) et `isolation.level='read_committed'`.

### Observations
*   **Fonctionnement** : Tout se passe dans une transaction. Les offsets ne sont validés que si la transaction est commitée.
*   **Test de panne** : Arrêt pendant le traitement.
*   **Résultat** : Au redémarrage, le message est relu proprement. Il n'y a pas de validation partielle. C'est la méthode la plus robuste.

> ![Producer](./images/ExactlyOnceProducer.png)
> ![Consumer](./images/ExactlyOnceConsumer.png)

## 6. Consumer Groups & Lag
**Objectif** : Voir comment le lag s'accumule avec des consommateurs de vitesses différentes.

### Configuration
J'ai lancé 3 consommateurs dans le groupe `group-lag-demo` :
*   C1 : Rapide (3s)
*   C2 : Moyen (5s)
*   C3 : Lent (9s)

### Analyse du Lag
Commande : `kafka-consumer-groups.sh --describe ...`

```text
GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID
group-lag-demo  tp-semantiques  1          12              35              23              consumer-1 (3s)
group-lag-demo  tp-semantiques  3          7               42              35              consumer-2 (5s)
group-lag-demo  tp-semantiques  4          5               40              35              consumer-3 (9s)
```

**Conclusion** : On voit bien que le lag est plus important sur les partitions gérées par les consommateurs lents. Si on ne fait rien, le retard va s'accumuler indéfiniment.

## 7. Scénarios de Panne (Chaos Monkey)
J'ai utilisé un script Python `chaos_monkey.py` pour arrêter aléatoirement les brokers.

### Test 1 : At-Least-Once (Robuste)

**Logs Bruts (Producteur)** :
```text
Message sent to tp-semantiques [1]
%6|1765046603.509|FAIL|rdkafka#producer-1| [thrd:localhost:9094/2]: localhost:9094/2: Disconnected: connection closed by peer: POLLHUP (after 98381ms in state UP)
Message sent to tp-semantiques [3]
...
%6|1765046626.216|FAIL|rdkafka#producer-1| [thrd:localhost:9092/1]: localhost:9092/1: Disconnected: connection closed by peer: POLLHUP (after 22996ms in state UP, 1 identical error(s) suppressed)      
Message sent to tp-semantiques [4]
```

**Logs Bruts (Consommateur)** :
```text
Processing: [POST] categories/blog (Status: 500) from 7.234.128.88 
Processing done.
Commited offset 15
--------------------
Processing: [PUT] posts/posts/wp-content (Status: 500) from 68.33.167.126
Processing done.
Commited offset 16
--------------------
Processing: [PUT] category (Status: 404) from 66.210.172.124       
Processing done.
Commited offset 17
--------------------
Processing: [PUT] posts/blog (Status: 200) from 38.48.200.92       
%6|1765046626.216|FAIL|rdkafka#consumer-1| [thrd:localhost:9092/1]: localhost:9092/1: Disconnected: connection closed by peer: POLLHUP (after 24772ms in state UP)
Processing done.
Commited offset 18
```

*   Le producteur a eu des erreurs de connexion (`POLLHUP`) mais a réessayé automatiquement.
*   Le consommateur s'est reconnecté à un autre broker.
*   **Bilan** : Aucune perte de message, juste un peu de latence.

### Test 2 : At-Most-Once (Fragile)
**Logs Bruts (Producteur)** :
```text
Message sent to tp-semantiques [2]
%6|1765046860.617|FAIL|rdkafka#producer-1| [thrd:localhost:9094/2]: localhost:9094/2: Disconnected: connection closed by peer: POLLHUP
Message sent to tp-semantiques [0]
Message sent to tp-semantiques [1]
...
```

**Logs Bruts (Consommateur)** :
```text
Commited offset 1
Processing: [DELETE] categories (Status: 500)
...
%6|1765046864.272|FAIL|rdkafka#consumer-1| [thrd:localhost:9094/2]: localhost:9094/2: Disconnected: connection closed by peer: POLLHUP
...
Commited offset 2
Processing: [DELETE] tag (Status: 301)
```

*   Le producteur a continué d'envoyer sans attendre de confirmation.
*   Le consommateur a raté tous les messages envoyés pendant la panne.
*   **Bilan** : Perte de données confirmée.

## Conclusion Générale
Ce TP m'a permis de bien visualiser les compromis à faire dans Kafka. Pour des logs non critiques, At-Most-Once suffit et est très rapide. Pour des données métier (commandes, paiements), Exactly-Once ou au moins At-Least-Once est indispensable malgré le coût en performance.
L'ajout de Consumer Groups est essentiel pour scaler la lecture, mais il faut surveiller le Lag.

## 8. Partie Optionnelle : Schémas (Avro, JSON, Protobuf)

Bien que nous n'ayons pas déployé de **Schema Registry** dans ce TP pour rester léger, voici comment nous aurions procédé pour implémenter la validation de schéma (ex: Avro).

### Pourquoi utiliser des schémas ?
Dans un système distribué, il est crucial que le producteur et le consommateur s'accordent sur le format des données.
*   **Contrat d'interface** : Garantit que les données envoyées respectent une structure précise.
*   **Évolution** : Permet de faire évoluer le schéma (ajout de champs) sans casser les consommateurs existants (compatibilité Forward/Backward).

### Exemple d'implémentation Théorique (Avro)

Il faudrait ajouter un service `schema-registry` dans le `docker-compose.yml`.

**Code Producteur (avec confluent-kafka)** :
```python
from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer

schema_str = """
{
  "namespace": "example.avro",
  "type": "record",
  "name": "Log",
  "fields": [
    {"name": "ip", "type": "string"},
    {"name": "status", "type": "int"}
  ]
}
"""

def main():
    schema_registry_conf = {'url': 'http://localhost:8081'}
    schema_registry_client = SchemaRegistryClient(schema_registry_conf)

    avro_serializer = AvroSerializer(schema_registry_client, schema_str)

    producer_conf = {
        'bootstrap.servers': 'localhost:9092',
        'key.serializer': StringSerializer('utf_8'),
        'value.serializer': avro_serializer
    }

    producer = SerializingProducer(producer_conf)
    # ... produce() comme d'habitude
```

Cela permettrait de rejeter automatiquement tout message ne respectant pas le format défini, ajoutant une couche de sécurité et de qualité de données supplémentaire.
