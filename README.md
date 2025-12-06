# TP Sémantiques Kafka

**Auteur** : Ayoub Benayyad

Ce dépôt contient mon travail pour le TP sur les sémantiques Kafka. J'ai implémenté les 3 modes de livraison (At-Most-Once, At-Least-Once, Exactly-Once) ainsi que les parties sur les Consumer Groups et la résilience (Chaos Monkey).

## Comment lancer le projet

### 1. Pré-requis
Il faut avoir Docker et Python installés.

### 2. Installation
J'ai utilisé un environnement virtuel pour les dépendances.

```bash
# Créer et activer le venv
python -m venv venv
.\venv\Scripts\activate  # Sur Windows

# Installer les libs (confluent-kafka, faker)
pip install -r requirements.txt
```

### 3. Lancer Kafka
Le cluster (3 brokers) se lance avec Docker Compose :
```bash
docker-compose up -d
```

## Organisation des dossiers
*   `at-most-once/`, `at-least-once/`, `exactly-once/` : Les scripts Python pour chaque sémantique.
*   `consumer-group/` : Démo du Lag avec 3 consommateurs.
*   `failure-scenarios/` : Le script `chaos_monkey.py`.
*   `utils/` : Le générateur de logs mockés.
*   `RAPPORT.md` : Mon rapport complet avec les réponses aux questions et les observations.
