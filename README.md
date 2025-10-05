# Projet Kafka Spring Cloud Stream - Rapport d'Analyse et Guide d'Utilisation

## Objectif du Projet

Ce projet démontre l'utilisation de **Apache Kafka** et **Spring Cloud Streams** pour créer une architecture de microservices orientée événements. L'objectif principal est de développer une application capable de :

- Générer des événements de pages (PageEvent) via un service producer exposé par une API REST
- Consommer et traiter ces événements en temps réel
- Fournir un service supplier pour générer automatiquement des événements
- Implémenter du stream processing avec Kafka Streams pour analyser les données en temps réel (comptage des pages vues par fenêtre temporelle)
- Exposer une interface web pour visualiser les résultats d'analyse en temps réel via Server-Sent Events (SSE)

L'application utilise **Spring Cloud Function** pour définir les fonctions de traitement : Consumer, Supplier et Processor (KStream).

## Prérequis Techniques

### Logiciels Nécessaires
- **Java 21** (ou version compatible)
- **Maven 3.6+** pour la gestion des dépendances et la compilation
- **Docker et Docker Compose** pour l'environnement Kafka
- **Git** pour le versionnement du code

### Dépendances Maven (extraites du pom.xml)
- Spring Boot 3.5.6
- Spring Cloud Stream avec binder Kafka
- Spring Cloud Stream Binder Kafka Streams
- Spring Kafka
- Kafka Streams
- Lombok (pour la génération de code)

### Configuration Kafka
- **Topics** : T2 (input pour consumer), T3 (output supplier et input analytics), T4 (output analytics)
- **Store** : count-store (pour les comptages par fenêtre)
- **Fenêtrage** : 5 secondes pour l'analyse temps réel

## Architecture et Composants

### 1. Modèle de Données
- **PageEvent** : Record Java contenant :
  - `name` : Nom de la page (ex: "P1", "P2")
  - `user` : Utilisateur ("U1" ou "U2")
  - `date` : Timestamp de l'événement
  - `duration` : Durée de visite en millisecondes

### 2. Services Implémentés

#### Producer Service (REST Controller)
- **Endpoint** : `GET /publish?name=<page>&topic=<topic>`
- Utilise **StreamBridge** pour publier des événements Kafka
- Génère automatiquement un utilisateur aléatoire et une durée

#### Consumer Service
- Fonction Spring Cloud : `pageEventConsumer`
- Affiche les événements reçus sur la console
- Destination : Topic T2

#### Supplier Service
- Fonction Spring Cloud : `pageEventSupplier`
- Génère automatiquement des événements toutes les 200ms
- Destination : Topic T3

#### Analytics Service (Stream Processing)
- Fonction Spring Cloud : `kStreamKStreamFunction`
- **Filtrage** : Événements avec duration > 100ms
- **Agrégation** : Comptage par nom de page et par fenêtre de 5 secondes
- **Store** : Stockage des résultats dans "count-store"
- Destinations : Input T3, Output T4

#### Web Interface pour Analytics Temps Réel
- **Endpoint** : `GET /analytics` (produces TEXT_EVENT_STREAM_VALUE)
- Retourne un Flux Reactor avec les comptages par page toutes les secondes
- Utilise **InteractiveQueryService** pour interroger le store Kafka Streams
- Format : Server-Sent Events pour mise à jour temps réel

## Guide de Lancement et Utilisation

### Option 1 : Installation Manuelle de Kafka

#### 1. Télécharger Kafka
```bash
# Télécharger depuis le site officiel Apache Kafka
wget https://downloads.apache.org/kafka/3.6.0/kafka_2.13-3.6.0.tgz
tar -xzf kafka_2.13-3.6.0.tgz
cd kafka_2.13-3.6.0
```

#### 2. Démarrer Zookeeper
```bash
bin/zookeeper-server-start.sh config/zookeeper.properties
```

#### 3. Démarrer le Serveur Kafka
```bash
bin/kafka-server-start.sh config/server.properties
```

#### 4. Tester avec les Outils Console
```bash
# Créer un topic de test
bin/kafka-topics.sh --create --topic test-topic --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

# Producer console
bin/kafka-console-producer.sh --topic test-topic --bootstrap-server localhost:9092

# Consumer console (dans un autre terminal)
bin/kafka-console-consumer.sh --topic test-topic --bootstrap-server localhost:9092 --from-beginning
```

![Test Kafka Console Producer/Consumer](captures/kafka-cons-prod.png)

### Option 2 : Utilisation de Docker (Recommandé)

#### Créer le fichier docker-compose.yml
Le fichier `compose.yml` est déjà configuré avec :
- Zookeeper (port 2181)
- Kafka Broker (port 9092)

#### Démarrer les Conteneurs Docker
```bash
docker-compose -f compose.yml up -d
```

![Lancement Docker Compose](captures/lunch-compose.png)

#### Tester avec les Outils Console via Docker
```bash
# Accéder au conteneur Kafka
docker exec -it bdcc-kafla-broker bash

# Créer topic
kafka-topics --create --topic test-topic --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

# Producer
kafka-console-producer --topic test-topic --bootstrap-server localhost:9092

# Consumer
kafka-console-consumer --topic test-topic --bootstrap-server localhost:9092 --from-beginning
```

### Lancement de l'Application Spring

#### Compiler et Démarrer
```bash
mvn clean install
mvn spring-boot:run
```

L'application démarre sur le port 8080 avec les fonctions Spring Cloud définies.

#### Tests des Services

##### 1. Producer via REST Controller
```bash
curl "http://localhost:8080/publish?name=P1&topic=T2"
```

![Test REST Controller](captures/rest-contr.png)

##### 2. Consumer Spring
Les événements publiés sont consommés et affichés dans la console de l'application.

##### 3. Supplier Spring
Le supplier génère automatiquement des événements vers T3 toutes les 200ms.

![Supplier Spring](captures/supplier_spring.png)

##### 4. Stream Processing avec Kafka Streams
Le processor traite les événements de T3, filtre, compte par fenêtre et publie vers T4.

![Kafka Streams Processing](captures/kstream.png)

##### 5. Application Web pour Analytics Temps Réel
```bash
# Endpoint SSE pour visualisation temps réel
curl -N "http://localhost:8080/analytics"
```

Utilisez un client web ou une application pour consommer le stream SSE et afficher les comptages en temps réel.

![Web Stream Data Analytics](captures/web-stream-data.png)

### Flux de Données Complet
1. **REST API** → Publie vers T2
2. **Consumer** ← Lit depuis T2 (affichage console)
3. **Supplier** → Publie vers T3
4. **Analytics Processor** ← Lit depuis T3 → Traite → Publie vers T4
5. **Web Interface** ← Interroge le store "count-store" pour analytics temps réel

## Conclusion

Ce projet illustre parfaitement l'intégration de **Spring Cloud Streams** avec **Kafka** pour créer une architecture d'événements robuste et scalable. Les captures d'écran montrent le fonctionnement opérationnel de chaque composant :

- Installation et test manuel de Kafka
- Déploiement Docker simplifié
- Fonctionnement des services Spring (Consumer, Supplier, Processor)
- Interface web pour visualisation temps réel

L'utilisation de **Kafka Streams** permet un traitement temps réel efficace avec fenêtrage et stockage d'état, tandis que **Spring Cloud Function** offre une approche fonctionnelle déclarative pour les microservices.

Vidéo de démonstration : https://www.youtube.com/watch?v=8uY7JE_X_Fw&authuser=0

## Auteurs

- **Auteur** : YOUSSOUF TANGARA
- **Superviseur** : Mohammed Youssfi