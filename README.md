# TP – Event Driven Architecture avec Kafka, Spring Cloud Stream et Kafka Streams

Projet reproduit **exactement** depuis le dépôt officiel indiqué dans la description de la vidéo pratique :

- Cours : <https://www.youtube.com/watch?v=6O5dQi3l-hU>
- TP pratique : <https://www.youtube.com/watch?v=8uY7JE_X_Fw>
- Code officiel : <https://github.com/mohamedYoussfi/event-driven-kafka-spring-cloud-stream>

Le projet officiel utilise Spring Boot `3.4.2`, Java `21`, Spring Cloud `2024.0.0`, le port `8080`, les topics `T1`, `T6`, `T7`, un supplier toutes les `200 ms` et une fenêtre Kafka Streams de `5 s`.

> `compose.yml` est le fichier officiel. `docker-compose.yml` en est une copie identique pour respecter l’énoncé du TP.

## 1. Démarrer ZooKeeper et Kafka avec Docker

Commande officielle du dépôt :

```powershell
docker compose up -d
docker compose ps
```

Conteneurs officiels : `zookeeper` et `broker`, images `confluentinc/cp-zookeeper:7.3.0` et `confluentinc/cp-kafka:7.3.0`.

> Sur ce Docker Desktop, ces images `7.3.0` plantent au démarrage avec une erreur JVM `CgroupV2Subsystem.getInstance`. Les fichiers officiels restent inchangés ; un override **temporaire, hors du projet**, suffit :
>
> ```powershell
> $override = "C:\Users\ASUS\AppData\Local\Temp\kafka-jvm-override.yml"
> @'
> services:
>   zookeeper:
>     environment:
>       KAFKA_OPTS: "-XX:-UseContainerSupport"
>       KAFKA_JMX_OPTS: " "
>   broker:
>     environment:
>       KAFKA_OPTS: "-XX:-UseContainerSupport"
>       KAFKA_JMX_OPTS: " "
> '@ | Set-Content $override
> docker compose -f compose.yml -f $override up -d
> ```
>
> C’est cet override qui a été utilisé pour la vérification end-to-end ; il ne modifie ni `compose.yml`, ni le code Java.

Le broker est accessible :

- depuis l’hôte : `localhost:9092`
- depuis un conteneur : `broker:9092` (ou `broker:29092` pour le listener interne)

## 2. Tester avec kafka-console-producer / kafka-console-consumer

Commandes du fichier officiel `commands.txt`, adaptées au topic de test `test` :

```powershell
docker exec broker kafka-topics --bootstrap-server broker:9092 --create --topic test --partitions 1 --replication-factor 1
docker exec -it broker kafka-console-producer --bootstrap-server broker:9092 --topic test
docker exec -it broker kafka-console-consumer --bootstrap-server broker:9092 --topic test --from-beginning
```

Vérifier les topics :

```powershell
docker exec broker kafka-topics --bootstrap-server broker:9092 --list
```

## 3. Lancer l’application

```powershell
mvn -q clean package -DskipTests
java -jar target/spring-kafka-0.0.1-SNAPSHOT.jar
```

> Le wrapper `mvnw` échoue dans ce dossier à cause de l’apostrophe dans `l'Ingénieur` ; utiliser `mvn`.

## 4. Les services du TP

| Service | Classe / fonction | Topic |
|---|---|---|
| Producer REST | `PageEventController#send` | topic donné en paramètre |
| Consumer Kafka | `PageEventHandler#pageEventConsumer` | `T1` |
| Supplier Kafka | `PageEventHandler#pageEventSupplier` | `T6` |
| Stream Processing | `PageEventHandler#kStream` | `T6` → `T7` |
| Analytics temps réel | `PageEventController#analytics` | store `count-store` |
| Application Web | `static/index.html` | `/analytics` |

Publier un événement :

```powershell
curl.exe "http://localhost:8080/publish?name=P1&topic=T1"
```

Voir le flux Kafka Streams (`count` par page sur 5 secondes) :

```powershell
docker exec -it broker kafka-console-consumer --bootstrap-server broker:9092 --topic T7 --property print.key=true --property print.value=true --property key.deserializer=org.apache.kafka.common.serialization.StringDeserializer --property value.deserializer=org.apache.kafka.common.serialization.LongDeserializer
```

Dashboard temps réel :

- <http://localhost:8080/>
- flux SSE : `curl.exe -N http://localhost:8080/analytics`

## 5. Tests et arrêt

```powershell
mvn -q test
docker compose -f compose.yml down -v
```

Si l’override temporaire ci-dessus a été utilisé :

```powershell
docker compose -f compose.yml -f "C:\Users\ASUS\AppData\Local\Temp\kafka-jvm-override.yml" down -v
```

## 6. Captures d’écran

Résultats obtenus en exécutant le projet en local. Les captures de commandes sont des rendus en image de leur sortie réelle.

### Conteneurs Docker et topics Kafka

![Conteneurs Docker et topics Kafka](screenshots/01-docker-kafka.png)

### Producer REST (`/publish` → `T1`)

![Producer REST](screenshots/02-rest-producer.png)

### Consumer Kafka (`T1`)

![Consumer Kafka](screenshots/03-consumer-t1.png)

### Kafka Streams : `count` par page (`T6` → `T7`)

![Résultats Kafka Streams sur T7](screenshots/04-kafka-streams-t7.png)

### Dashboard temps réel (P1 en vert, P2 en rouge)

![Dashboard temps réel](screenshots/05-dashboard.png)

### Flux SSE `/analytics`

![Flux SSE analytics](screenshots/06-analytics-sse.png)
