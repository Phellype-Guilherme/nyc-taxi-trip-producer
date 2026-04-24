# nyc-taxi-trip-producer

Microserviço Java 21 + Spring Boot que lê o CSV do **NYC Taxi Fare** e publica cada corrida como evento JSON no tópico Kafka `taxi-trips`.

## 🏗️ Arquitetura
```
train.csv → TripCsvReader → KafkaTemplate → tópico "taxi-trips"
```

## 🚀 Rodar isolado (sem o repo infra)
```bash
docker compose up        # sobe Kafka local + este service
```

## 🔗 Rodar integrado
Use o repo [nyc-taxi-platform-infra](#) com `docker-compose.dev.yml`.

## ⚙️ Variáveis
| Var | Default |
|-----|---------|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` |
| `KAFKA_TOPIC_TRIPS` | `taxi-trips` |
| `CSV_PATH` | `/data/train.csv` |

## 🧪 Testes
```bash
./mvnw test
```
