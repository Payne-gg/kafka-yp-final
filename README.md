# Market Analytics Platform (Kafka, TLS, ACL)

## Запуск и проверка

1) Python окружение
```
cd /home/bpp/market-platform
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Перед запуском приложений дождитесь готовности docker-инфры (secondary Kafka и Kafka Connect):
```
/home/bpp/market-platform/infra/docker/wait_ready.sh
```

2) Отправка данных магазинов (primary Kafka с TLS/SASL)
```
KAFKA_BOOTSTRAP_SERVERS="rc1b-5d80h8dbirp50mgv.mdb.yandexcloud.net:9091,rc1b-9k0r6b6caspcjthd.mdb.yandexcloud.net:9091,rc1b-k6jgp7986hdc0e2c.mdb.yandexcloud.net:9091" \
KAFKA_SASL_USERNAME=shop-producer KAFKA_SASL_PASSWORD=shop123! \
KAFKA_SSL_CA_LOCATION=/home/bpp/market-platform/kafka/certs/CA.pem \
python apps/shop/producer.py data/products.jsonl
```

3) Клиентские события
```
KAFKA_BOOTSTRAP_SERVERS=... KAFKA_SASL_USERNAME=client-producer KAFKA_SASL_PASSWORD=client123! \
KAFKA_SSL_CA_LOCATION=/home/bpp/market-platform/kafka/certs/CA.pem \
python apps/client/cli.py search --name "Смартфон" --user-id user_001
python apps/client/cli.py recommend --user-id user_001 --limit 3
```

4) Потоковый фильтр запрещённых (Kafka → Kafka, бан-лист в топике)
```
KAFKA_BOOTSTRAP_SERVERS="rc1b-5d80h8dbirp50mgv.mdb.yandexcloud.net:9091,rc1b-9k0r6b6caspcjthd.mdb.yandexcloud.net:9091,rc1b-k6jgp7986hdc0e2c.mdb.yandexcloud.net:9091" \
KAFKA_SASL_USERNAME=stream-processor KAFKA_SASL_PASSWORD=stream123! \
KAFKA_SSL_CA_LOCATION=/home/bpp/market-platform/kafka/certs/CA.pem \
KAFKA_BOOTSTRAP_SERVERS_SECONDARY=localhost:29092 \
nohup python apps/streaming/filter_kafka.py > data/filter_kafka.log 2>&1 & echo $! > data/filter_kafka.pid
```

5) Kafka Connect FileSink (второй кластер). Разрешённые товары пишутся в файл (StringConverter):
```
tail -n 5 /home/bpp/market-platform/data/allowed-products.out
```
Пример создания коннектора через REST:
```
curl -sS -X POST -H 'Content-Type: application/json' \
  --data '{
    "name":"allowed-products-file-sink",
    "config":{
      "connector.class":"org.apache.kafka.connect.file.FileStreamSinkConnector",
      "tasks.max":"1",
      "topics":"allowed-products",
      "file":"/data/allowed-products.out",
      "value.converter":"org.apache.kafka.connect.storage.StringConverter",
      "key.converter":"org.apache.kafka.connect.storage.StringConverter"
    }}' \
  http://localhost:8083/connectors
```

6) Аналитика (второй кластер):
```
nohup python apps/analytics/recommender.py > data/recommender.log 2>&1 & echo $! > data/recommender.pid
```

## Мониторинг
- Prometheus и Grafana запущены в Docker.
- Grafana: http://vm-ip-address:3000 (admin / admin)
- Источник Prometheus — подхватывается автоматически. Дашборд: Kafka Basic.
- Метрики: kafka_broker_topic_messages_in_per_sec, kafka_network_requests_per_sec (через JMX Exporter)
- Alertmanager: http://vm-ip-address:9093 (для просмотра активных алертов)

## Schema Registry
- Адрес: http://localhost:8081
- Сейчас для FileSink используется StringConverter (чистый JSON). При переходе на Avro/JSON Schema потребуется Registry.

## Логи и артефакты
- Хвосты и статусы сохраняются в `/home/bpp/market-platform/logs/`.

## Тестовые настройки (primary Kafka, TLS/SASL)
- Брокеры:
  - rc1b-5d80h8dbirp50mgv.mdb.yandexcloud.net:9091
  - rc1b-9k0r6b6caspcjthd.mdb.yandexcloud.net:9091
  - rc1b-k6jgp7986hdc0e2c.mdb.yandexcloud.net:9091
- CA: `/home/bpp/market-platform/kafka/certs/CA.pem`
- Механизм: SASL SCRAM-SHA-512

### Пользователи (для теста)
- shop-producer / shop123! — write в `shop-products`
- client-producer / client123! — write в `client-requests`
- client-consumer / consumer123! — read `client-requests`, `recommendations`
- stream-processor / stream123! — read `shop-products`, write `allowed-products`, `blocked-products`
- analytics / analytics123! — read/write `allowed-products`, `client-requests`, `analytics-raw`
- recommendation-service / recomm123! — read `analytics-raw`, write `recommendations`

### Топики (primary)
- shop-products: partitions=3, replication=3, min.insync.replicas=2, retention=7d, compression=lz4
- client-requests: partitions=3, replication=3, min.insync.replicas=2, retention=7d, compression=lz4
- allowed-products: partitions=3, replication=3, min.insync.replicas=2, retention=7d, compression=lz4
- blocked-products (опц.): partitions=1–3, replication=3, min.insync.replicas=2, retention=3d, compression=lz4
- recommendations: partitions=3, replication=3, min.insync.replicas=2, retention=2d, compression=lz4
- analytics-raw (опц.): partitions=3, replication=3, min.insync.replicas=2, retention=7d, compression=lz4

### Важные серверные параметры (primary)
- auto.create.topics.enable=false
- compression.type=lz4
- default.replication.factor=3
- num.partitions=3
- min.insync.replicas=2
- message.max.bytes=10485760
- sasl.enabled.mechanisms=SCRAM-SHA-512

## Второй кластер (docker)
- Bootstrap: `localhost:29092` (PLAINTEXT)
- Kafka Connect REST: `http://localhost:8083`
- FileStreamSink: пишет `allowed-products` → `/home/bpp/market-platform/data/allowed-products.out`
- MM2: источник primary (TLS/SASL), приёмник secondary (PLAINTEXT)

## Примеры CLI и проверки

### Бан‑лист (Kafka, compact topic)
```
# добавить в бан (ключ=product_id, значение="1")
KAFKA_BOOTSTRAP_SERVERS=... KAFKA_SASL_USERNAME=stream-processor KAFKA_SASL_PASSWORD=stream123! \
KAFKA_SSL_CA_LOCATION=/home/bpp/market-platform/kafka/certs/CA.pem \
python apps/streaming/banlist_kafka_cli.py ban 12345
# убрать из бана (tombstone)
KAFKA_BOOTSTRAP_SERVERS=... KAFKA_SASL_USERNAME=stream-processor KAFKA_SASL_PASSWORD=stream123! \
KAFKA_SSL_CA_LOCATION=/home/bpp/market-platform/kafka/certs/CA.pem \
python apps/streaming/banlist_kafka_cli.py unban 12345
```

### Потоковый фильтр (primary TLS/SASL -> produce в оба кластера)
```
KAFKA_BOOTSTRAP_SERVERS="rc1b-5d80h8dbirp50mgv.mdb.yandexcloud.net:9091,rc1b-9k0r6b6caspcjthd.mdb.yandexcloud.net:9091,rc1b-k6jgp7986hdc0e2c.mdb.yandexcloud.net:9091" \
KAFKA_SASL_USERNAME=stream-processor KAFKA_SASL_PASSWORD=stream123! \
KAFKA_SSL_CA_LOCATION=/home/bpp/market-platform/kafka/certs/CA.pem \
KAFKA_BOOTSTRAP_SERVERS_SECONDARY=localhost:29092 \
nohup python apps/streaming/filter_kafka.py > data/filter_kafka.log 2>&1 & echo $! > data/filter_kafka.pid
```

### Мост client-requests (primary -> secondary)
```
KAFKA_BOOTSTRAP_SERVERS="rc1b-5d80h8dbirp50mgv.mdb.yandexcloud.net:9091,rc1b-9k0r6b6caspcjthd.mdb.yandexcloud.net:9091,rc1b-k6jgp7986hdc0e2c.mdb.yandexcloud.net:9091" \
KAFKA_SASL_USERNAME=client-consumer KAFKA_SASL_PASSWORD=consumer123! \
KAFKA_SSL_CA_LOCATION=/home/bpp/market-platform/kafka/certs/CA.pem \
KAFKA_BOOTSTRAP_SERVERS_SECONDARY=localhost:29092 \
nohup python apps/streaming/bridge_client_requests.py > data/bridge_client.log 2>&1 & echo $! > data/bridge_client.pid
```

### Аналитика (secondary PLAINTEXT)
```
KAFKA_BOOTSTRAP_SERVERS_SECONDARY=localhost:29092 \
KAFKA_SECURITY_PROTOCOL_SECONDARY=PLAINTEXT \
nohup python apps/analytics/recommender.py > data/recommender.log 2>&1 & echo $! > data/recommender.pid
```

### Быстрые проверки во втором кластере
```
# allowed-products из Kafka (secondary)
sudo docker exec -e KAFKA_OPTS="" kafka-secondary \
  kafka-console-consumer --bootstrap-server kafka-secondary:9092 \
  --topic allowed-products --from-beginning --max-messages 5

# blocked-products
sudo docker exec -e KAFKA_OPTS="" kafka-secondary \
  kafka-console-consumer --bootstrap-server kafka-secondary:9092 \
  --topic blocked-products --from-beginning --max-messages 5

# dlq-filter (ошибки парсинга/фильтра)
sudo docker exec -e KAFKA_OPTS="" kafka-secondary \
  kafka-console-consumer --bootstrap-server kafka-secondary:9092 \
  --topic dlq-filter --from-beginning --max-messages 5

# client-requests
sudo docker exec -e KAFKA_OPTS="" kafka-secondary \
  kafka-console-consumer --bootstrap-server kafka-secondary:9092 \
  --topic client-requests --from-beginning --max-messages 5

# recommendations
sudo docker exec -e KAFKA_OPTS="" kafka-secondary \
  kafka-console-consumer --bootstrap-server kafka-secondary:9092 \
  --topic recommendations --from-beginning --max-messages 5

# dlq-analytics (ошибки аналитики)
sudo docker exec -e KAFKA_OPTS="" kafka-secondary \
  kafka-console-consumer --bootstrap-server kafka-secondary:9092 \
  --topic dlq-analytics --from-beginning --max-messages 5

# файл FileSink
tail -n 20 /home/bpp/market-platform/data/allowed-products.out
```

### Остановка фоновых процессов
```
kill $(cat data/filter_kafka.pid) 2>/dev/null || true
kill $(cat data/bridge_client.pid) 2>/dev/null || true
kill $(cat data/recommender.pid) 2>/dev/null || true
```
