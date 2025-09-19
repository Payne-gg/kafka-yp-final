#!/usr/bin/env python3
import json
import os
import time
from confluent_kafka import Consumer, Producer

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS_SECONDARY", "localhost:29092")
SECURITY_PROTOCOL = os.environ.get("KAFKA_SECURITY_PROTOCOL_SECONDARY", "PLAINTEXT")
CA_PATH = os.environ.get("KAFKA_SSL_CA_LOCATION_SECONDARY", "")
SASL_MECH = os.environ.get("KAFKA_SASL_MECH_SECONDARY", "")
SASL_USER = os.environ.get("KAFKA_SASL_USER_SECONDARY", "")
SASL_PASS = os.environ.get("KAFKA_SASL_PASS_SECONDARY", "")

consumer_conf = {
    "bootstrap.servers": BOOTSTRAP,
    "group.id": "analytics-recommender",
    "auto.offset.reset": "earliest",
    "security.protocol": SECURITY_PROTOCOL,
    "enable.auto.commit": False,
    "session.timeout.ms": 30000,
    "max.poll.interval.ms": 300000,
}
if SECURITY_PROTOCOL == "SASL_SSL":
    consumer_conf.update({
        "ssl.ca.location": CA_PATH,
        "sasl.mechanisms": SASL_MECH,
        "sasl.username": SASL_USER,
        "sasl.password": SASL_PASS,
    })

producer_conf = {
    "bootstrap.servers": BOOTSTRAP,
    "security.protocol": SECURITY_PROTOCOL,
    "compression.type": "lz4",
    "enable.idempotence": True,
    "acks": "all",
    "linger.ms": 25,
    "batch.size": 131072,
    "retries": 5,
    "delivery.timeout.ms": 120000,
}
producer_conf.update({k: v for k, v in consumer_conf.items() if k.startswith("ssl.") or k.startswith("sasl.")})

consumer = Consumer(consumer_conf)
producer = Producer(producer_conf)

consumer.subscribe(["allowed-products", "client-requests"])

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            continue
        if msg.topic() == "client-requests":
            try:
                event = json.loads(msg.value())
            except Exception:
                # отправляем в DLQ и подтверждаем смещение
                dlq_payload = msg.value() or b""
                # локальная публикация в DLQ (secondary), чтобы не зависеть от primary
                try:
                    producer.produce("dlq-analytics", dlq_payload)
                    producer.poll(0)
                except Exception:
                    pass
                consumer.commit(msg)
                continue
            rec = {
                "user_id": event.get("user_id", "unknown"),
                "items": ["12345", "23456"],
                "ts": int(time.time()),
            }
            producer.produce("recommendations", json.dumps(rec).encode("utf-8"))
            producer.flush(5)
        consumer.commit(msg)
except KeyboardInterrupt:
    pass
finally:
    consumer.close()
