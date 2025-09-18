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
                event = {"user_id": "unknown"}
            rec = {
                "user_id": event.get("user_id", "unknown"),
                "items": ["12345", "23456"],
                "ts": int(time.time()),
            }
            producer.produce("recommendations", json.dumps(rec).encode("utf-8"))
            producer.flush(5)
except KeyboardInterrupt:
    pass
finally:
    consumer.close()
