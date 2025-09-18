#!/usr/bin/env python3
import json
import os
import time
from typing import Set
from confluent_kafka import Consumer, Producer

BANLIST_PATH = os.environ.get("BANLIST_PATH", "/home/bpp/market-platform/data/banlist.txt")
# Primary cluster (Yandex)
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS")
SASL_USER = os.environ.get("KAFKA_SASL_USERNAME", "stream-processor")
SASL_PASS = os.environ.get("KAFKA_SASL_PASSWORD", "stream123!")
CA_PATH = os.environ.get("KAFKA_SSL_CA_LOCATION", "/home/bpp/market-platform/kafka/certs/CA.pem")
# Secondary cluster (local docker)
BOOTSTRAP_SECONDARY = os.environ.get("KAFKA_BOOTSTRAP_SERVERS_SECONDARY", "localhost:29092")

INPUT_TOPIC = os.environ.get("SHOP_TOPIC", "shop-products")
ALLOWED_TOPIC = os.environ.get("ALLOWED_TOPIC", "allowed-products")
BLOCKED_TOPIC = os.environ.get("BLOCKED_TOPIC", "blocked-products")

KAFKA_CONF_C = {
    "bootstrap.servers": BOOTSTRAP,
    "group.id": "ban-filter-local",
    "auto.offset.reset": "earliest",
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "SCRAM-SHA-512",
    "sasl.username": SASL_USER,
    "sasl.password": SASL_PASS,
    "ssl.ca.location": CA_PATH,
}
KAFKA_CONF_P_PRIMARY = {k: v for k, v in KAFKA_CONF_C.items() if k not in {"group.id", "auto.offset.reset"}}
KAFKA_CONF_P_SECONDARY = {"bootstrap.servers": BOOTSTRAP_SECONDARY, "security.protocol": "PLAINTEXT", "compression.type": "lz4"}


def load_banlist() -> Set[str]:
    result: Set[str] = set()
    if os.path.exists(BANLIST_PATH):
        with open(BANLIST_PATH, "r", encoding="utf-8") as f:
            result = {line.strip() for line in f if line.strip()}
    return result


def main():
    consumer = Consumer(KAFKA_CONF_C)
    prod_primary = Producer(KAFKA_CONF_P_PRIMARY)
    prod_secondary = Producer(KAFKA_CONF_P_SECONDARY)
    consumer.subscribe([INPUT_TOPIC])
    ban = load_banlist()
    last_mtime = os.path.getmtime(BANLIST_PATH) if os.path.exists(BANLIST_PATH) else 0
    try:
        while True:
            if os.path.exists(BANLIST_PATH):
                mtime = os.path.getmtime(BANLIST_PATH)
                if mtime != last_mtime:
                    ban = load_banlist()
                    last_mtime = mtime
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                continue
            try:
                obj = json.loads(msg.value())
                pid = obj.get("product_id")
            except Exception:
                pid = None
            if pid and pid in ban:
                prod_primary.produce(BLOCKED_TOPIC, msg.value())
                prod_secondary.produce(BLOCKED_TOPIC, msg.value())
            else:
                prod_primary.produce(ALLOWED_TOPIC, msg.value())
                prod_secondary.produce(ALLOWED_TOPIC, msg.value())
            prod_primary.poll(0)
            prod_secondary.poll(0)
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()

if __name__ == "__main__":
    main()
