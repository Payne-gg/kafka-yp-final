#!/usr/bin/env python3
import json
import os
import sys
from typing import Iterator
from confluent_kafka import Producer

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "rc1b-5d80h8dbirp50mgv.mdb.yandexcloud.net:9091,rc1b-9k0r6b6caspcjthd.mdb.yandexcloud.net:9091,rc1b-k6jgp7986hdc0e2c.mdb.yandexcloud.net:9091")
SASL_USER = os.environ.get("KAFKA_SASL_USERNAME", "shop-producer")
SASL_PASS = os.environ.get("KAFKA_SASL_PASSWORD", "shop123!")
TOPIC = os.environ.get("SHOP_TOPIC", "shop-products")
CA_PATH = os.environ.get("KAFKA_SSL_CA_LOCATION", "/home/bpp/market-platform/kafka/certs/CA.pem")

CONFIG = {
    "bootstrap.servers": BOOTSTRAP,
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "SCRAM-SHA-512",
    "sasl.username": SASL_USER,
    "sasl.password": SASL_PASS,
    "ssl.ca.location": CA_PATH,
    "compression.type": "lz4",
    "message.max.bytes": 10485760,
}

def iter_json_lines(path: str) -> Iterator[bytes]:
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            json.loads(line)
            yield line.encode("utf-8")

def delivery(err, msg):
    if err is not None:
        print(f"Delivery failed: {err}", file=sys.stderr)

def main():
    if len(sys.argv) < 2:
        print("Usage: producer.py <path_to_products.jsonl>", file=sys.stderr)
        sys.exit(2)
    path = sys.argv[1]
    producer = Producer(CONFIG)
    sent = 0
    for payload in iter_json_lines(path):
        producer.produce(TOPIC, value=payload, on_delivery=delivery)
        sent += 1
        if sent % 100 == 0:
            producer.flush(5)
    producer.flush(10)
    print(f"Sent {sent} records to topic {TOPIC}")

if __name__ == "__main__":
    main()
