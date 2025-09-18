#!/usr/bin/env python3
import os
from confluent_kafka import Consumer, Producer

PRIMARY_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS")
SASL_USER = os.environ.get("KAFKA_SASL_USERNAME", "client-consumer")
SASL_PASS = os.environ.get("KAFKA_SASL_PASSWORD", "consumer123!")
CA_PATH = os.environ.get("KAFKA_SSL_CA_LOCATION", "/home/bpp/market-platform/kafka/certs/CA.pem")
SECONDARY_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS_SECONDARY", "localhost:29092")
TOPIC = os.environ.get("CLIENT_TOPIC", "client-requests")

conf_c = {
    "bootstrap.servers": PRIMARY_BOOTSTRAP,
    "group.id": "bridge-client-requests",
    "auto.offset.reset": "earliest",
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "SCRAM-SHA-512",
    "sasl.username": SASL_USER,
    "sasl.password": SASL_PASS,
    "ssl.ca.location": CA_PATH,
}
conf_p = {"bootstrap.servers": SECONDARY_BOOTSTRAP}


def main():
    consumer = Consumer(conf_c)
    producer = Producer(conf_p)
    consumer.subscribe([TOPIC])
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                continue
            producer.produce(TOPIC, msg.value())
            producer.poll(0)
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()

if __name__ == "__main__":
    main()
