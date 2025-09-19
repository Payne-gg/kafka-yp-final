#!/usr/bin/env python3
import os
import click
from confluent_kafka import Producer

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS")
SASL_USER = os.environ.get("KAFKA_SASL_USERNAME", "stream-processor")
SASL_PASS = os.environ.get("KAFKA_SASL_PASSWORD", "stream123!")
CA_PATH = os.environ.get("KAFKA_SSL_CA_LOCATION", "/home/username/market-platform/kafka/certs/CA.pem")
TOPIC = os.environ.get("BANLIST_TOPIC", "banned-products")

CONF = {
    "bootstrap.servers": BOOTSTRAP,
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "SCRAM-SHA-512",
    "sasl.username": SASL_USER,
    "sasl.password": SASL_PASS,
    "ssl.ca.location": CA_PATH,
    "compression.type": "lz4",
}

producer = Producer(CONF)


@click.group()
def cli() -> None:
    pass


@cli.command()
@click.argument("product_id")
def ban(product_id: str) -> None:
    producer.produce(TOPIC, key=product_id.encode("utf-8"), value=b"1")
    producer.flush(5)
    click.echo(f"Добавлен в бан-лист (Kafka): {product_id}")


@cli.command()
@click.argument("product_id")
def unban(product_id: str) -> None:
    producer.produce(TOPIC, key=product_id.encode("utf-8"), value=None)
    producer.flush(5)
    click.echo(f"Удалён из бан-листа (Kafka): {product_id}")


if __name__ == "__main__":
    cli()


