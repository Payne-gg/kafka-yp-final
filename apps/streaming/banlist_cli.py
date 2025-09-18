#!/usr/bin/env python3
import os
import click
from confluent_kafka import Producer

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "rc1b-5d80h8dbirp50mgv.mdb.yandexcloud.net:9091,rc1b-9k0r6b6caspcjthd.mdb.yandexcloud.net:9091,rc1b-k6jgp7986hdc0e2c.mdb.yandexcloud.net:9091")
CA_PATH = os.environ.get("KAFKA_SSL_CA_LOCATION", "/home/bpp/market-platform/kafka/certs/CA.pem")
SASL_USER = os.environ.get("KAFKA_SASL_USERNAME", "stream-processor")
SASL_PASS = os.environ.get("KAFKA_SASL_PASSWORD", "stream123!")
TOPIC = os.environ.get("BANLIST_TOPIC", "banned-products")

KAFKA_CONFIG = {
    "bootstrap.servers": BOOTSTRAP,
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "SCRAM-SHA-512",
    "sasl.username": SASL_USER,
    "sasl.password": SASL_PASS,
    "ssl.ca.location": CA_PATH,
}

producer = Producer(KAFKA_CONFIG)

@click.group()
def cli():
    pass

@cli.command()
@click.argument("product_id")
def ban(product_id: str):
    producer.produce(TOPIC, key=product_id.encode(), value=b"1")
    producer.flush(5)
    click.echo(f"Добавлен в бан-лист: {product_id}")

@cli.command()
@click.argument("product_id")
def unban(product_id: str):
    producer.produce(TOPIC, key=product_id.encode(), value=None)
    producer.flush(5)
    click.echo(f"Удалён из бан-листа: {product_id}")

if __name__ == "__main__":
    cli()
