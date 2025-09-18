#!/usr/bin/env python3
import json
import os
import time
import click
import psycopg2
from psycopg2.extras import Json
from confluent_kafka import Producer

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "rc1b-5d80h8dbirp50mgv.mdb.yandexcloud.net:9091,rc1b-9k0r6b6caspcjthd.mdb.yandexcloud.net:9091,rc1b-k6jgp7986hdc0e2c.mdb.yandexcloud.net:9091")
SASL_USER = os.environ.get("KAFKA_SASL_USERNAME", "client-producer")
SASL_PASS = os.environ.get("KAFKA_SASL_PASSWORD", "client123!")
CA_PATH = os.environ.get("KAFKA_SSL_CA_LOCATION", "/home/bpp/market-platform/kafka/certs/CA.pem")
TOPIC = os.environ.get("CLIENT_TOPIC", "client-requests")
DB_URL = os.environ.get("DATABASE_URL", "")

KAFKA_CONFIG = {
    "bootstrap.servers": BOOTSTRAP,
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "SCRAM-SHA-512",
    "sasl.username": SASL_USER,
    "sasl.password": SASL_PASS,
    "ssl.ca.location": CA_PATH,
    "compression.type": "lz4",
}

producer = Producer(KAFKA_CONFIG)


def db_conn():
    if not DB_URL:
        return None
    try:
        return psycopg2.connect(DB_URL)
    except Exception:
        return None


def persist_to_db(conn, payload: dict):
    if not conn:
        return
    with conn:
        with conn.cursor() as cur:
            cur.execute(
                """CREATE TABLE IF NOT EXISTS client_requests (
                    id SERIAL PRIMARY KEY,
                    ts TIMESTAMP DEFAULT NOW(),
                    action VARCHAR(32),
                    query TEXT,
                    user_id TEXT,
                    payload JSONB
                )"""
            )
            cur.execute(
                "INSERT INTO client_requests(action, query, user_id, payload) VALUES (%s, %s, %s, %s)",
                (payload.get("action"), payload.get("query"), payload.get("user_id"), Json(payload)),
            )

@click.group()
def cli():
    pass

@cli.command()
@click.option("--name", required=True, help="Название товара для поиска")
@click.option("--user-id", required=False, default="user_001")
def search(name: str, user_id: str):
    event = {
        "action": "search",
        "query": name,
        "user_id": user_id,
        "ts": int(time.time()),
    }
    producer.produce(TOPIC, json.dumps(event).encode("utf-8"))
    producer.flush(5)
    conn = db_conn()
    persist_to_db(conn, event)
    if conn:
        conn.close()
    click.echo(f"Запрос поиска отправлен и сохранён: {name}")

@cli.command()
@click.option("--user-id", required=True)
@click.option("--limit", default=5)
def recommend(user_id: str, limit: int):
    event = {
        "action": "recommend_request",
        "user_id": user_id,
        "limit": limit,
        "ts": int(time.time()),
    }
    producer.produce(TOPIC, json.dumps(event).encode("utf-8"))
    producer.flush(5)
    conn = db_conn()
    persist_to_db(conn, event)
    if conn:
        conn.close()
    click.echo(f"Запрос рекомендаций отправлен: user={user_id}, limit={limit}")

if __name__ == "__main__":
    cli()
