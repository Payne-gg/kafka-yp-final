#!/usr/bin/env python3
import json
import os
import sys
from typing import Dict, Optional
from confluent_kafka import Consumer, Producer, KafkaException

PRIMARY_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS")
SASL_USER = os.environ.get("KAFKA_SASL_USERNAME", "stream-processor")
SASL_PASS = os.environ.get("KAFKA_SASL_PASSWORD", "stream123!")
CA_PATH = os.environ.get("KAFKA_SSL_CA_LOCATION", "/home/username/market-platform/kafka/certs/CA.pem")

SECONDARY_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS_SECONDARY", "localhost:29092")

INPUT_TOPIC = os.environ.get("SHOP_TOPIC", "shop-products")
BAN_TOPIC = os.environ.get("BANLIST_TOPIC", "banned-products")
ALLOWED_TOPIC = os.environ.get("ALLOWED_TOPIC", "allowed-products")
BLOCKED_TOPIC = os.environ.get("BLOCKED_TOPIC", "blocked-products")
DLQ_TOPIC = os.environ.get("DLQ_FILTER_TOPIC", "dlq-filter")


def build_primary_conf(group: str) -> Dict[str, str]:
    base = {
        "bootstrap.servers": PRIMARY_BOOTSTRAP,
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "SCRAM-SHA-512",
        "sasl.username": SASL_USER,
        "sasl.password": SASL_PASS,
        "ssl.ca.location": CA_PATH,
    }
    if group:
        base.update({
            "group.id": group,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "session.timeout.ms": 30000,
            "max.poll.interval.ms": 300000,
        })
    return base


def build_secondary_producer() -> Dict[str, str]:
    return {
        "bootstrap.servers": SECONDARY_BOOTSTRAP,
        "security.protocol": "PLAINTEXT",
        "compression.type": "lz4",
        "enable.idempotence": True,
        "acks": "all",
        "linger.ms": 25,
        "batch.size": 131072,
        "retries": 5,
        "delivery.timeout.ms": 120000,
    }


def build_primary_producer() -> Dict[str, str]:
    conf = build_primary_conf(group="")
    conf.update({
        "compression.type": "lz4",
        "enable.idempotence": True,
        "acks": "all",
        "linger.ms": 25,
        "batch.size": 131072,
        "retries": 5,
        "delivery.timeout.ms": 120000,
    })
    for k in ("group.id", "enable.auto.commit", "auto.offset.reset", "session.timeout.ms", "max.poll.interval.ms"):
        conf.pop(k, None)
    return conf


def send_dlq(prod: Producer, topic: str, payload: bytes, reason: str) -> None:
    headers = [("error.reason", reason.encode("utf-8"))]
    prod.produce(topic, payload, headers=headers)
    prod.poll(0)


def main() -> int:
    if not PRIMARY_BOOTSTRAP:
        print("KAFKA_BOOTSTRAP_SERVERS is required", file=sys.stderr)
        return 2

    consumer_data = Consumer(build_primary_conf(group="ban-filter-kafka"))
    consumer_ban = Consumer(build_primary_conf(group="ban-filter-kafka-ban"))
    prod_primary = Producer(build_primary_producer())
    prod_secondary = Producer(build_secondary_producer())

    # локальный кэш банов
    banned: Dict[str, bool] = {}

    consumer_ban.subscribe([BAN_TOPIC])
    consumer_data.subscribe([INPUT_TOPIC])

    try:
        while True:
            # обновление банлиста (не блокируя основное потребление)
            msg_b = consumer_ban.poll(0.05)
            if msg_b is not None and not msg_b.error():
                key = msg_b.key().decode("utf-8") if msg_b.key() else None
                if key:
                    if msg_b.value() is None:
                        banned.pop(key, None)
                    else:
                        banned[key] = True
                consumer_ban.commit(msg_b, asynchronous=False)

            msg = consumer_data.poll(0.5)
            if msg is None:
                continue
            if msg.error():
                # Ошибка брокера/партиции — пропускаем до следующего poll
                continue
            payload = msg.value()
            try:
                obj = json.loads(payload)
                pid: Optional[str] = obj.get("product_id") if isinstance(obj, dict) else None
            except Exception:
                # битое сообщение в DLQ
                send_dlq(prod_secondary, DLQ_TOPIC, payload, "json_decode_error")
                consumer_data.commit(msg, asynchronous=False)
                continue

            # фильтрация
            if pid and pid in banned:
                # Пишем в оба кластера, ошибки primary не фатальны
                try:
                    prod_primary.produce(BLOCKED_TOPIC, payload)
                except Exception:
                    pass
                prod_secondary.produce(BLOCKED_TOPIC, payload)
            else:
                try:
                    prod_primary.produce(ALLOWED_TOPIC, payload)
                except Exception:
                    pass
                prod_secondary.produce(ALLOWED_TOPIC, payload)
            prod_primary.poll(0)
            prod_secondary.poll(0)
            consumer_data.commit(msg, asynchronous=False)
    except KeyboardInterrupt:
        pass
    except KafkaException as e:
        # Не завершаем процесс на ошибках записи; они уже обрабатываются локально
        print(f"Kafka error (non-fatal): {e}", file=sys.stderr)
        return 0
    finally:
        consumer_ban.close()
        consumer_data.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())


