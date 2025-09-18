#!/usr/bin/env python3
import os
import ssl
import json
import faust

BROKERS = os.environ.get(
    "KAFKA_BROKERS",
    "rc1b-5d80h8dbirp50mgv.mdb.yandexcloud.net:9091,rc1b-9k0r6b6caspcjthd.mdb.yandexcloud.net:9091,rc1b-k6jgp7986hdc0e2c.mdb.yandexcloud.net:9091",
)
SASL_USER = os.environ.get("KAFKA_SASL_USERNAME", "stream-processor")
SASL_PASS = os.environ.get("KAFKA_SASL_PASSWORD", "stream123!")
CA_PATH = os.environ.get("KAFKA_SSL_CA_LOCATION", "/home/bpp/market-platform/kafka/certs/CA.pem")

ssl_ctx = ssl.create_default_context(cafile=CA_PATH)

app = faust.App(
    "ban-filter-app",
    broker=f"kafka://{BROKERS}",
    value_serializer="raw",
    broker_credentials=faust.SASLCredentials(
        username=SASL_USER,
        password=SASL_PASS,
        mechanism="SCRAM-SHA-512",
        security_protocol="SASL_SSL",
        ssl_context=ssl_ctx,
    ),
)

shop_products = app.topic("shop-products", value_type=bytes)
allowed_products = app.topic("allowed-products", value_type=bytes)
blocked_products = app.topic("blocked-products", value_type=bytes)
banlist_topic = app.topic("banned-products", key_type=str, value_type=bytes)
banlist_table = app.Table("banlist", default=int, partitions=1)

@app.agent(banlist_topic)
async def banlist_agent(stream):
    async for key, value in stream.items():
        if value is None:
            banlist_table[key] = 0
        else:
            banlist_table[key] = 1

@app.agent(shop_products)
async def filter_products(stream):
    async for payload in stream:
        pid = None
        try:
            obj = json.loads(payload)
            pid = obj.get("product_id")
        except Exception:
            pid = None
        if pid and banlist_table.get(pid, 0) == 1:
            await blocked_products.send(value=payload)
        else:
            await allowed_products.send(value=payload)

if __name__ == "__main__":
    app.main()
