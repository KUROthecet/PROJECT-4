"""
mongo_producer.py
Đọc dữ liệu từ MongoDB glamira_db.summary → gửi vào Kafka topic 'product_view'

Usage:
    python mongo_producer.py 0   # gửi toàn bộ
"""

import json
import sys
import time
from datetime import datetime

import psycopg2
from kafka import KafkaProducer
from pymongo import MongoClient

# ── Config ─────────────────────────────────────
MONGO_URI = "mongodb://localhost:27017"
MONGO_DB = "glamira_db"

KAFKA_BROKERS = ["localhost:9094", "localhost:9194", "localhost:9294"]
KAFKA_TOPIC = "product_view"
KAFKA_USER = "kafka"
KAFKA_PASS = "UnigapKafka@2024"

PG_CONF = {
    "host": "localhost",
    "port": 5433,
    "dbname": "product_analytics",
    "user": "postgres",
    "password": "UnigapPostgres@123"
}

BATCH_SIZE = 10000


# ── Mongo → Kafka schema mapping ───────────────
def to_kafka_msg(doc: dict) -> dict:
    """Convert MongoDB document → Kafka message"""
    options = doc.get("option", []) or []

    clean_opts = []
    for o in options:
        if isinstance(o, dict):
            clean_opts.append({
                "option_id": str(o.get("option_id", "")),
                "option_label": str(o.get("option_label", "")),
            })

    return {
        "id": str(doc.get("_id", "")),
        "api_version": str(doc.get("api_version", "1.0")),
        "collection": str(doc.get("collection", "")),
        "current_url": str(doc.get("current_url", "")),
        "device_id": str(doc.get("device_id", "")),
        "email": str(doc.get("email_address", "")),
        "ip": str(doc.get("ip", "")),
        "local_time": str(doc.get("local_time",
                     datetime.now().strftime("%Y-%m-%d %H:%M:%S"))),
        "option": clean_opts,
        "product_id": str(doc.get("product_id", "")),
        "referrer_url": str(doc.get("referrer_url", "")),
        "store_id": str(doc.get("store_id", "")),
        "time_stamp": int(doc.get("time_stamp", 0)),
        "user_agent": str(doc.get("user_agent", "")),
    }


# ── Sync metadata Mongo → Postgres ─────────────
def sync_metadata(mongo_client, pg_conn):
    mongo_db = mongo_client[MONGO_DB]

    with pg_conn.cursor() as cur:
        # Products
        for doc in mongo_db["products"].find({}, {"product_id": 1, "product_name": 1}):
            pid = str(doc.get("product_id", ""))
            pname = str(doc.get("product_name", f"Product {pid}"))

            if pid:
                cur.execute("""
                    INSERT INTO dim_products (product_id, product_name, updated_at)
                    VALUES (%s, %s, NOW())
                    ON CONFLICT (product_id)
                    DO UPDATE SET product_name = EXCLUDED.product_name,
                                  updated_at = NOW()
                """, (pid, pname))

        # Countries (static mapping)
        country_map = {
            "cl": "Chile", "au": "Australia", "de": "Germany",
            "fr": "France", "es": "Spain", "it": "Italy",
            "uk": "United Kingdom", "pt": "Portugal",
            "pl": "Poland", "tr": "Turkey", "cz": "Czech Republic",
            "com": "Global", "vn": "Vietnam", "jp": "Japan",
            "kr": "South Korea", "us": "USA"
        }

        for code, name in country_map.items():
            cur.execute("""
                INSERT INTO dim_countries (country_code, country_name, updated_at)
                VALUES (%s, %s, NOW())
                ON CONFLICT (country_code)
                DO UPDATE SET country_name = EXCLUDED.country_name,
                              updated_at = NOW()
            """, (code, name))

    pg_conn.commit()


# ── Reset report tables ────────────────────────
def truncate_tables(pg_conn):
    tables = [
        "top_products_daily",
        "top_countries_daily",
        "top_referrers_daily",
        "store_views_by_country",
        "product_views_by_hour",
        "browser_os_views_by_hour"
    ]

    with pg_conn.cursor() as cur:
        for t in tables:
            cur.execute(f"TRUNCATE TABLE {t} RESTART IDENTITY")

    pg_conn.commit()


# ── Main pipeline ──────────────────────────────
def main():
    limit = int(sys.argv[1]) if len(sys.argv) > 1 else 1000

    print("Mongo → Kafka pipeline")

    # Connect DB
    pg_conn = psycopg2.connect(**PG_CONF)
    mongo_client = MongoClient(MONGO_URI)

    db = mongo_client[MONGO_DB]
    col = db["summary"]

    truncate_tables(pg_conn)
    sync_metadata(mongo_client, pg_conn)

    # Kafka producer
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKERS,
        security_protocol="SASL_PLAINTEXT",
        sasl_mechanism="PLAIN",
        sasl_plain_username=KAFKA_USER,
        sasl_plain_password=KAFKA_PASS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        compression_type="gzip",
        acks=1
    )

    # Mongo query
    query = {
        "collection": "view_product_detail",
        "product_id": {"$exists": True, "$ne": ""}
    }

    cursor = col.find(query, no_cursor_timeout=True)

    if limit > 0:
        cursor = cursor.limit(limit)

    sent = 0
    errors = 0
    start = time.time()

    for doc in cursor:
        try:
            producer.send(KAFKA_TOPIC, value=to_kafka_msg(doc))
            sent += 1

            if sent % BATCH_SIZE == 0:
                rate = sent / (time.time() - start)
                print(f"sent={sent:,} rate={rate:.0f}/s err={errors}")

        except Exception:
            errors += 1

    cursor.close()

    producer.flush()
    producer.close()

    mongo_client.close()
    pg_conn.close()

    elapsed = time.time() - start
    print(f"done sent={sent:,} err={errors} time={elapsed:.1f}s")


if __name__ == "__main__":
    main()