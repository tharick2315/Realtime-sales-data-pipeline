"""Reads new rows from MySQL and publishes them to Kafka."""
import json
import os
import time
from pathlib import Path

import mysql.connector
from kafka import KafkaProducer

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = "orders"
OFFSET_FILE = Path(os.getenv("OFFSET_FILE", "last_id.txt"))

producer = KafkaProducer(
    bootstrap_servers=KAFKA,
    acks="all",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)


def fetch_new_rows(last_id):
    conn = mysql.connector.connect(
        host=os.getenv("MYSQL_HOST", "localhost"),
        user=os.getenv("MYSQL_USER", "root"),
        password=os.environ["MYSQL_PASSWORD"],
        database="shop_db",
    )
    try:
        cur = conn.cursor(dictionary=True)
        cur.execute(
            "SELECT * FROM orders WHERE id > %s ORDER BY id LIMIT 500",
            (last_id,),
        )
        return cur.fetchall()
    finally:
        conn.close()


def main():
    last_id = int(OFFSET_FILE.read_text()) if OFFSET_FILE.exists() else 0
    while True:
        for row in fetch_new_rows(last_id):
            event = {
                "event_id": f"mysql-{row['id']}",
                "source": "mysql",
                "customer": row["customer"],
                "product": row["product"],
                "quantity": row["quantity"],
                "price": float(row["price"]),
                "created_at": row["created_at"].strftime("%Y-%m-%d %H:%M:%S"),
            }
            producer.send(TOPIC, event).get(timeout=10)  # wait for Kafka ack
            last_id = row["id"]
            OFFSET_FILE.write_text(str(last_id))
            print("sent", event["event_id"])
        time.sleep(5)


if __name__ == "__main__":
    main()
