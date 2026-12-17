"""Small web app: each submitted order goes to Kafka."""
import json
import math
import os
import uuid
from datetime import datetime, timezone

from flask import Flask, jsonify, request
from kafka import KafkaProducer

app = Flask(__name__)
producer = KafkaProducer(
    bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
    acks="all",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

FORM = """
<h2>New Order</h2>
<form method="post" action="/order">
  <input name="customer" placeholder="Customer" required>
  <input name="product" placeholder="Product" required>
  <input name="quantity" type="number" min="1" placeholder="Quantity" required>
  <input name="price" type="number" min="0.01" step="0.01" placeholder="Price" required>
  <button>Submit</button>
</form>
"""


@app.get("/")
def home():
    return FORM


@app.post("/order")
def create_order():
    data = request.get_json(silent=True) or request.form
    try:
        customer = str(data["customer"]).strip()
        product = str(data["product"]).strip()
        quantity = int(data["quantity"])
        price = float(data["price"])
        if not (customer and product and quantity > 0
                and math.isfinite(price) and price > 0):
            raise ValueError
    except (KeyError, TypeError, ValueError):
        return jsonify(error="invalid order"), 400

    event = {
        "event_id": f"web-{uuid.uuid4()}",
        "source": "web",
        "customer": customer,
        "product": product,
        "quantity": quantity,
        "price": price,
        "created_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
    }
    producer.send("orders", event).get(timeout=10)
    return jsonify(status="queued", event_id=event["event_id"]), 201


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)
