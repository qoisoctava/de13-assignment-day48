import json
import uuid
import time
import random
from datetime import datetime, timezone, timedelta
from confluent_kafka import Producer

producer_config = {
    "bootstrap.servers": "kafka:9092"
}

producer = Producer(producer_config)

def delivery_report(err, msg):
    if err:
        print(f"❌ Delivery failed: {err}")
    else:
        print(f"✅ Delivered {msg.value().decode('utf-8')}")
        print(f"✅ Delivered to {msg.topic()} : partition {msg.partition()} : at offset {msg.offset()}")

# Valid event 
valid_event = {
    "user_id": "U12345",
    "amount": 150000,
    "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "source": "mobile"
}

# Invalid events
invalid_amount = {
    "user_id": "U11111",
    "amount": -500,                      # amount negatif
    "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "source": "mobile"
}

invalid_source = {
    "user_id": "U22222",
    "amount": 50000,
    "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "source": "atm"                      # source tidak dikenal
}

invalid_timestamp = {
    "user_id": "U33333",
    "amount": 75000,
    "timestamp": "bukan-timestamp",      # format timestamp salah
    "source": "web"
}

# Late events (timestamp > 3 menit lalu)
late_event_1 = {
    "user_id": "U44444",
    "amount": 100000,
    "timestamp": (datetime.now(timezone.utc) - timedelta(minutes=5)).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "source": "mobile"
}

late_event_2 = {
    "user_id": "U55555",
    "amount": 200000,
    "timestamp": (datetime.now(timezone.utc) - timedelta(minutes=10)).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "source": "web"
}

late_event_3 = {
    "user_id": "U66666",
    "amount": 300000,
    "timestamp": (datetime.now(timezone.utc) - timedelta(minutes=15)).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "source": "pos"
}

# Kirim Invalid Events

print('Menjalankan Invalid Events...')

events = [
    invalid_amount,
    invalid_source,
    invalid_timestamp,
    late_event_1,
    late_event_2,
    late_event_3,
]

for event in events:
    value = json.dumps(event).encode("utf-8")
    producer.produce(topic="transactions", value=value, callback=delivery_report)
    producer.flush()
    time.sleep(1)

print('Menjalankan Valid Events...')

# Kirim valid events, loop setiap 1-2 detik
while True:
    valid_event["user_id"] = f"U{random.randint(10000, 99999)}"
    valid_event["amount"] = random.randint(1, 10000000)
    valid_event["timestamp"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    valid_event["source"] = random.choice(["mobile", "web", "pos"])

    value = json.dumps(valid_event).encode("utf-8")
    producer.produce(topic="transactions", value=value, callback=delivery_report)
    producer.flush()
    time.sleep(random.uniform(1, 2))