from kafka import KafkaProducer
import json
import time
import random
from datetime import datetime
import uuid

# Kafka configuration
KAFKA_TOPIC = "events"
KAFKA_BROKER = "localhost:9093"

# Initialize Kafka producer
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Sample synthetic data pools
users = [f"user_{i}" for i in range(1, 21)]
actions = ['login', 'logout', 'purchase', 'add_to_cart', 'browse']
items = ['shoes', 'laptop', 'phone', 'headphones', 'book']

print(f"Producing synthetic events to topic '{KAFKA_TOPIC}'... Press Ctrl+C to stop.")

try:
    for i in range(5):
        event = {
            "event_id": str(uuid.uuid4()),
            "user_id": random.choice(users),
            "action": random.choice(actions),
            "item": random.choice(items),
            "price": round(random.uniform(10.0, 300.0), 2),
            "timestamp": datetime.utcnow().isoformat()
        }
        producer.send(KAFKA_TOPIC, event)
        print(f" Sent: {event}")
        time.sleep(1)  # Adjust to simulate faster/slower data rate
except KeyboardInterrupt:
    print("\nStopped producer.")
finally:
    producer.close()
