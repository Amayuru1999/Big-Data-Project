import json
import time
import random
from kafka import KafkaProducer
from datetime import datetime

# Initialize Kafka Producer
# Connected to localhost on port 9092 mapped from Docker
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

TOPIC_NAME = "clickstream_topic"

CATEGORIES = ["Electronics", "Clothing", "Home", "Sports", "Toys"]
EVENT_TYPES = ["view", "add_to_cart", "purchase"]

EVENT_WEIGHTS = [85, 10, 5]

def generate_event():

    is_high_interest = random.random() < 0.2
    if is_high_interest:
        product_id = f"PROD_{random.randint(1, 5)}"
    else:
        product_id = f"PROD_{random.randint(6, 50)}"

    return {
        "user_id": f"USER_{random.randint(1000, 1100)}",
        "product_id": product_id,
        "category": random.choice(CATEGORIES),
        "event_type": random.choices(EVENT_TYPES, weights=EVENT_WEIGHTS, k=1)[0],
        "timestamp": datetime.utcnow().isoformat()
    }

if __name__ == "__main__":
    print(f"Starting Data Simulator... Sending to Kafka topic: '{TOPIC_NAME}'")
    try:
        while True:
            event = generate_event()
            producer.send(TOPIC_NAME, value=event)
            print(f"Sent: {event}")
            time.sleep(random.uniform(0.1, 1.0))
    except KeyboardInterrupt:
        print("\nSimulator stopped.")
    finally:
        producer.close()
