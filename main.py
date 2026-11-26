import json
import random
import time

from kafka import KafkaProducer

UK_CITIES = [
    "London", "Birmingham", "Manchester", "Leeds", "Liverpool",
    "Sheffield", "Bristol", "Newcastle upon Tyne", "Nottingham", "Leicester",
    "Southampton", "Brighton", "Oxford", "Cambridge", "York",
    "Edinburgh", "Glasgow", "Aberdeen", "Dundee",
    "Cardiff", "Swansea", "Newport",
    "Belfast", "Derry",
]


def generate_data():
    data = {
        "user_id": random.getrandbits(32),
        "event_type": random.choice(["click", "view", "purchase"]),
        "country": "GB",
        "city": random.choice(UK_CITIES),
        "device": random.choice(["mobile", "desktop", "tablet"]),
        "product_id": random.getrandbits(32),
        "price": round(random.uniform(5, 500), 2),
        "quantity": random.randint(1, 100),
        "timestamp": int(time.time() * 1000),
    }
    return data


if __name__ == "__main__":
    topic_name = "ecommerce_data"

    producer = KafkaProducer(
        bootstrap_servers=["localhost:29092", "localhost:39092"],
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    count = 0
    while count < 10:
        count += 1
        record = generate_data()
        producer.send(topic_name, value=record)
        print(f"Record {count} sent: {record}")

    producer.flush()
    print("All records delivered to Kafka")
