import json
import os
import time
from kafka import KafkaProducer, KafkaConsumer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "demo-topic")

def wait_for_kafka(max_seconds: int = 60):
    deadline = time.time() + max_seconds
    last_error = None
    while time.time() < deadline:
        try:
            admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP_SERVERS, client_id="demo-admin")
            admin.close()
            return
        except Exception as err:
            last_error = err
            time.sleep(2)
    raise RuntimeError(f"Kafka not available at {BOOTSTRAP_SERVERS}: {last_error}")

def ensure_topic():
    admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP_SERVERS, client_id="demo-admin")
    try:
        topic = NewTopic(name=TOPIC, num_partitions=1, replication_factor=1)
        admin.create_topics([topic], validate_only=False)
        print(f"Topic created: {TOPIC}")
    except TopicAlreadyExistsError:
        print(f"Topic already exists: {TOPIC}")
    finally:
        admin.close()

def produce_message(message: str):
    producer = KafkaProducer(bootstrap_servers=BOOTSTRAP_SERVERS, value_serializer=lambda v: json.dumps(v).encode("utf-8"))
    payload = {"message": message, "ts": int(time.time())}
    producer.send(TOPIC, payload)
    producer.flush()
    producer.close()
    print(f"Produced: {payload}")

def consume_one(timeout_ms: int = 10000):
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        group_id=f"demo-consumer-{int(time.time())}",
        consumer_timeout_ms=timeout_ms,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )
    for record in consumer:
        print(f"Consumed: {record.value}")
        consumer.close()
        return record.value
    consumer.close()
    raise RuntimeError("No messages consumed")

def main():
    print(f"Using broker: {BOOTSTRAP_SERVERS}")
    wait_for_kafka()
    ensure_topic()
    produce_message("hello from kafka_demo_project")
    consume_one()
    print("Done")

if __name__ == "__main__":
    main()
