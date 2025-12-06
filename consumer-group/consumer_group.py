import sys
import os
import time
import json
import threading
from confluent_kafka import Consumer, KafkaError

TOPIC = "tp-semantiques"
GROUP_ID = "group-lag-demo"
BOOTSTRAP_SERVERS = "localhost:9092,localhost:9094,localhost:9095"

def run_consumer(consumer_id, processing_time):
    conf = {
        'bootstrap.servers': BOOTSTRAP_SERVERS,
        'group.id': GROUP_ID,
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': True,
        'client.id': f'consumer-{consumer_id}'
    }

    consumer = Consumer(conf)
    consumer.subscribe([TOPIC])

    print(f"[Consumer {consumer_id}] Started (Processing time: {processing_time}s)")

    try:
        while True:
            msg = consumer.poll(1.0)

            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                else:
                    print(msg.error())
                    break

            print(f"[Consumer {consumer_id}] Processing Partition {msg.partition()} (Offset {msg.offset()})...")
            time.sleep(processing_time)
            print(f"[Consumer {consumer_id}] Done.")

    except Exception as e:
        print(f"[Consumer {consumer_id}] Error: {e}")
    finally:
        consumer.close()

def main():
    # 3 consumers with different speeds
    configs = [
        (1, 3), # Fast
        (2, 5), # Medium
        (3, 9)  # Slow
    ]

    print("Starting Consumer Group Demo...")
    print("Use 'docker exec -it kafka1 kafka-consumer-groups.sh --bootstrap-server kafka1:29092 --describe --group group-lag-demo' to see lag.")

    for cid, ptime in configs:
        t = threading.Thread(target=run_consumer, args=(cid, ptime))
        t.daemon = True
        t.start()

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("Stopping consumers...")

if __name__ == "__main__":
    main()
