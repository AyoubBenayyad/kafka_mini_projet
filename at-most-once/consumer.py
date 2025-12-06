import sys
import os
import time
import json
from confluent_kafka import Consumer, KafkaError

TOPIC = "tp-semantiques"
GROUP_ID = "group-at-most-once"
BOOTSTRAP_SERVERS = "localhost:9092,localhost:9094,localhost:9095"

def main():
    conf = {
        'bootstrap.servers': BOOTSTRAP_SERVERS,
        'group.id': GROUP_ID,
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False
    }

    consumer = Consumer(conf)
    consumer.subscribe([TOPIC])

    print(f"Starting Consumer (At-Most-Once) group: {GROUP_ID}")
    print("Logic: COMMIT -> PROCESS")
    print("Press Ctrl+C to stop.")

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

            # 1. COMMIT FIRST (At-Most-Once)
            consumer.commit(message=msg, asynchronous=False)
            print(f"Commited offset {msg.offset()}")

            # 2. PROCESS
            value = msg.value().decode('utf-8')
            log_data = json.loads(value)
            
            print(f"Processing: [{log_data['method']}] {log_data['url']} (Status: {log_data['status']})")
            
            time.sleep(2) 
            
            print("Processing done.")
            print("-" * 20)

    except KeyboardInterrupt:
        print("Stopping consumer...")
    finally:
        consumer.close()

if __name__ == "__main__":
    main()
