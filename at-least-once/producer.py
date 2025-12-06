import sys
import os
import time
import json
from confluent_kafka import Producer

# Import utils
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from utils.log_generator import generate_log

TOPIC = "tp-semantiques"
BOOTSTRAP_SERVERS = "localhost:9092,localhost:9094,localhost:9095"

def delivery_report(err, msg):
    if err is not None:
        print(f"Message delivery failed: {err}")
    else:
        print(f"Message sent to {msg.topic()} [{msg.partition()}]")

def main():
    # At-Least-Once: acks=all, retries>0
    conf = {
        'bootstrap.servers': BOOTSTRAP_SERVERS,
        'acks': 'all',
        'retries': 5,
        'linger.ms': 5
    }

    producer = Producer(conf)

    print(f"Starting Producer (At-Least-Once) -> {TOPIC}")
    print("Press Ctrl+C to stop.")

    try:
        while True:
            log = generate_log()
            value = json.dumps(log)
            
            producer.produce(TOPIC, value.encode('utf-8'), callback=delivery_report)
            producer.poll(0)
            
            time.sleep(1)

    except KeyboardInterrupt:
        print("Stopping producer...")
    finally:
        producer.flush()

if __name__ == "__main__":
    main()
