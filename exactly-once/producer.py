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
TRANSACTIONAL_ID = "producer-exactly-once"

def delivery_report(err, msg):
    if err is not None:
        print(f"Message delivery failed: {err}")
    else:
        print(f"Message sent to {msg.topic()} [{msg.partition()}]")

def main():
    # Exactly-Once: Idempotence + Transactions
    conf = {
        'bootstrap.servers': BOOTSTRAP_SERVERS,
        'enable.idempotence': True,
        'transactional.id': TRANSACTIONAL_ID,
        'acks': 'all',
        'retries': 5,
        'linger.ms': 5
    }

    producer = Producer(conf)

    print("Initializing transactions...")
    producer.init_transactions()

    print(f"Starting Producer (Exactly-Once) -> {TOPIC}")
    print("Press Ctrl+C to stop.")

    try:
        while True:
            # Begin Transaction
            producer.begin_transaction()

            try:
                log = generate_log()
                value = json.dumps(log)
                
                producer.produce(TOPIC, value.encode('utf-8'), callback=delivery_report)
                producer.poll(0)
                
                # Commit Transaction
                producer.commit_transaction()
                
                print("Transaction committed.")
                time.sleep(1)

            except Exception as e:
                print(f"Error: {e}")
                producer.abort_transaction()

    except KeyboardInterrupt:
        print("Stopping producer...")
    finally:
        producer.flush()

if __name__ == "__main__":
    main()
