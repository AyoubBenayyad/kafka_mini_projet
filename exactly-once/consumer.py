import sys
import os
import time
import json
from confluent_kafka import Consumer, Producer, KafkaError, TopicPartition

TOPIC = "tp-semantiques"
GROUP_ID = "group-exactly-once"
BOOTSTRAP_SERVERS = "localhost:9092,localhost:9094,localhost:9095"
TRANSACTIONAL_ID_CONSUMER = "consumer-txn-exactly-once"

def main():
    consumer_conf = {
        'bootstrap.servers': BOOTSTRAP_SERVERS,
        'group.id': GROUP_ID,
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False,
        'isolation.level': 'read_committed'
    }

    consumer = Consumer(consumer_conf)
    consumer.subscribe([TOPIC])

    # Producer for committing offsets transactionally
    producer_conf = {
        'bootstrap.servers': BOOTSTRAP_SERVERS,
        'transactional.id': TRANSACTIONAL_ID_CONSUMER,
        'enable.idempotence': True
    }
    producer = Producer(producer_conf)
    producer.init_transactions()

    print(f"Starting Consumer (Exactly-Once) group: {GROUP_ID}")
    print("Logic: Read Committed -> Process -> Commit Offset in Transaction.")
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

            # Start Transaction
            producer.begin_transaction()

            try:
                value = msg.value().decode('utf-8')
                log_data = json.loads(value)
                
                # PROCESS
                print(f"Processing: [{log_data['method']}] {log_data['url']} (Status: {log_data['status']})")
                
                time.sleep(2) 
                
                print("Processing done.")

                # Send Offsets to Transaction
                positions = [TopicPartition(msg.topic(), msg.partition(), msg.offset() + 1)]
                group_metadata = consumer.consumer_group_metadata()
                
                producer.send_offsets_to_transaction(positions, group_metadata)
                
                # Commit Transaction
                producer.commit_transaction()
                print(f"Transaction committed (Offset {msg.offset()})")
                print("-" * 20)

            except Exception as e:
                print(f"Error processing message: {e}")
                producer.abort_transaction()

    except KeyboardInterrupt:
        print("Stopping consumer...")
    finally:
        consumer.close()

if __name__ == "__main__":
    main()
