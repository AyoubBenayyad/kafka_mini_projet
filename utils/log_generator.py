from faker import Faker
import json
import time
import random

fake = Faker()

def generate_log():
    return {
        "ip": fake.ipv4(),
        "timestamp": time.time(),
        "method": random.choice(["GET", "POST", "PUT", "DELETE"]),
        "url": fake.uri_path(),
        "status": random.choice([200, 404, 500, 301]),
        "user_agent": fake.user_agent()
    }

if __name__ == "__main__":
    while True:
        print(json.dumps(generate_log()))
        time.sleep(1)
