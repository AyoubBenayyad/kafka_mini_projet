import subprocess
import time
import random
import sys

BROKERS = ["kafka1", "kafka2", "kafka3"]

def run_docker_command(command):
    try:
        subprocess.run(command, shell=True, check=True)
    except subprocess.CalledProcessError as e:
        print(f"Error: {e}")

def stop_broker(broker):
    print(f"🔴 Stopping {broker}...")
    run_docker_command(f"docker stop {broker}")

def start_broker(broker):
    print(f"🟢 Starting {broker}...")
    run_docker_command(f"docker start {broker}")

def main():
    print("Chaos Monkey started! Press Ctrl+C to stop.")
    
    try:
        while True:
            victim = random.choice(BROKERS)
            
            stop_broker(victim)
            
            sleep_time = random.randint(5, 10)
            print(f"Sleeping for {sleep_time}s...")
            time.sleep(sleep_time)
            
            start_broker(victim)
            
            wait_time = random.randint(10, 20)
            print(f"Waiting {wait_time}s before next attack...")
            time.sleep(wait_time)

    except KeyboardInterrupt:
        print("\nStopping Chaos Monkey...")
        print("Ensuring all brokers are running...")
        for broker in BROKERS:
            start_broker(broker)
        print("Done.")

if __name__ == "__main__":
    main()
