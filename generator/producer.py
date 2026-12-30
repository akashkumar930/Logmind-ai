"""Sends synthetic service logs to Kafka, with optional injected failures."""
import argparse
import json
import random
import time
import uuid
from datetime import datetime, timezone

SERVICES = {
    "auth": ("User login successful", "Invalid token signature"),
    "payment": ("Payment processed", "Database connection timeout"),
    "orders": ("Order created", "Inventory service unavailable"),
}


def now():
    return datetime.now(timezone.utc).isoformat()


def make_log(failing):
    service = random.choice(list(SERVICES))
    ok_message, error_message = SERVICES[service]
    is_error = random.random() < (0.6 if service == failing else 0.02)
    return {
        "event_id": str(uuid.uuid4()),
        "timestamp": now(),
        "service": service,
        "level": "ERROR" if is_error else "INFO",
        "message": error_message if is_error else ok_message,
        "latency_ms": random.randint(800, 3000) if is_error else random.randint(20, 200),
    }


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--rate", type=int, default=100, help="approx. logs per second")
    p.add_argument("--fail", choices=SERVICES, help="service to break")
    args = p.parse_args()

    from kafka import KafkaProducer
    producer = KafkaProducer(bootstrap_servers="localhost:9092")

    if args.fail:  # ground truth, used later to measure detection
        with open("failures.csv", "a") as f:
            f.write(f"{now()},{args.fail}\n")

    sent = 0
    try:
        while True:
            for _ in range(args.rate):
                log = make_log(args.fail)
                line = json.dumps(log)
                if random.random() < 0.005:
                    line = line[:20]  # deliberately broken line
                producer.send("app-logs", key=log["service"].encode(), value=line.encode())
                sent += 1
            print(f"sent {sent}", end="\r")
            time.sleep(1)
    except KeyboardInterrupt:
        producer.flush()


if __name__ == "__main__":
    main()
