#!/usr/bin/env python3

import argparse
import json
import random
import time
from datetime import datetime, timezone
from kafka import KafkaProducer

def make_event(device_id=None):
    now = datetime.now(timezone.utc).isoformat()
    device = device_id or f"sensor-{random.randint(1,100):03d}"
    payload = {
        "timestamp": now,
        "device_id": device,
        "temperature": round(random.uniform(15.0, 30.0), 2),
        "humidity": round(random.uniform(20.0, 80.0), 2),
        "battery": random.randint(10, 100),
        "location": random.choice(["oslo-lab-1", "oslo-lab-2", "bergen-site", "trondheim-hq"]),
    }
    return payload

def main(bootstrap_server, topic, interval):
    producer = KafkaProducer(
        bootstrap_servers=[bootstrap_server],
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if isinstance(k, str) else k,
        retries=5,
    )

    try:
        while True:
            event = make_event()
            key = event["device_id"]
            producer.send(topic, key=key, value=event)
            producer.flush()
            print(f"Sent event to {topic}: {event}")
            time.sleep(interval)
    except KeyboardInterrupt:
        print("Stopping producer")
    finally:
        producer.close()

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap-server", default="localhost:9092")
    parser.add_argument("--topic", default="iot_sensors")
    parser.add_argument("--interval", type=float, default=1.0, help="seconds between events")
    args = parser.parse_args()
    main(args.bootstrap_server, args.topic, args.interval)