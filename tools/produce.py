"""produce.py - publish generated JSONL files to local Kafka (stdlib + confluent-kafka).

python tools/produce.py --dir landing --bootstrap localhost:9092
"""
import argparse
import json
from pathlib import Path

from confluent_kafka import Producer

TOPICS = {"flight_events": "flight.events.v1", "booking_events": "booking.events.v1"}


def key_of(domain, line):
    """Flight events key on flight_number|flight_date, bookings on PNR; truncated lines get no key."""
    try:
        e = json.loads(line)
    except json.JSONDecodeError:
        return None  # real producers send garbage too
    if domain == "flight_events":
        f = e["flight"]
        return f"{f['flight_number']}|{f['flight_date']}"
    return e["booking"]["pnr"]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--dir", default="landing")
    p.add_argument("--bootstrap", default="localhost:9092")
    a = p.parse_args()
    producer = Producer({"bootstrap.servers": a.bootstrap})
    n = 0
    for domain, topic in TOPICS.items():
        for path in sorted(Path(a.dir).glob(f"{domain}/**/*.jsonl")):
            for line in path.read_text().splitlines():
                if not line:
                    continue
                producer.produce(topic, key=key_of(domain, line), value=line)
                producer.poll(0)
                n += 1
    producer.flush()
    print(f"published {n} messages to {a.bootstrap}")


if __name__ == "__main__":
    main()
