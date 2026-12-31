import argparse
import json
import os
from pathlib import Path

from confluent_kafka import Producer

from pipeline.events import generate

TOPIC = "payments"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--events", type=int, default=200_000)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    messages, expected = generate(args.events, args.seed)
    producer = Producer({"bootstrap.servers": os.environ["KAFKA"], "enable.idempotence": True,
                         "queue.buffering.max.messages": 1_000_000})
    for key, value in messages:
        producer.produce(TOPIC, key=key, value=value)
        producer.poll(0)
    if producer.flush(60):
        raise SystemExit("some messages were not acknowledged")
    Path(os.environ["LAKE"], "expected.json").write_text(json.dumps(expected, indent=2))
    print(json.dumps({k: v for k, v in expected.items() if k != "cents_by_day_currency"}))


if __name__ == "__main__":
    main()
