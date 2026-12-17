import argparse
import json
import uuid
from kafka import KafkaProducer


def main():
    parser = argparse.ArgumentParser(description="Replay raw log lines into Redpanda.")
    parser.add_argument("--file", required=True, help="Path to raw log file")
    parser.add_argument("--dataset", required=True, help="Dataset name (e.g., hdfs or bgl)")
    parser.add_argument("--limit", type=int, default=100, help="Max lines to send")
    parser.add_argument("--topic", default="raw-logs", help="Target Redpanda/Kafka topic")
    parser.add_argument("--bootstrap", default="localhost:9092", help="Broker address")
    args = parser.parse_args()

    producer = KafkaProducer(bootstrap_servers=args.bootstrap)
    sent = 0

    with open(args.file, "r", encoding="utf-8", errors="replace") as log_file:
        for line_number, raw_line in enumerate(log_file, start=1):
            if sent >= args.limit:
                break

            event = {
                "event_id": str(uuid.uuid4()),
                "dataset": args.dataset,
                "line_number": line_number,
                "raw_line": raw_line.rstrip("\r\n"),
            }
            producer.send(args.topic, value=json.dumps(event).encode("utf-8"))
            sent += 1

    producer.flush()
    producer.close()
    print(f"Sent {sent} lines to topic '{args.topic}'.")


if __name__ == "__main__":
    main()