import csv
import json
import logging
import os
import time
from pathlib import Path

from google.cloud import pubsub_v1

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def parse_optional_float(value: str | None) -> float | None:
    if value is None or not value.strip():
        return None
    return float(value)


def main() -> None:
    project_id = os.environ.get("GCP_PROJECT_ID")
    topic_id = os.environ.get("PUBSUB_TOPIC_ID", "processed")
    csv_path = Path(os.environ.get("PUBSUB_CSV_PATH", "Labels.csv"))
    if not project_id or not topic_id:
        raise ValueError("GCP_PROJECT_ID and PUBSUB_TOPIC_ID must be set.")

    publisher = pubsub_v1.PublisherClient()
    topic_path = publisher.topic_path(project_id, topic_id)
    failures = 0

    with csv_path.open(newline="", encoding="utf-8") as csv_file:
        reader = csv.DictReader(csv_file)
        required_columns = {"time", "profileName", "temperature", "humidity", "pressure"}
        missing_columns = required_columns.difference(reader.fieldnames or [])
        if missing_columns:
            raise ValueError(
                f"CSV is missing required columns: {', '.join(sorted(missing_columns))}"
            )

        for line_number, row in enumerate(reader, start=2):
            try:
                record = {
                    "time": parse_optional_float(row.get("time")),
                    "profile_name": row.get("profileName"),
                    "temperature": parse_optional_float(row.get("temperature")),
                    "humidity": parse_optional_float(row.get("humidity")),
                    "pressure": parse_optional_float(row.get("pressure")),
                }
                data = json.dumps(record, allow_nan=False).encode("utf-8")
                publisher.publish(topic_path, data).result()
            except (TypeError, ValueError, TimeoutError) as error:
                failures += 1
                logger.error("Could not publish CSV line %d: %s", line_number, error)
                continue

            logger.info("Published CSV line %d", line_number)
            time.sleep(0.2)

    if failures:
        raise RuntimeError(f"Failed to publish {failures} CSV record(s).")


if __name__ == "__main__":
    main()
