import json
import logging

from pubsub_to_redis import build_redis_client

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def main() -> None:
    client = build_redis_client()
    try:
        client.ping()
        for key in client.scan_iter("sensor:*"):
            value = client.get(key)
            if value is None:
                continue
            try:
                record = json.loads(value)
            except json.JSONDecodeError:
                logger.warning("Skipping invalid JSON stored at %s", key)
                continue
            logger.info("Record from Redis %s: %s", key, record)
    finally:
        client.close()


if __name__ == "__main__":
    main()
