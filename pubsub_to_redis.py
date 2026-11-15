import json
import logging
import os
from concurrent.futures import CancelledError
from typing import Any

import redis
from google.cloud import pubsub_v1

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def build_redis_client() -> redis.Redis:
    host = os.environ.get("REDIS_HOST")
    if not host:
        raise ValueError("REDIS_HOST must be set.")

    return redis.Redis(
        host=host,
        port=int(os.environ.get("REDIS_PORT", "6379")),
        password=os.environ.get("REDIS_PASSWORD") or None,
        decode_responses=True,
        socket_connect_timeout=5,
        socket_timeout=5,
        ssl=os.environ.get("REDIS_SSL", "false").lower() in {"1", "true", "yes"},
    )


def store_message(
    message: pubsub_v1.subscriber.message.Message,
    client: redis.Redis,
) -> None:
    try:
        record: Any = json.loads(message.data.decode("utf-8"))
        if not isinstance(record, dict) or record.get("time") is None:
            raise ValueError("Message must be a JSON object with a time field.")

        key = f"sensor:{record['time']}"
        client.set(key, json.dumps(record))
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError, redis.RedisError):
        logger.exception("Could not store Pub/Sub message.")
        message.nack()
        return

    message.ack()
    logger.info("Stored sensor record %s", key)


def main() -> None:
    project_id = os.environ.get("GCP_PROJECT_ID")
    subscription_id = os.environ.get("PUBSUB_SUBSCRIPTION_ID")
    if not project_id or not subscription_id:
        raise ValueError("GCP_PROJECT_ID and PUBSUB_SUBSCRIPTION_ID must be set.")

    redis_client = build_redis_client()
    redis_client.ping()
    subscriber = pubsub_v1.SubscriberClient()
    subscription_path = subscriber.subscription_path(project_id, subscription_id)

    logger.info("Listening for messages on %s", subscription_path)
    with subscriber:
        streaming_pull = subscriber.subscribe(
            subscription_path,
            callback=lambda message: store_message(message, redis_client),
        )
        try:
            streaming_pull.result()
        except KeyboardInterrupt:
            streaming_pull.cancel()
            try:
                streaming_pull.result()
            except CancelledError:
                logger.info("Subscriber stopped.")
        finally:
            redis_client.close()


if __name__ == "__main__":
    main()
