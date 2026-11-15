# Pub/Sub to Redis Connector

A Python integration example that consumes JSON messages from Google Cloud Pub/Sub, stores sensor records in Redis, and provides a companion reader for stored records.

## Requirements

- Python 3.10 or newer
- A Google Cloud project with the required Pub/Sub subscription
- A reachable Redis instance
- Google Cloud Pub/Sub and Redis Python clients

Install the client libraries in a virtual environment:

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install google-cloud-pubsub redis
```

Configure Google Cloud Application Default Credentials using a service account with least-privilege Pub/Sub access or `gcloud auth application-default login`. Set `GCP_PROJECT_ID` and `REDIS_HOST`; set `PUBSUB_SUBSCRIPTION_ID` when running `pubsub_to_redis.py` (the `consumer.py` example defaults to `processed-sub`). Optionally set `PUBSUB_TOPIC_ID` (defaults to `processed`), `PUBSUB_CSV_PATH` (defaults to `Labels.csv`), `REDIS_PORT` (defaults to `6379`), `REDIS_PASSWORD`, and `REDIS_SSL`. Do not commit service-account JSON keys or Redis credentials.

## Components

- `pubsub_to_redis.py`: receives Pub/Sub records and persists them to Redis.
- `redis_consumer.py`: reads stored sensor records.
- `producer.py`, `consumer.py`: Pub/Sub producer/consumer examples.
- `Labels.csv`: sample input data.

Cloud resources must exist before running the consumers. This repository is a learning example; verify authentication, network access, and message schema in a non-production project first.
