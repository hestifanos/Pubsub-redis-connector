from google.cloud import pubsub_v1
import redis
import json
import glob
import os

# Load credentials
files = glob.glob("*.json")
if files:
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = files[0]
else:
    # Try looking in the current script's directory
    script_dir = os.path.dirname(os.path.abspath(__file__))
    files = glob.glob(os.path.join(script_dir, "*.json"))
    if files:
        os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = files[0]
    else:
        raise FileNotFoundError("No .json credentials file found")

# Extract project_id from credentials file
with open(files[0]) as f:
    creds = json.load(f)
    project_id = creds.get("project_id", "focus-strand-485601-f8")
subscription_id = "smartMeter-sub"

# Redis config
REDIS_HOST = "34.124.127.25"
REDIS_PORT = 6379
REDIS_PASSWORD = "sofe4630u"

r = redis.Redis(
    host=REDIS_HOST,
    port=REDIS_PORT,
    password=REDIS_PASSWORD,
    decode_responses=True
)

subscriber = pubsub_v1.SubscriberClient()
subscription_path = subscriber.subscription_path(
    project_id, subscription_id
)

print("Listening and storing messages in Redis...\n")

def callback(message):
    try:
        record = json.loads(message.data.decode("utf-8"))

        # Use time as unique key
        key = f"sensor:{record['time']}"

        r.set(key, json.dumps(record))

        print(f"Stored in Redis → {key}")

        message.ack()

    except Exception as e:
        print("Error:", e)
        message.nack()

subscriber.subscribe(subscription_path, callback=callback)

import time
while True:
    time.sleep(60)
