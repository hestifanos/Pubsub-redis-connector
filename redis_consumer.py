import redis
import json

REDIS_HOST = "34.130.163.79"
REDIS_PORT = 6379
REDIS_PASSWORD = "sofe4630u"

r = redis.Redis(
    host=REDIS_HOST,
    port=REDIS_PORT,
    password=REDIS_PASSWORD,
    decode_responses=True
)

print("Reading stored sensor data...\n")

for key in r.scan_iter("sensor:*"):
    value = r.get(key)
    record = json.loads(value)

    print("Record from Redis:")
    for k, v in record.items():
        print(f"  {k}: {v}")
    print("-" * 40)
