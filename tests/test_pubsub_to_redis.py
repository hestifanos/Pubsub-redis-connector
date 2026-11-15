import json
import unittest
from unittest.mock import patch

from pubsub_to_redis import store_message


class FakeMessage:
    def __init__(self, data):
        self.data = data
        self.acknowledged = False
        self.rejected = False

    def ack(self):
        self.acknowledged = True

    def nack(self):
        self.rejected = True


class FakeRedis:
    def __init__(self):
        self.values = {}

    def set(self, key, value):
        self.values[key] = value


class StoreMessageTests(unittest.TestCase):
    def test_stores_valid_sensor_record_before_acknowledging(self):
        message = FakeMessage(json.dumps({"time": 12.5, "temperature": 20}).encode())
        client = FakeRedis()

        store_message(message, client)

        self.assertEqual(
            json.loads(client.values["sensor:12.5"]),
            {"time": 12.5, "temperature": 20},
        )
        self.assertTrue(message.acknowledged)
        self.assertFalse(message.rejected)

    def test_rejects_records_without_a_time_key(self):
        message = FakeMessage(b'{"temperature": 20}')

        with patch("pubsub_to_redis.logger.exception"):
            store_message(message, FakeRedis())

        self.assertFalse(message.acknowledged)
        self.assertTrue(message.rejected)


if __name__ == "__main__":
    unittest.main()
