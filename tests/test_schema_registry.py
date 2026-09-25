import json
import unittest
from unittest.mock import patch

from arandu.schema_registry import DEFAULT_SCHEMA_KEY, get_writer_schema


class Redis:
    def __init__(self):
        self.values = {}

    def get(self, key):
        return self.values.get(key)

    def set(self, key, value, nx=False):
        if nx and key in self.values:
            return False
        self.values[key] = value
        return True


class SchemaRegistryTests(unittest.TestCase):
    def test_restores_builtin_schema_when_redis_key_is_missing(self):
        client = Redis()
        schema = {"type": "record", "name": "alert", "fields": []}

        with patch("arandu.producer.load_schema", return_value=schema):
            result = get_writer_schema(client, {}, DEFAULT_SCHEMA_KEY)

        self.assertEqual(result, schema)
        self.assertEqual(json.loads(client.values[DEFAULT_SCHEMA_KEY]), schema)

    def test_unknown_missing_schema_still_fails(self):
        with self.assertRaisesRegex(RuntimeError, "Avro schema not found"):
            get_writer_schema(Redis(), {}, "other:schema")


if __name__ == "__main__":
    unittest.main()
