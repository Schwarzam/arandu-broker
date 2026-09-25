import unittest
from unittest.mock import patch

from arandu.producer import resolve_start_id


class Redis:
    def __init__(self, entries=()):
        self.entries = entries

    def xrevrange(self, stream, count):
        return self.entries


class ProducerResumeTests(unittest.TestCase):
    def test_uses_committed_database_id_after_work_queue_is_drained(self):
        with patch("arandu.producer.database_last_dia_source_id", return_value=123):
            start_id, source = resolve_start_id(Redis(), "rapid:alerts", None)
        self.assertEqual((start_id, source), (124, "database"))

    def test_uses_the_highest_id_across_stream_and_database(self):
        entries = [(b"1-0", {b"diaSourceId": b"200"})]
        with patch("arandu.producer.database_last_dia_source_id", return_value=300):
            start_id, source = resolve_start_id(Redis(entries), "rapid:alerts", None)
        self.assertEqual((start_id, source), (301, "database"))

    def test_explicit_start_id_wins(self):
        with patch("arandu.producer.database_last_dia_source_id") as database_id:
            start_id, source = resolve_start_id(Redis(), "rapid:alerts", 400)
        self.assertEqual((start_id, source), (400, "cli"))
        database_id.assert_not_called()


if __name__ == "__main__":
    unittest.main()
