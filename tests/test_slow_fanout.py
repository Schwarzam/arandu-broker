import unittest

from arandu.slow_fanout import target_streams


class SlowFanoutTests(unittest.TestCase):
    def test_builds_one_stream_per_target(self):
        self.assertEqual(
            target_streams({"classifier": "plugin.a", "lightcurve": "plugin.b"}, "rapid:slow:"),
            {"classifier": "rapid:slow:classifier", "lightcurve": "rapid:slow:lightcurve"},
        )

    def test_rejects_unsafe_target_names(self):
        with self.assertRaises(ValueError):
            target_streams({"bad/name": "plugin"}, "rapid:slow:")


if __name__ == "__main__":
    unittest.main()
