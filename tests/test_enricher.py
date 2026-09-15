import asyncio
import types
import unittest

from arandu.enricher import run_plugin
from arandu.enrichment import EnrichmentResult


class EnricherBatchTests(unittest.TestCase):
    def test_async_batch_plugin_runs_once_and_preserves_order(self):
        calls = []

        async def enrich_alert_batch(alerts, context):
            calls.append((list(alerts), context))
            await asyncio.sleep(0)
            return [EnrichmentResult(alert=alert, value={"id": alert["id"]}) for alert in alerts]

        module = types.SimpleNamespace(enrich_alert_batch=enrich_alert_batch)
        alerts = [{"id": 1}, {"id": 2}]
        results = asyncio.run(run_plugin("community.model", module, None, alerts, "ctx"))

        self.assertEqual(calls, [(alerts, "ctx")])
        self.assertEqual([result.value for result in results], [{"id": 1}, {"id": 2}])

    def test_async_single_alert_plugin_is_supported(self):
        async def enrich_alert(alert):
            await asyncio.sleep(0)
            return EnrichmentResult(alert=alert, value={"ok": True})

        module = types.SimpleNamespace()
        results = asyncio.run(run_plugin("community.model", module, enrich_alert, [{"id": 1}], None))

        self.assertTrue(results[0].value["ok"])
