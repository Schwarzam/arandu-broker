import importlib.util
import unittest
from pathlib import Path


PATH = Path(__file__).resolve().parents[1] / "scripts" / "sync_categories.py"
SPEC = importlib.util.spec_from_file_location("sync_categories", PATH)
sync_categories = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(sync_categories)


class CategoryNamesTests(unittest.TestCase):
    def test_collects_default_and_nested_routing_categories_once(self):
        names = sync_categories.category_names("all", {
            "fast": {"usable": "triage", "*": ["review", "all"]},
            "slow": ["candidates", "review"],
        })

        self.assertEqual(names, ["all", "triage", "review", "candidates"])

    def test_prune_only_selects_categories_created_by_this_tool(self):
        stale = sync_categories.prunable_categories(
            [
                {"name": "current", "description": "Managed by Arandu routing policy"},
                {"name": "stale", "description": "Managed by Arandu routing policy"},
                {"name": "manual", "description": "Created by an administrator"},
            ],
            ["current"],
            "Managed by Arandu routing policy",
        )

        self.assertEqual(stale, ["stale"])


if __name__ == "__main__":
    unittest.main()
