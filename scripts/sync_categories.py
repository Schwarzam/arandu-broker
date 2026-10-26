#!/usr/bin/env python3
"""Create the AI-Scope categories referenced by Arandu's routing policy."""

import argparse
import sys
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from arandu import db
from arandu.speaker import login


def category_names(default_category, rules):
    """Return unique category names from string/list/nested routing values."""
    names = [default_category] if default_category else []

    def collect(value):
        if isinstance(value, str):
            if value:
                names.append(value)
        elif isinstance(value, (list, tuple)):
            for item in value:
                collect(item)
        elif isinstance(value, dict):
            for item in value.values():
                collect(item)
        elif value is not None:
            raise ValueError(f"category rule must be a string, list, or object; got {value!r}")

    collect(rules)
    return list(dict.fromkeys(names))


def prunable_categories(categories, desired_names, description):
    """Return only stale categories that this tool previously created."""
    desired = set(desired_names)
    return [
        category["name"]
        for category in categories
        if category["name"] not in desired and category.get("description") == description
    ]


def session():
    token = db.SPEAKER_TOKEN
    if not token:
        if not (db.SPEAKER_USERNAME and db.SPEAKER_PASSWORD):
            raise ValueError("set SPEAKER_TOKEN or SPEAKER_USERNAME/SPEAKER_PASSWORD")
        token = login(db.SPEAKER_BASE_URL, db.SPEAKER_USERNAME, db.SPEAKER_PASSWORD)
    client = requests.Session()
    client.headers.update({"Authorization": f"Bearer {token}", "Content-Type": "application/json"})
    return client


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--prune", action="store_true", help="Delete stale managed categories")
    parser.add_argument("--description", default="Managed by Arandu routing policy")
    args = parser.parse_args()

    names = category_names(db.SPEAKER_CATEGORY, db.SPEAKER_TOPIC_RULES)
    endpoint = f"{db.SPEAKER_BASE_URL.rstrip('/')}/adss/v1/alerts/categories"
    client = session()
    response = client.get(endpoint, timeout=db.SPEAKER_TIMEOUT)
    response.raise_for_status()
    categories = response.json()
    existing = {category["name"] for category in categories}
    missing = [name for name in names if name not in existing]

    for name in missing:
        print(f"{'would create' if args.dry_run else 'creating'}: {name}")
        if args.dry_run:
            continue
        response = client.post(
            endpoint,
            json={"name": name, "description": args.description},
            timeout=db.SPEAKER_TIMEOUT,
        )
        if response.status_code not in {201, 409}:
            response.raise_for_status()
    stale = prunable_categories(categories, names, args.description) if args.prune else []
    for name in stale:
        print(f"{'would delete' if args.dry_run else 'deleting'}: {name}")
        if args.dry_run:
            continue
        response = client.delete(f"{endpoint}/{name}", timeout=db.SPEAKER_TIMEOUT)
        if response.status_code not in {204, 404}:
            response.raise_for_status()
    print(
        f"categories ready: {len(names)} configured, {len(missing)} created, "
        f"{len(stale)} pruned"
    )


if __name__ == "__main__":
    main()
