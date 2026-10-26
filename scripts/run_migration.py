#!/usr/bin/env python3
"""Apply one SQL migration using Arandu's configured PostgreSQL connection."""

import argparse
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from arandu import db


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("migration", type=Path)
    args = parser.parse_args()
    path = args.migration.resolve()
    if not path.is_file():
        parser.error(f"migration not found: {path}")

    sql = path.read_text(encoding="utf-8")
    db.database.connect(reuse_if_open=True)
    connection = db.database.connection()
    try:
        with connection.cursor() as cursor:
            cursor.execute(sql)
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        db.database.close()
    print(f"applied migration: {path}")


if __name__ == "__main__":
    main()
