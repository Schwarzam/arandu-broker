#!/usr/bin/env python3
"""Manage q3c indexes for the arandu broker.

This script is intentionally separate from schema bootstrap so production
deployments can create and maintain spatial indexes without tying that work to
table creation.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from pathlib import Path
import sys
from typing import Iterable

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from arandu import db


@dataclass(frozen=True)
class IndexSpec:
    table_name: str
    index_name: str
    columns: tuple[str, str] = ("ra", "dec")
    default_enabled: bool = True


INDEX_SPECS = (
    IndexSpec("dia_object", "dia_object_q3c_idx"),
    IndexSpec("dia_source", "dia_source_q3c_idx"),
    IndexSpec("dia_forced_source", "dia_forced_source_q3c_idx", default_enabled=False),
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Create or maintain q3c indexes with production-safe defaults. "
            "Creation and rebuilds use CONCURRENTLY so inserts can continue."
        )
    )
    parser.add_argument(
        "action",
        choices=("create", "reindex", "analyze", "status"),
        help="Maintenance action to run.",
    )
    parser.add_argument(
        "--schema",
        default=db.SCHEMA,
        help=f"Target schema (default: {db.SCHEMA}).",
    )
    parser.add_argument(
        "--with-forced-source",
        action="store_true",
        help="Also manage the q3c index on dia_forced_source.",
    )
    return parser.parse_args()


def connect():
    import psycopg2

    conn = psycopg2.connect(
        dbname=db.database.database,
        user=db.database.connect_params.get("user"),
        password=db.database.connect_params.get("password"),
        host=db.database.connect_params.get("host"),
        port=db.database.connect_params.get("port"),
    )
    conn.autocommit = True
    return conn


def selected_specs(include_forced_source: bool) -> Iterable[IndexSpec]:
    for spec in INDEX_SPECS:
        if spec.default_enabled or include_forced_source:
            yield spec


def ensure_extension(conn) -> None:
    with conn.cursor() as cur:
        cur.execute("CREATE EXTENSION IF NOT EXISTS q3c")


def create_indexes(conn, schema: str, specs: Iterable[IndexSpec]) -> None:
    from psycopg2 import sql

    for spec in specs:
        query = sql.SQL(
            'CREATE INDEX CONCURRENTLY IF NOT EXISTS {index_name} '
            'ON {schema_name}.{table_name} (q3c_ang2ipix({ra}, {dec}))'
        ).format(
            index_name=sql.Identifier(spec.index_name),
            schema_name=sql.Identifier(schema),
            table_name=sql.Identifier(spec.table_name),
            ra=sql.Identifier(spec.columns[0]),
            dec=sql.Identifier(spec.columns[1]),
        )
        with conn.cursor() as cur:
            cur.execute(query)
        print(f"created/verified {schema}.{spec.index_name}")


def reindex_indexes(conn, schema: str, specs: Iterable[IndexSpec]) -> None:
    from psycopg2 import sql

    for spec in specs:
        query = sql.SQL("REINDEX INDEX CONCURRENTLY {schema_name}.{index_name}").format(
            schema_name=sql.Identifier(schema),
            index_name=sql.Identifier(spec.index_name),
        )
        with conn.cursor() as cur:
            cur.execute(query)
        print(f"reindexed {schema}.{spec.index_name}")


def analyze_tables(conn, schema: str, specs: Iterable[IndexSpec]) -> None:
    from psycopg2 import sql

    seen_tables: set[str] = set()
    for spec in specs:
        if spec.table_name in seen_tables:
            continue
        seen_tables.add(spec.table_name)
        query = sql.SQL("ANALYZE {schema_name}.{table_name}").format(
            schema_name=sql.Identifier(schema),
            table_name=sql.Identifier(spec.table_name),
        )
        with conn.cursor() as cur:
            cur.execute(query)
        print(f"analyzed {schema}.{spec.table_name}")


def show_status(conn, schema: str, specs: Iterable[IndexSpec]) -> None:
    target_names = tuple(spec.index_name for spec in specs)
    query = """
        SELECT
            schemaname,
            tablename,
            indexname,
            indexdef
        FROM pg_indexes
        WHERE schemaname = %s
          AND indexname = ANY(%s)
        ORDER BY tablename, indexname
    """
    with conn.cursor() as cur:
        cur.execute(query, (schema, list(target_names)))
        rows = cur.fetchall()

    present = {row[2] for row in rows}
    for row in rows:
        print(f"{row[0]}.{row[2]} on {row[1]}")
        print(f"  {row[3]}")

    missing = [name for name in target_names if name not in present]
    for name in missing:
        print(f"{schema}.{name} is missing")


def main() -> None:
    args = parse_args()
    specs = tuple(selected_specs(args.with_forced_source))

    conn = connect()
    try:
        ensure_extension(conn)
        if args.action == "create":
            create_indexes(conn, args.schema, specs)
        elif args.action == "reindex":
            reindex_indexes(conn, args.schema, specs)
        elif args.action == "analyze":
            analyze_tables(conn, args.schema, specs)
        elif args.action == "status":
            show_status(conn, args.schema, specs)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
