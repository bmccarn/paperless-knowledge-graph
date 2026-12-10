#!/usr/bin/env python3
"""Give record nodes a stored `display_name`; additive and idempotent.

Run from the repository root with python -m scripts.backfill_record_display_names.
Dry run by default. Read NEO4J_PASSWORD from the environment. --apply sets `display_name`
only on a record node that has no `name` and no `display_name`, and never touches `name` or any other property.
Run scripts.backfill_entity_embeddings afterwards to embed the records.
"""
from __future__ import annotations

import argparse
import asyncio
from collections import Counter
import os

from neo4j import AsyncGraphDatabase

from app.record_names import RECORD_LABELS, record_display_name


async def backfill_record_display_names(driver, *, apply: bool = False, batch_size: int = 500) -> dict:
    if batch_size < 1:
        raise ValueError("batch_size must be positive")
    counts, unnamed, updated = Counter(), 0, 0
    for label in RECORD_LABELS:
        after = ""
        while True:
            async with driver.session() as session:
                result = await session.run(f"""
                    MATCH (n:{label}) WHERE n.display_name IS NULL AND n.name IS NULL AND n.uuid > $after
                    RETURN n.uuid AS uuid, properties(n) AS props ORDER BY n.uuid LIMIT $limit
                    """, after=after, limit=batch_size)
                rows = await result.data()
                if not rows:
                    break
                after = rows[-1]["uuid"]
                names = {row["uuid"]: record_display_name(label, row["props"]) for row in rows}
                unnamed += sum(not name for name in names.values())
                names = {uuid: name for uuid, name in names.items() if name}
                counts[label] += len(names)
                if apply and names:
                    result = await session.run(f"""
                        UNWIND $rows AS row MATCH (n:{label} {{uuid: row.uuid}}) WHERE n.display_name IS NULL
                        SET n.display_name = row.name RETURN count(n) AS updated
                        """, rows=[{"uuid": uuid, "name": name} for uuid, name in names.items()])
                    updated += (await result.single())["updated"]
    return {"missing": sum(counts.values()), "by_label": dict(sorted(counts.items())),
            "without_fields": unnamed, "updated": updated}


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--neo4j-uri", required=True)
    parser.add_argument("--neo4j-user", default="neo4j")
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--apply", action="store_true", help="write display_name on nodes that lack it")
    args = parser.parse_args()
    if args.batch_size < 1:
        parser.error("--batch-size must be positive")
    password = os.environ.get("NEO4J_PASSWORD")
    driver = AsyncGraphDatabase.driver(args.neo4j_uri, auth=(args.neo4j_user, password) if password else None)
    try:
        report = await backfill_record_display_names(driver, apply=args.apply, batch_size=args.batch_size)
    finally:
        await driver.close()
    for label, count in report["by_label"].items():
        print(f"{label}\t{count}")
    print(f"Record nodes that need a display name: {report['missing']}")
    print(f"Record nodes with no usable field, left unnamed: {report['without_fields']}")
    print(f"Updated {report['updated']} nodes" if args.apply else "Dry run: no writes")


if __name__ == "__main__":
    asyncio.run(main())
