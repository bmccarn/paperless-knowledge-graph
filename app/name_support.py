"""Which entity names a remaining document supports. Light imports, so scripts can use it with a bare driver."""
from unicodedata import normalize

from app.extraction_evidence import named_mention
from app.relationship_support import support_records


async def supported_names(driver, names: dict[str, str]) -> set[str]:
    """UUIDs whose stored name appears in a quote that a remaining document's MENTIONS link keeps.

    A node's `name` records no writer, so the nodes that other documents still bind can keep a title
    that only a purged document contained. Document nodes exist only for eligible documents.
    """
    if not names:
        return set()
    async with driver.session() as session:
        result = await session.run(
            "MATCH (:Document)-[r:MENTIONS]->(n) WHERE n.uuid IN $uuids RETURN n.uuid AS uuid, properties(r) AS props",
            uuids=list(names))
        rows = await result.data()
    supported = set()
    for row in rows:
        for record in support_records(row["props"]).values():
            for span in record.get("evidence_spans") or []:
                quote = span.get("quote") if isinstance(span, dict) else span
                if isinstance(quote, str) and named_mention(normalize("NFC", names[row["uuid"]]), normalize("NFC", quote)):
                    supported.add(row["uuid"])
    return supported
