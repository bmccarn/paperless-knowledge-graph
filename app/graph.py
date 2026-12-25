import asyncio
import bisect
import logging
import hashlib
import json
import re
import uuid
from collections import defaultdict
from datetime import date
from typing import Any, Collection, Optional

from neo4j import AsyncGraphDatabase, Query
from rapidfuzz import fuzz

from app.config import settings
from app.retry import retry_db
from app.relationship_support import merge_support_properties, support_records
from app.record_names import record_display_name, record_label
from app.graph_fields import EVIDENCE_TYPES, HUB_LINKS, link_support, owner_matches
from app.identity_review import aliases, alias_version, can_review, fingerprint
from app.relationship_families import FAMILIES, classify_relationship

logger = logging.getLogger(__name__)


def _calendar_date(value: str) -> bool:
    try:
        return date.fromisoformat(value).isoformat() == value
    except ValueError:
        return False


def _parsed_graph_date(value: str) -> str | None:
    calendar = value[:10]
    if _calendar_date(calendar):
        return calendar
    if re.fullmatch(r"\d{4}-\d{2}", value) and _calendar_date(value + '-01'):
        return value
    return None


def _collect_link(links: dict, key: str, row, props: dict) -> None:
    """One directed relationship per key, even when several stored edges supply its evidence."""
    if key in links:
        props = merge_support_properties(links[key][1], props)
    links[key] = (row, props)


def _summary_records(records: dict[int, dict]) -> list[dict]:
    return [{"doc_id": doc_id, "inferred": record["inferred"], "confidence": record.get("confidence")}
            for doc_id, record in sorted(records.items())]


async def source_dates(store, document_ids: list[int]) -> dict[str, str]:
    """Calendar dates for answer sources; a failed lookup omits dates, never the answer."""
    try:
        dates = await store.get_document_dates(list(dict.fromkeys(document_ids)))
        return {str(doc_id): value[:10] for doc_id, value in dates.items() if _calendar_date(value[:10])}
    except Exception:
        logger.warning("Source date lookup failed", exc_info=True)
        return {}

# Node fields a merge unions; the drift fallback restores them three-way.
MERGED_LIST_FIELDS = ("aliases", "alias_records", "identity_hints")


class MergeDrift(Exception):
    """The graph changed after a merge, so an exact restore would lose data."""


def _endpoint_key(node: dict) -> dict:
    if node.get("uuid") is not None:
        return {"uuid": node["uuid"]}
    if node.get("paperless_id") is not None:
        return {"paperless_id": node["paperless_id"]}
    raise ValueError("A relationship endpoint has no uuid or paperless_id to journal")


def _canonical(value) -> str:
    # No default=str: a value JSON cannot hold exactly must stop the merge.
    return json.dumps(value, sort_keys=True)


def _comparable(image: dict) -> str:
    """An image as canonical JSON without `display_name`, a field derived from other fields that a backfill may add later."""
    return _canonical({**image, "nodes": [{**n, "props": {k: v for k, v in n["props"].items() if k != "display_name"}}
                                          for n in image["nodes"]]})


def _restored_props(node: dict) -> dict:
    """A journaled node's properties, plus the display name its fields give a record (an older merge has none to restore)."""
    props = dict(node["props"])
    kind = record_label(node["labels"])
    if kind and "display_name" not in props and not props.get("name") and (name := record_display_name(kind, props)):
        props["display_name"] = name
    return props


async def _entity_image(tx, uuids: list[str]) -> tuple[dict, dict]:
    """Nodes and incident edges as exact JSON, plus endpoint key -> elementId."""
    result = await tx.run("""MATCH (n) WHERE n.uuid IN $uuids
                             RETURN elementId(n) AS id, labels(n) AS labels, properties(n) AS props""", uuids=uuids)
    nodes = await result.data()
    result = await tx.run("""MATCH (n)-[r]-() WHERE n.uuid IN $uuids
                             WITH DISTINCT r
                             RETURN type(r) AS type, properties(r) AS props,
                                    elementId(startNode(r)) AS start_id,
                                    {uuid: startNode(r).uuid, paperless_id: startNode(r).paperless_id} AS start,
                                    elementId(endNode(r)) AS end_id,
                                    {uuid: endNode(r).uuid, paperless_id: endNode(r).paperless_id} AS end""", uuids=uuids)
    ids = {_canonical(_endpoint_key(n["props"])): n["id"] for n in nodes}
    edges = []
    for row in await result.data():
        edge = {"type": row["type"], "start": _endpoint_key(row["start"]), "end": _endpoint_key(row["end"]),
                "props": row["props"]}
        ids[_canonical(edge["start"])], ids[_canonical(edge["end"])] = row["start_id"], row["end_id"]
        edges.append(edge)
    image = json.loads(_canonical({
        "nodes": sorted(({"labels": sorted(n["labels"]), "props": n["props"]} for n in nodes),
                        key=lambda n: str(n["props"].get("uuid"))),
        "edges": sorted(edges, key=_canonical),
    }))
    return image, ids


def _merge_risk_flags(primary: dict, duplicate: dict, edges: list[dict]) -> list[str]:
    from app.entity_policy import extract_identifiers
    skip = {"uuid", "name", "display_name", "source_doc_ids", *MERGED_LIST_FIELDS}
    flags = []
    if set(primary.get("source_doc_ids") or []) & set(duplicate.get("source_doc_ids") or []):
        flags.append("shared_source_document")
    pair = {primary["uuid"], duplicate["uuid"]}
    if any({edge["start"].get("uuid"), edge["end"].get("uuid")} == pair for edge in edges):
        flags.append("direct_edge")
    # identity_hints is skipped here; it has its own flag below.
    identifiers = [extract_identifiers({k: v for k, v in node.items() if k not in skip}) for node in (primary, duplicate)]
    if any(not set(values) & set(identifiers[1][key]) for key, values in identifiers[0].items() if key in identifiers[1]):
        flags.append("conflicting_identifiers")
    hints = [set(node.get("identity_hints") or []) for node in (primary, duplicate)]
    if all(hints) and hints[0] != hints[1]:
        flags.append("different_identity_hints")
    flags += [f"scalar_clash:{key}" for key in sorted(set(primary) & set(duplicate) - skip)
              if primary[key] not in (None, "") and duplicate[key] not in (None, "") and primary[key] != duplicate[key]]
    if (duplicate.get("resolution_status") in {"isolated", "ambiguous", "quarantined"} or duplicate.get("review_anchor")) \
            and any(primary.get(key) != duplicate.get(key) for key in ("resolution_status", "review_anchor")):
        flags.append("status_carried_over")
    return flags


def _fill_missing_fields(properties: dict, other: dict) -> None:
    """Use the same first populated field in the group preview and in the merged record."""
    for key, value in other.items():
        if properties.get(key) in (None, "", []):
            properties[key] = value


def selection_flags(image: dict, primary_uuid: str) -> tuple[list[str], dict[str, set[str]]]:
    """Compare with the primary, using the first populated value by UUID for missing fields."""
    props = {node["props"]["uuid"]: node["props"] for node in image["nodes"]}
    combined = dict(props[primary_uuid])
    flags = set()
    conflicts = {uid: set() for uid in props}
    for edge in image["edges"]:
        pair = {edge["start"].get("uuid"), edge["end"].get("uuid")}
        if len(pair) == 2 and pair <= props.keys():
            flags.add("direct_edge")
            for uid in pair:
                conflicts[uid].add("direct_edge")
    docs = set(combined.get("source_doc_ids") or [])
    for uid, other in props.items():
        if uid == primary_uuid:
            continue
        differences = set(_merge_risk_flags(combined, other, []))
        flags.update(differences)
        conflicts[uid].update(differences - {"shared_source_document"})
        docs.update(other.get("source_doc_ids") or [])
        _fill_missing_fields(combined, other)
        combined["source_doc_ids"] = list(docs)
    return sorted(flags), conflicts


def _three_way_fields(before: dict, after: dict, current: dict) -> dict:
    """Undo the merge's node-field changes and keep changes made after it."""
    result = dict(current)
    for key in (set(before) | set(after)) - {"uuid", "source_doc_ids"}:
        if key in MERGED_LIST_FIELDS:
            old, merged, now = before.get(key) or [], after.get(key) or [], current.get(key) or []
            # Drop what the merge added, put back what it removed, keep later edits.
            result[key] = list(dict.fromkeys([*(v for v in now if v not in merged or v in old),
                                              *(v for v in old if v not in merged and v not in now)]))
        elif after.get(key) != before.get(key) and current.get(key) == after.get(key):
            if key in before:
                result[key] = before[key]
            else:
                result.pop(key, None)
    return result


# Stored document dates come in several forms. Sort "May 4, 2026", "4 May 2026" and "04 MAY 26"
# as YYYY-MM-DD (a two-digit year is 20YY); any other value sorts by its stored text, as before.
_DATE_SORT_KEY = """coalesce(head([w IN [[t IN split(replace(replace(toLower(trim(coalesce(toStringOrNull(n.date), ''))),
        ',', ' '), '.', ' '), ' ') WHERE t <> '']]
    WHERE size(w) = 3 AND ((w[0] =~ '[a-z]+' AND w[1] =~ '[0-9]{1,2}' AND w[2] =~ '[0-9]{4}')
                           OR (w[0] =~ '[0-9]{1,2}' AND w[1] =~ '[a-z]+' AND w[2] =~ '[0-9]{2}|[0-9]{4}'))
    | head([m IN range(1, 12)
        WHERE CASE WHEN w[0] =~ '[a-z]+' THEN w[0] ELSE w[1] END IN
              [['january', 'february', 'march', 'april', 'may', 'june', 'july', 'august', 'september',
                'october', 'november', 'december'][m - 1],
               left(['january', 'february', 'march', 'april', 'may', 'june', 'july', 'august', 'september',
                     'october', 'november', 'december'][m - 1], 3)] + CASE WHEN m = 9 THEN ['sept'] ELSE [] END
        | CASE WHEN size(w[2]) = 2 THEN '20' + w[2] ELSE w[2] END + '-' + right('0' + toString(m), 2) + '-'
          + right('0' + CASE WHEN w[0] =~ '[a-z]+' THEN w[1] ELSE w[0] END, 2)])]),
    coalesce(toStringOrNull(n.date), ''))"""


class GraphStore:
    def __init__(self):
        self.driver = None
        self.review_store = None
        self._kept = {}
        self._loads = set()

    async def _preserve_alias_revocations(self, nodes):
        from app.entity_decisions import alias_revocations
        rows = [row for node in nodes for row in alias_revocations(node)]
        if rows:
            from app.embeddings import embeddings_store
            await (self.review_store or embeddings_store).preserve_alias_revocations(rows)

    async def _delete_entity_embeddings(self, entity_uuids):
        # Called inside the graph transaction, so PG commits first: a failed delete
        # rolls the graph back; a failed graph commit leaves a live entity rowless.
        if entity_uuids:
            from app.embeddings import embeddings_store
            await (self.review_store or embeddings_store).delete_entity_embeddings(entity_uuids)

    async def protect_review_anchor(self, node_uuid: str):
        """Partial legacy review anchors survive document orphan cleanup."""
        async with self.driver.session() as session:
            await session.run("MATCH (n {uuid:$uuid}) SET n.review_anchor = true", uuid=node_uuid)

    async def init(self):
        self.driver = AsyncGraphDatabase.driver(
            settings.neo4j_uri,
            auth=(settings.neo4j_user, settings.neo4j_password),
        )
        # Create constraints and indexes
        async with self.driver.session() as session:
            constraints = [
                "CREATE CONSTRAINT IF NOT EXISTS FOR (d:Document) REQUIRE d.paperless_id IS UNIQUE",
                "CREATE CONSTRAINT IF NOT EXISTS FOR (p:Person) REQUIRE p.uuid IS UNIQUE",
                "CREATE CONSTRAINT IF NOT EXISTS FOR (o:Organization) REQUIRE o.uuid IS UNIQUE",
                "CREATE CONSTRAINT IF NOT EXISTS FOR (a:Address) REQUIRE a.uuid IS UNIQUE",
                "CREATE CONSTRAINT IF NOT EXISTS FOR (f:FinancialItem) REQUIRE f.uuid IS UNIQUE",
                "CREATE CONSTRAINT IF NOT EXISTS FOR (m:MedicalResult) REQUIRE m.uuid IS UNIQUE",
                "CREATE CONSTRAINT IF NOT EXISTS FOR (c:Contract) REQUIRE c.uuid IS UNIQUE",
                "CREATE CONSTRAINT IF NOT EXISTS FOR (i:InsurancePolicy) REQUIRE i.uuid IS UNIQUE",
                "CREATE CONSTRAINT IF NOT EXISTS FOR (e:DateEvent) REQUIRE e.uuid IS UNIQUE",
                "CREATE CONSTRAINT IF NOT EXISTS FOR (dr:DocumentRef) REQUIRE dr.uuid IS UNIQUE",
                "CREATE CONSTRAINT IF NOT EXISTS FOR (cond:Condition) REQUIRE cond.uuid IS UNIQUE",
                "CREATE CONSTRAINT IF NOT EXISTS FOR (loc:Location) REQUIRE loc.uuid IS UNIQUE",
                "CREATE CONSTRAINT IF NOT EXISTS FOR (sys:System) REQUIRE sys.uuid IS UNIQUE",
                "CREATE CONSTRAINT IF NOT EXISTS FOR (ev:Event) REQUIRE ev.uuid IS UNIQUE",
                "CREATE CONSTRAINT IF NOT EXISTS FOR (prod:Product) REQUIRE prod.uuid IS UNIQUE",
            ]
            for c in constraints:
                try:
                    await session.run(c)
                except Exception as e:
                    logger.warning(f"Constraint creation: {e}")
            # Indexes for name lookups
            indexes = [
                "CREATE INDEX IF NOT EXISTS FOR (p:Person) ON (p.name)",
                "CREATE INDEX IF NOT EXISTS FOR (o:Organization) ON (o.name)",
                "CREATE INDEX IF NOT EXISTS FOR (d:Document) ON (d.doc_type)",
            ]
            for idx in indexes:
                try:
                    await session.run(idx)
                except Exception as e:
                    logger.warning(f"Index creation: {e}")
        logger.info("Graph store initialized")

    async def close(self):
        # A load outlives a reader that left; end each one before its driver closes.
        while self._loads:
            for task in self._loads:
                task.cancel()
            await asyncio.gather(*self._loads, return_exceptions=True)
        if self.driver:
            await self.driver.close()

    @staticmethod
    def new_uuid() -> str:
        return str(uuid.uuid4())

    @staticmethod
    def _first_text(value: Any) -> str:
        if value is None:
            return ""
        if isinstance(value, list):
            for item in value:
                text = GraphStore._first_text(item)
                if text:
                    return text
            return ""
        return str(value)

    @staticmethod
    def _searchable_text(value: Any) -> str:
        if value is None:
            return ""
        if isinstance(value, list):
            return " ".join(GraphStore._searchable_text(item) for item in value)
        if isinstance(value, dict):
            return " ".join(GraphStore._searchable_text(item) for item in value.values())
        return str(value)

    @staticmethod
    def _coerce_text(value: Any) -> str:
        if value is None:
            return ""
        if isinstance(value, list):
            for item in value:
                text = GraphStore._coerce_text(item)
                if text:
                    return text
            return ""
        if isinstance(value, dict):
            return GraphStore._searchable_text(value).strip()
        return str(value).strip()

    @staticmethod
    def _coerce_text_list(value: Any) -> list[str]:
        if value is None:
            return []
        if isinstance(value, list):
            texts: list[str] = []
            for item in value:
                if isinstance(item, list):
                    candidates = GraphStore._coerce_text_list(item)
                else:
                    text = GraphStore._coerce_text(item)
                    candidates = [text] if text else []
                for candidate in candidates:
                    if candidate and candidate not in texts:
                        texts.append(candidate)
            return texts
        text = GraphStore._coerce_text(value)
        return [text] if text else []

    @staticmethod
    def _sanitize_identity_properties(properties: dict | None) -> dict:
        props = dict(properties or {})
        for key in ("name", "uuid"):
            if key in props:
                props[key] = GraphStore._coerce_text(props[key])
        if "aliases" in props:
            props["aliases"] = GraphStore._coerce_text_list(props["aliases"])
        return props

    @staticmethod
    def _search_terms(query: str) -> list[str]:
        # Keep searchable words in every script. W-2 and K-1 would otherwise lose both parts.
        text = query.lower()
        terms = [term for term in re.findall(r"[^\W_]+", text) if len(term) >= 2]
        terms.extend(re.findall(r"\b[^\W_](?:[-/][^\W_])+\b", text))
        return terms

    async def create_document_node(self, paperless_id: int, title: str, doc_type: str,
                                    date: str, content_hash: str,
                                    extraction_metadata: dict | None = None) -> str:
        """Create or update a Document node. Returns the paperless_id."""
        async def _op():
            async with self.driver.session() as session:
                await session.run(
                    """
                    MERGE (d:Document {paperless_id: $pid})
                    SET d.title = $title, d.doc_type = $doc_type, d.date = $date,
                        d.content_hash = $hash, d.processed_at = datetime(),
                        d.extraction_metadata = $metadata
                    """,
                    pid=paperless_id, title=title, doc_type=doc_type,
                    date=date or "", hash=content_hash,
                    metadata=json.dumps(extraction_metadata or {}, ensure_ascii=False),
                )
        await retry_db(_op, operation='create_document_node')
        return str(paperless_id)

    async def get_entities_by_type(self, label: str) -> list[dict]:
        from app.entity_policy import ENTITY_TYPES
        if label not in ENTITY_TYPES or label == "Document":
            raise ValueError("Unsupported entity label")
        async with self.driver.session() as session:
            result = await session.run(f"MATCH (n:{label}) RETURN properties(n) AS props")
            return [{**dict(row["props"]), "entity_type": label} async for row in result]

    async def get_entity_candidates(self, label: str, tokens: list[str] | None, isolated_key: str) -> list[dict]:
        """The nodes of one label that can change how a name resolves; all of them when `tokens` is None.

        The caller proves that a node whose key can equal one the name may match holds one of `tokens`
        (see EntityResolver._candidate_tokens). A node is left out only when it is plain ASCII, holds none
        of them in its name or alias records, has no revoked alias and is not the isolated node for
        `isolated_key`. Anything unusual (other characters, other property types) is returned.
        """
        if tokens is None:
            return await self.get_entities_by_type(label)
        from app.entity_policy import ENTITY_TYPES
        if label not in ENTITY_TYPES or label == "Document":
            raise ValueError("Unsupported entity label")

        def squeezed(text):  # lower case without the characters name_key can remove: spaces, periods, commas
            return f"replace(replace(replace(toLower({text}), ' ', ''), '.', ''), ',', '')"
        query = f"""
            MATCH (n:{label})
            WITH n, CASE WHEN n.name IS :: STRING NOT NULL AND n.name =~ $plain_name
                         THEN {squeezed('n.name')} END AS name,
                    CASE WHEN n.alias_records IS NULL THEN []
                         WHEN n.alias_records IS :: LIST<STRING NOT NULL> THEN n.alias_records END AS records
            WHERE n.isolated_source_key = $isolated_key
               OR NOT coalesce(name IS NOT NULL AND NONE(t IN $tokens WHERE name CONTAINS t)
                               AND records IS NOT NULL
                               AND NONE(r IN records WHERE NOT r =~ $ascii OR r CONTAINS $backslash
                                        OR ANY(w IN $revoked WHERE r CONTAINS w)
                                        OR ANY(t IN $tokens WHERE {squeezed('r')} CONTAINS t)), false)
            RETURN properties(n) AS props"""
        async with self.driver.session() as session:
            result = await session.run(query, tokens=tokens, isolated_key=isolated_key, plain_name=r"[A-Za-z0-9 .,'&()/-]*",
                                       ascii=r"[\x00-\x7F]*", backslash="\\", revoked=["revoked", "quarantined", "untrusted"])
            return [{**dict(row["props"]), "entity_type": label} async for row in result]

    async def record_entity_source(self, node_uuid: str, doc_id: int, *, identity_hint: str = ""):
        async with self.driver.session() as session:
            result = await session.run("""
                MATCH (n {uuid: $uuid}) WHERE NOT n:Document
                SET n.source_doc_ids = CASE WHEN $doc IN coalesce(n.source_doc_ids, [])
                    THEN n.source_doc_ids ELSE coalesce(n.source_doc_ids, []) + $doc END,
                    n.identity_hints = CASE WHEN $hint = '' OR $hint IN coalesce(n.identity_hints, [])
                    THEN coalesce(n.identity_hints, []) ELSE coalesce(n.identity_hints, []) + $hint END
                RETURN n.uuid AS uuid""", uuid=node_uuid, doc=doc_id, hint=identity_hint)
            if await result.single() is None:
                raise ValueError("Resolved identity disappeared before source binding")

    async def add_entity_alias_record(self, node_uuid: str, record: dict):
        """Append provenance separately; raw aliases remain searchable, not trusted."""
        if record.get("status") in {"quarantined", "revoked", "untrusted"}:
            node = await self.get_node(node_uuid)
            if not node:
                raise ValueError("Alias target disappeared")
            # Fail closed before the graph write if the durable ledger is down.
            props = node["properties"]
            await self._preserve_alias_revocations([{**node, "properties": {**props, "alias_records": [record]}}])
        serialized = json.dumps(record, sort_keys=True)
        async with self.driver.session() as session:
            result = await session.run("""
                MATCH (n {uuid: $uuid}) WHERE NOT n:Document
                SET n.alias_records = CASE WHEN $record IN coalesce(n.alias_records, [])
                    THEN n.alias_records ELSE coalesce(n.alias_records, []) + $record END,
                    n.aliases = CASE WHEN $alias IN coalesce(n.aliases, [])
                    THEN n.aliases ELSE coalesce(n.aliases, []) + $alias END
                RETURN n.uuid AS uuid""", uuid=node_uuid, record=serialized, alias=record["alias"])
            if await result.single() is None:
                raise ValueError("Alias target disappeared")

    async def create_node(self, label: str, properties: dict) -> str:
        """Create a generic node with given label and properties."""
        node_uuid = self.new_uuid()
        properties = self._sanitize_identity_properties(properties)
        props = {**properties, "uuid": node_uuid}
        props_str = ", ".join(f"{k}: ${k}" for k in props)
        query = f"CREATE (n:{label} {{{props_str}}})"
        async def _op():
            async with self.driver.session() as session:
                await session.run(query, **props)
        await retry_db(_op, operation='create_node')
        return node_uuid

    async def create_relationship(self, from_uuid: str, from_label: str,
                                   to_uuid: str, to_label: str,
                                   rel_type: str, properties: dict = None):
        """Upsert one source's support without overwriting other documents."""
        props = properties or {}
        for label in (from_label, to_label):
            if not isinstance(label, str) or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", label):
                raise ValueError("Invalid relationship endpoint label")
        rel_type = _sanitize_rel_type(rel_type)
        async def write(tx):
            result = await tx.run(f"""
                MATCH (a:{from_label}) WHERE a.uuid = $from_uuid OR a.paperless_id = $from_pid
                MATCH (b:{to_label}) WHERE b.uuid = $to_uuid OR b.paperless_id = $to_pid
                MERGE (a)-[r:{rel_type}]->(b)
                SET r._support_lock = true
                RETURN elementId(r) AS id, properties(r) AS props
                """, from_uuid=from_uuid, from_pid=_try_int(from_uuid),
                to_uuid=to_uuid, to_pid=_try_int(to_uuid))
            row = await result.single()
            if row is None:
                raise ValueError("Relationship endpoints do not exist")
            previous = dict(row["props"])
            previous.pop("_support_lock", None)
            source = props.get("source_doc")
            if type(source) is int:
                records = support_records(previous)
                records.pop(source, None)
                previous = {"support_records": [json.dumps(r) for r in records.values()]}
            merged = merge_support_properties(previous, props)
            await tx.run("MATCH ()-[r]->() WHERE elementId(r) = $id SET r = $props",
                         id=row["id"], props=merged)
        async with self.driver.session() as session:
            await session.execute_write(write)

    async def get_document_entities(self, paperless_id: int) -> list[dict]:
        """Get all entities connected to a document."""
        async with self.driver.session() as session:
            result = await session.run(
                """
                MATCH (d:Document {paperless_id: $pid})-[r]-(n)
                WHERE NOT n:Document
                RETURN DISTINCT labels(n) AS labels, properties(n) AS props, n.uuid AS uuid
                """,
                pid=paperless_id,
            )
            entities = []
            async for r in result:
                entity = {"labels": r["labels"], "uuid": r["uuid"]}
                entity.update(r["props"])
                entities.append(entity)
            return entities

    async def get_document_entity_counts(self, document_ids: list[int]) -> dict[int, int]:
        """Count the distinct entities connected to each document, as get_document_entities lists them."""
        if not document_ids:
            return {}
        async with self.driver.session() as session:
            result = await session.run("""
                MATCH (d:Document) WHERE d.paperless_id IN $ids
                RETURN d.paperless_id AS document_id,
                       COUNT { MATCH (d)--(n) WHERE NOT n:Document RETURN DISTINCT n } AS count
                """, ids=document_ids)
            return {row["document_id"]: row["count"] for row in await result.data()}

    async def get_entity_name(self, node_uuid: str) -> Optional[dict]:
        """Name an entity for a filter chip without loading its links."""
        async with self.driver.session() as session:
            result = await session.run("""
                MATCH (n {uuid: $uuid}) WHERE NOT n:Document
                RETURN n.uuid AS uuid, coalesce(n.name, n.display_name) AS name, labels(n) AS labels LIMIT 1
                """, uuid=node_uuid)
            record = await result.single()
            return dict(record) if record else None

    async def get_document_detail_graph(self, paperless_id: int) -> dict:
        """Return a document node with extracted entities and relationships."""
        async with self.driver.session() as session:
            result = await session.run(
                """
                MATCH (d:Document {paperless_id: $pid})
                OPTIONAL MATCH (d)-[r]-(n)
                RETURN properties(d) AS document,
                       collect({
                         rel_type: type(r),
                         rel_props: properties(r),
                         direction: CASE WHEN startNode(r) = d THEN 'out' ELSE 'in' END,
                         labels: labels(n),
                         props: properties(n)
                       }) AS relationships
                """,
                pid=paperless_id,
            )
            record = await result.single()
            if not record:
                return {"document": None, "entities": [], "relationships": []}
            rels = [r for r in record["relationships"] if r.get("rel_type")]
            entities = []
            seen = set()
            for rel in rels:
                props = rel.get("props") or {}
                key = props.get("uuid") or props.get("paperless_id") or props.get("name")
                if key and key not in seen:
                    seen.add(key)
                    entities.append({"labels": rel.get("labels") or [], "properties": props})
            return {
                "document": record["document"],
                "entities": entities,
                "relationships": rels,
            }

    async def get_subgraph(self, entity_uuids: list[str], depth: int = 2) -> dict:
        """Get a connected subgraph within N hops of any of the input entities."""
        if not entity_uuids:
            return {"nodes": [], "relationships": []}

        async with self.driver.session() as session:
            result = await session.run(
                """
                MATCH (n) WHERE n.uuid IN $uuids
                CALL apoc.path.subgraphAll(n, {maxLevel: $depth})
                YIELD nodes, relationships
                WITH collect(nodes) AS all_nodes_lists, collect(relationships) AS all_rels_lists
                WITH reduce(acc = [], nl IN all_nodes_lists | acc + nl) AS all_nodes,
                     reduce(acc = [], rl IN all_rels_lists | acc + rl) AS all_rels
                UNWIND all_nodes AS n2
                WITH collect(DISTINCT {labels: labels(n2), props: properties(n2)}) AS nodes, all_rels
                UNWIND all_rels AS r2
                RETURN nodes,
                       collect(DISTINCT {type: type(r2), props: properties(r2),
                               start_uuid: coalesce(properties(startNode(r2)).uuid, toString(startNode(r2).paperless_id)),
                               end_uuid: coalesce(properties(endNode(r2)).uuid, toString(endNode(r2).paperless_id)),
                               weight: r2.weight}) AS relationships
                """,
                uuids=entity_uuids, depth=depth,
            )
            record = await result.single()
            if not record:
                return await self._get_subgraph_no_apoc(entity_uuids, depth)
            return {"nodes": record["nodes"][:50], "relationships": record["relationships"][:100]}

    async def _get_subgraph_no_apoc(self, entity_uuids: list[str], depth: int) -> dict:
        """Fallback subgraph query without APOC."""
        async with self.driver.session() as session:
            result = await session.run(
                """
                MATCH path = (start)-[*1..3]-(end)
                WHERE start.uuid IN $uuids
                UNWIND nodes(path) AS n
                UNWIND relationships(path) AS r
                WITH collect(DISTINCT {labels: labels(n), props: properties(n)}) AS nodes,
                     collect(DISTINCT {type: type(r), props: properties(r),
                             start_uuid: coalesce(properties(startNode(r)).uuid, toString(startNode(r).paperless_id)),
                             end_uuid: coalesce(properties(endNode(r)).uuid, toString(endNode(r).paperless_id)),
                             weight: r.weight}) AS rels
                RETURN nodes, rels
                """,
                uuids=entity_uuids,
            )
            record = await result.single()
            if not record:
                return {"nodes": [], "relationships": []}
            return {"nodes": record["nodes"][:50], "relationships": record["rels"][:100]}


    async def get_document_dates(self, document_ids: list[int]) -> dict[int, str]:
        """Indexed Paperless dates are retrieval hints, not event evidence."""
        if not document_ids:
            return {}
        async with self.driver.session() as session:
            result = await session.run(f"""
                MATCH (d:Document) WHERE d.paperless_id IN $ids
                RETURN d.paperless_id AS document_id, {_DATE_SORT_KEY.replace("n.date", "d.date")} AS date
                ORDER BY document_id
                """, ids=document_ids[:500])
            return {row["document_id"]: row["date"] for row in await result.data()}

    async def get_all_document_ids(self) -> set[int]:
        """Return all paperless_id values for Document nodes in the graph."""
        async with self.driver.session() as session:
            result = await session.run(
                "MATCH (d:Document) WHERE d.paperless_id IS NOT NULL RETURN d.paperless_id AS pid"
            )
            records = await result.data()
            return {r["pid"] for r in records}

    async def delete_document_graph(self, paperless_id: int):
        """Remove this document's support and only its newly orphaned entities."""
        async def write(tx):
            result = await tx.run("""
                MATCH (a)-[r]->(b)
                WHERE r.source_doc = $pid OR $pid IN coalesce(r.source_doc_ids, [])
                   OR a.paperless_id = $pid OR b.paperless_id = $pid
                SET r._support_lock = true
                RETURN elementId(r) AS id, properties(r) AS props,
                       a.uuid AS a_uuid, b.uuid AS b_uuid,
                       a.paperless_id = $pid OR b.paperless_id = $pid AS document_edge
                """, pid=paperless_id)
            affected = set()
            rows = [dict(row) async for row in result]
            for row in rows:
                affected.update(x for x in (row["a_uuid"], row["b_uuid"]) if x)
                records = support_records(row["props"])
                records.pop(paperless_id, None)
                if records and not row["document_edge"]:
                    props = merge_support_properties({"support_records": [json.dumps(r) for r in records.values()]})
                    await tx.run("MATCH ()-[r]->() WHERE elementId(r) = $id SET r = $props", id=row["id"], props=props)
                else:
                    await tx.run("MATCH ()-[r]->() WHERE elementId(r) = $id DELETE r", id=row["id"])
            # Entities this document supported without finishing an edge are cleanup candidates too.
            result = await tx.run("""MATCH (n) WHERE $pid IN coalesce(n.source_doc_ids, []) AND NOT n:Document
                             SET n.source_doc_ids = [id IN n.source_doc_ids WHERE id <> $pid]
                             RETURN n.uuid AS uuid""", pid=paperless_id)
            affected.update([row["uuid"] async for row in result if row["uuid"]])
            await tx.run("MATCH (d:Document {paperless_id: $pid}) DETACH DELETE d", pid=paperless_id)
            # Promote legacy node-local negatives before UUID deletion. PG is
            # committed first; a failed graph transaction merely leaves a safe,
            # idempotent revocation. A failed PG write rolls graph cleanup back.
            result = await tx.run("""MATCH (n) WHERE n.uuid IN $affected AND NOT n:Document
                                  RETURN properties(n) AS props, labels(n) AS labels""", affected=list(affected))
            await self._preserve_alias_revocations([{"properties": row["props"], "labels": row["labels"]} async for row in result])
            await tx.run("""MATCH (n) WHERE n.uuid IN $affected AND NOT n:Document
                             AND NOT coalesce(n.review_anchor, false)
                             AND size(coalesce(n.source_doc_ids, [])) = 0
                             AND NOT EXISTS { (n)--() }
                             DELETE n""", affected=list(affected))
            # A surviving entity's vector row can hold text this document wrote, so every affected
            # entity loses its row; the next document that binds the entity writes it again.
            await self._delete_entity_embeddings(list(affected))
        async with self.driver.session() as session:
            await session.execute_write(write)

    async def get_counts(self) -> dict:
        async with self.driver.session() as session:
            node_result = await session.run("MATCH (n) RETURN count(n) AS count")
            node_record = await node_result.single()
            rel_result = await session.run("MATCH ()-[r]->() RETURN count(r) AS count")
            rel_record = await rel_result.single()
            doc_result = await session.run("MATCH (d:Document) RETURN count(d) AS count")
            doc_record = await doc_result.single()
            nodes = node_record["count"] if node_record else 0
            docs = doc_record["count"] if doc_record else 0
            return {
                "nodes": nodes,
                "entities": nodes - docs,
                "relationships": rel_record["count"] if rel_record else 0,
                "documents": docs,
            }

    async def get_entity_review_candidates(self, ignored_pairs: set[tuple[str, str]], limit: int = 50) -> list[dict]:
        """Find likely duplicate entities for human review."""
        async with self.driver.session() as session:
            result = await session.run(
                """
                MATCH (n)
                WHERE n.uuid IS NOT NULL
                  AND NOT n:Document
                  AND (n.name IS NOT NULL OR n.title IS NOT NULL)
                RETURN n.uuid AS uuid, labels(n) AS labels,
                       coalesce(n.name, n.title) AS name,
                       properties(n) AS properties
                LIMIT 2000
                """
            )
            entities = [dict(r) async for r in result]

        by_label: dict[str, list[dict]] = defaultdict(list)
        for entity in entities:
            entity_uuid = self._first_text(entity.get("uuid"))
            entity_name = self._first_text(entity.get("name"))
            if not entity_uuid or len(entity_name) < 3:
                continue
            entity["uuid"] = entity_uuid
            entity["name"] = entity_name
            properties = entity.get("properties") or {}
            properties["uuid"] = entity_uuid
            entity["properties"] = properties
            label = (entity.get("labels") or ["Unknown"])[0]
            by_label[label].append(entity)

        candidates = []
        for label, group in by_label.items():
            for i, left in enumerate(group):
                left_name = left["name"]
                for right in group[i + 1:]:
                    pair = tuple(sorted([str(left["uuid"]), str(right["uuid"])]))
                    if pair[0] == pair[1]:
                        continue
                    if pair in ignored_pairs:
                        continue
                    right_name = right["name"]
                    score = fuzz.token_sort_ratio(left_name, right_name)
                    if score >= 82:
                        candidates.append({
                            "score": score,
                            "label": label,
                            "left": left,
                            "right": right,
                        })

        candidates.sort(key=lambda c: c["score"], reverse=True)
        return candidates[:limit]

    async def review_image(self, ids: list[str]) -> dict:
        async with self.driver.session() as session:
            image, _ = await session.execute_read(_entity_image, ids)
            return image

    async def replace_aliases(self, uid: str, kind: str, version: str, fields: dict):
        async def update(tx):
            result = await tx.run("""MATCH (n {uuid: $uid}) SET n.uuid = n.uuid
                                     RETURN labels(n) AS labels, properties(n) AS props""", uid=uid)
            rows = await result.data()
            if (len(rows) != 1 or rows[0]["labels"] != [kind] or "paperless_id" in rows[0]["props"]
                    or alias_version(rows[0]["props"]) != version):
                raise MergeDrift("This record changed. Reload its aliases before editing.")
            await (await tx.run("""MATCH (n {uuid: $uid})
                                   SET n.aliases = $aliases, n.alias_records = $alias_records""",
                                uid=uid, **fields)).consume()

        async with self.driver.session() as session:
            await session.execute_write(update)

    async def check_group_undo(self, journal: dict):
        """Never start a group undo that would overwrite later graph changes."""
        before = journal["before_image"]
        current = await self.review_image([node["props"]["uuid"] for node in before["nodes"]])
        if journal["status"] == "reverting" and _comparable(current) == _comparable(
                {key: before[key] for key in ("nodes", "edges")}):
            return
        if not journal.get("after_image") or _comparable(current) != _comparable(journal["after_image"]):
            raise MergeDrift("The merged record changed. Undo later changes first. No records were overwritten.")

    async def review_candidates(self, label: str, *, for_alias: bool = False) -> list[dict]:
        """Project just names and source IDs for one label, including legacy document links."""
        from app.entity_policy import ENTITY_TYPES
        if label not in ENTITY_TYPES or label == "Document":
            raise ValueError("Unsupported entity label")
        fields = ("n.alias_records AS alias_records" if for_alias else
                  "n.aliases AS aliases, n.resolution_status AS status, "
                  "coalesce(n.source_doc_ids, []) + [(n)--(d:Document) | d.paperless_id] AS docs")
        async with self.driver.session() as session:
            result = await session.run(f"""
                MATCH (n:{label}) WHERE n.uuid IS NOT NULL AND n.name IS NOT NULL
                    AND NOT n:Document AND n.paperless_id IS NULL AND size(labels(n)) = 1
                    AND (n.entity_type IS NULL OR n.entity_type = $label)
                RETURN n.uuid AS uuid, n.name AS name, {fields}""", label=label)
            return await result.data()

    async def review_names(self, image: dict, documents: list[int]) -> tuple[dict, dict]:
        neighbor_ids = {edge[end]["uuid"] for edge in image["edges"] for end in ("start", "end")
                        if "uuid" in edge[end]}
        async with self.driver.session() as session:
            result = await session.run("""
                MATCH (n) WHERE n.uuid IN $ids AND NOT n:Document AND n.paperless_id IS NULL
                RETURN n.uuid AS id, coalesce(n.name, n.display_name, n.title) AS name""", ids=list(neighbor_ids))
            names = {row["id"]: row["name"] async for row in result}
            result = await session.run("""
                MATCH (d:Document) WHERE d.paperless_id IN $ids
                RETURN d.paperless_id AS id, d.title AS title""", ids=documents)
            return names, {str(row["id"]): {"title": row["title"]} async for row in result}

    async def merge_entities(self, primary_uuid: str, duplicate_uuid: str, *, merge_id: str,
                             review_id: str | None = None, review_method: str | None = None,
                             additional_uuids: tuple[str, ...] = (), expected_version: str | None = None) -> dict:
        """Atomically preserve canonical identity, aliases and relationship support.

        Human review policy is enforced by EntityResolver before calling this
        storage operation. Exact UUID lookup also rejects ambiguous legacy IDs.
        The journal row with before and after images commits in PG before the
        graph does, so a failed journal write leaves the graph unmerged.
        """
        from app.entity_policy import EXPLICIT_REVIEW_METHOD
        if review_id and review_method != EXPLICIT_REVIEW_METHOD:
            raise ValueError("Trusted alias writes require explicit review origin")
        selected = [primary_uuid, duplicate_uuid, *additional_uuids]
        if not all(selected) or len(set(selected)) != len(selected):
            raise ValueError("Two different entity UUIDs are required")
        if additional_uuids and not (review_id and expected_version):
            raise ValueError("A reviewed preview is required for a group merge.")

        async def merge(tx):
            result = await tx.run(
                """MATCH (n) WHERE n.uuid IN $uuids
                   WITH n ORDER BY n.uuid
                   SET n.uuid = n.uuid
                   RETURN elementId(n) AS id, labels(n) AS labels, properties(n) AS props""",
                uuids=selected,
            )
            nodes = await result.data()
            if len(nodes) != len(selected) or {n["props"]["uuid"] for n in nodes} != set(selected):
                raise ValueError("Entity pair not found")
            primary = next(n for n in nodes if n["props"]["uuid"] == primary_uuid)
            duplicates = [n for n in nodes if n != primary]
            if any("Document" in n["labels"] or "paperless_id" in n["props"] for n in nodes):
                raise ValueError("Document nodes cannot be merged as entities")
            if any(set(primary["labels"]) != set(n["labels"]) for n in duplicates):
                raise ValueError("Entity types must match")
            before, _ = await _entity_image(tx, selected)
            if expected_version and fingerprint(primary_uuid, before) != expected_version:
                raise MergeDrift("Records changed. Review a fresh preview before merging.")

            result = await tx.run(
                """MATCH (n) WHERE elementId(n) IN $ids
                   MATCH (n)-[r]-()
                   WITH DISTINCT r
                   RETURN elementId(r) AS id, type(r) AS type,
                          elementId(startNode(r)) AS start, elementId(endNode(r)) AS end,
                          properties(r) AS props""",
                ids=[n["id"] for n in nodes],
            )
            grouped = defaultdict(list)
            removed = {n["id"] for n in duplicates}
            for edge in await result.data():
                endpoints = tuple(primary["id"] if edge[k] in removed else edge[k] for k in ("start", "end"))
                grouped[(*endpoints, edge["type"])].append(edge)

            props = dict(primary["props"])
            alternate = {n["props"].get("name") for n in duplicates}
            for node in duplicates:
                if expected_version:
                    _fill_missing_fields(props, node["props"])
                else:
                    props = {**node["props"], **props}
            source_docs = set()
            if expected_version:
                source_docs.update(edge[side]["paperless_id"] for edge in before["edges"] for side in ("start", "end")
                                   if type(edge[side].get("paperless_id")) is int)
            for node in nodes:
                alternate.update(aliases(node["props"]))
                source_docs.update(v for v in node["props"].get("source_doc_ids", []) if type(v) is int)
            alternate.discard(primary["props"].get("name"))
            props["aliases"] = sorted(alias for alias in alternate if isinstance(alias, str) and alias)
            # Preserve unknown legacy strings and records, without blessing them.
            records = [value for node in nodes for value in (node["props"].get("alias_records") or [])]
            if review_id:
                from app.entity_policy import human_alias_record, trusted_aliases
                kind = primary["props"].get("entity_type") or primary["labels"][0]
                reviewed = {n["props"]["name"] for n in duplicates}
                for node in nodes:
                    reviewed.update(trusted_aliases(node["props"], kind, -1, ""))
                for alias in sorted(reviewed):
                    record = human_alias_record(primary["props"]["name"], alias, kind, review_id, review_method=review_method)
                    records.append(json.dumps(record, sort_keys=True))
            # A record's display name follows the surviving fields, not whichever node had one.
            props.pop("display_name", None)
            if (kind := record_label(primary["labels"])) and (name := record_display_name(kind, props)):
                props["display_name"] = name
            props["alias_records"] = list(dict.fromkeys(records))
            props["identity_hints"] = sorted({value for node in nodes for value in node["props"].get("identity_hints", [])})
            if expected_version and props.get("resolution_status") == "ambiguous":
                props["resolution_status"] = "new"  # the reviewer selected this identity, normal homonym checks still apply

            updated, obsolete = [], []
            created = defaultdict(list)
            for (start, end, rel_type), edges in grouped.items():
                combined = merge_support_properties(*(edge["props"] for edge in edges))
                source_docs.update(combined.get("source_doc_ids") or [])
                # Keep the existing canonical edge ID whenever possible.
                survivor = next((e for e in edges if e["start"] == start and e["end"] == end), None)
                if survivor:
                    updated.append({"id": survivor["id"], "props": combined})
                else:
                    created[rel_type].append({"start": start, "end": end, "props": combined})
                obsolete.extend(e["id"] for e in edges if not survivor or e["id"] != survivor["id"])
            if updated:
                await (await tx.run("""UNWIND $edges AS e MATCH ()-[r]->() WHERE elementId(r) = e.id
                                      SET r = e.props""", edges=updated)).consume()
            for rel_type, edges in created.items():
                escaped_type = rel_type.replace("`", "``")
                await (await tx.run(f"""UNWIND $edges AS e
                    MATCH (a) WHERE elementId(a) = e.start MATCH (b) WHERE elementId(b) = e.end
                    CREATE (a)-[r:`{escaped_type}`]->(b) SET r = e.props""", edges=edges)).consume()
            if obsolete:
                await (await tx.run("MATCH ()-[r]->() WHERE elementId(r) IN $ids DELETE r", ids=obsolete)).consume()

            props["source_doc_ids"] = sorted(source_docs)
            result = await tx.run(
                """MATCH (duplicate) WHERE elementId(duplicate) IN $removed
                   DELETE duplicate
                   WITH count(*) AS removed_count
                   MATCH (primary) WHERE elementId(primary) = $primary AND removed_count = size($removed)
                   SET primary = $props
                   RETURN labels(primary) AS labels, properties(primary) AS properties""",
                primary=primary["id"], removed=list(removed), props=props,
            )
            merged = dict(await result.single(strict=True))
            after, _ = await _entity_image(tx, [primary_uuid])
            from app.embeddings import embeddings_store
            await (self.review_store or embeddings_store).insert_merge_journal({
                "merge_id": merge_id, "review_id": review_id, "primary_uuid": primary_uuid,
                "duplicate_uuid": duplicate_uuid, "decision": "reviewed_group" if expected_version else "merged",
                "review_method": review_method or "",
                "before_image": before, "after_image": after,
                "risk_flags": selection_flags(before, primary_uuid)[0],
            })
            await self._delete_entity_embeddings(selected[1:])
            return merged

        async with self.driver.session() as session:
            return await session.execute_write(merge)

    async def unmerge_entities(self, journal: dict) -> str:
        """Write the before-image back while the survivor still equals the after-image.

        Returns "restored", or "already_restored" when a previous attempt committed.
        Raises MergeDrift, without writing, when anything differs.
        """
        primary_uuid = journal["primary_uuid"]
        before, after = journal["before_image"], journal.get("after_image")
        selected = [node["props"]["uuid"] for node in before["nodes"]]
        duplicate_keys = {_canonical({"uuid": uid}) for uid in selected if uid != primary_uuid}

        async def unmerge(tx):
            await tx.run("MATCH (n) WHERE n.uuid IN $uuids WITH n ORDER BY n.uuid SET n.uuid = n.uuid", uuids=selected)
            current, ids = await _entity_image(tx, selected)
            if any(node["props"].get("uuid") != primary_uuid for node in current["nodes"]):
                if _comparable(current) == _comparable({k: before[k] for k in ("nodes", "edges")}):
                    return "already_restored"
                raise MergeDrift("The duplicate entity exists again in another state")
            if not after or _comparable(current) != _comparable(after):
                raise MergeDrift("The surviving entity changed after the merge")
            if any(_canonical(edge[end]) not in ids and _canonical(edge[end]) not in duplicate_keys
                   for edge in before["edges"] for end in ("start", "end")):
                raise MergeDrift("A relationship endpoint no longer exists")

            await tx.run("MATCH (n)-[r]-() WHERE n.uuid = $uuid DELETE r", uuid=primary_uuid)
            for node in before["nodes"]:
                if node["props"]["uuid"] == primary_uuid:
                    await tx.run("MATCH (n) WHERE elementId(n) = $id SET n = $props",
                                 id=ids[_canonical({"uuid": primary_uuid})], props=_restored_props(node))
                    continue
                if not all(re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", label) for label in node["labels"]):
                    raise ValueError("Invalid journaled entity label")
                result = await tx.run(f"CREATE (n:{':'.join(node['labels'])}) SET n = $props RETURN elementId(n) AS id",
                                      props=_restored_props(node))
                ids[_canonical({"uuid": node["props"]["uuid"]})] = (await result.single(strict=True))["id"]
            by_type = defaultdict(list)
            for edge in before["edges"]:
                by_type[edge["type"]].append({"start": ids[_canonical(edge["start"])],
                                              "end": ids[_canonical(edge["end"])], "props": edge["props"]})
            for rel_type, edges in by_type.items():
                escaped_type = rel_type.replace("`", "``")
                await (await tx.run(f"""UNWIND $edges AS e
                    MATCH (a) WHERE elementId(a) = e.start MATCH (b) WHERE elementId(b) = e.end
                    CREATE (a)-[r:`{escaped_type}`]->(b) SET r = e.props""", edges=edges)).consume()
            return "restored"

        async with self.driver.session() as session:
            return await session.execute_write(unmerge)

    async def reset_unmerged_fields(self, journal: dict) -> bool:
        """Drift fallback: undo the merge's node-field changes on the survivor.

        Fields changed after the merge keep their current value. Returns False,
        without writing, when the survivor is gone or the duplicate exists again.
        """
        primary_uuid, duplicate_uuid = journal["primary_uuid"], journal["duplicate_uuid"]
        survivor = next(n for n in journal["before_image"]["nodes"] if n["props"]["uuid"] == primary_uuid)
        before = survivor["props"]
        after = next(n["props"] for n in journal["after_image"]["nodes"] if n["props"]["uuid"] == primary_uuid)

        async def write(tx):
            result = await tx.run("""MATCH (n) WHERE n.uuid IN $uuids SET n.uuid = n.uuid
                                     RETURN n.uuid AS uuid, properties(n) AS props""", uuids=[primary_uuid, duplicate_uuid])
            current = {row["uuid"]: row["props"] for row in await result.data()}
            if duplicate_uuid in current or primary_uuid not in current:
                return False
            await tx.run("MATCH (n) WHERE n.uuid = $uuid SET n = $props", uuid=primary_uuid,
                         props=_restored_props({"labels": survivor["labels"],
                                                "props": _three_way_fields(before, after, current[primary_uuid])}))
            return True

        async with self.driver.session() as session:
            return await session.execute_write(write)

    async def search_nodes(
        self, query: str, node_type: str = None, limit: int = 20, *,
        offset: int = 0, doc_type: str | None = None, sort: str = "relevance",
        direction: str = "desc", include_page: bool = False, entity: str = "",
        exclude_documents: bool = False, graph_fields: bool = False,
    ) -> list[dict] | dict:
        """Filter the whole graph before bounded, deterministic pagination."""
        if node_type and not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", node_type):
            raise ValueError(f"Invalid node type: {node_type}")
        if isinstance(limit, bool) or not 1 <= limit <= 200:
            raise ValueError("Search limit must be between 1 and 200")
        if isinstance(offset, bool) or offset < 0:
            raise ValueError("Search offset must be nonnegative")
        orders = {
            "relevance": "score",
            "title": "toLower(coalesce(toStringOrNull(n.title), toStringOrNull(n.name), toStringOrNull(n.display_name), ''))",
            "date": _DATE_SORT_KEY,
            "doc_type": "coalesce(toStringOrNull(n.doc_type), 'unknown')",
            "paperless_id": "n.paperless_id",
        }
        documents = sort == "documents"
        graph_fields = graph_fields or documents
        if (sort not in orders and not documents) or direction not in {"asc", "desc"}:
            raise ValueError("Invalid search ordering")
        terms = self._search_terms(query)
        # Only the documents sort lists entities for an empty query.
        if not terms and not node_type and not documents:
            empty = {"results": [], "total": 0, "offset": offset, "limit": limit,
                     "has_more": False, "doc_types": {}}
            return empty if include_page else []
        label = f":{node_type}" if node_type else ""
        # Only an entity filter adds this scope, so the default query stays unchanged.
        scope = """
            OPTIONAL MATCH (e {uuid: $entity}) WHERE NOT e:Document
            WITH e, coalesce(e.source_doc_ids, []) AS entity_docs
        """ if entity else ""
        where = """WHERE e IS NOT NULL AND (n.paperless_id IN entity_docs
                                         OR EXISTS { (n)-[:MENTIONS]-(e) })""" if entity else ""
        if exclude_documents:
            # A node with a Paperless id is a document too, whatever its labels.
            clause = "NOT n:Document AND n.paperless_id IS NULL"
            where = f"{where} AND {clause}" if where else f"WHERE {clause}"
        match = f"""{scope}
            MATCH (n{label}) {where}
            WITH n, toLower(
                coalesce(toStringOrNull(n.title), '') + ' ' +
                coalesce(toStringOrNull(n.name), '') + ' ' +
                coalesce(toStringOrNull(n.display_name), '') + ' ' +
                coalesce(toStringOrNull(n.doc_type), '') + ' ' +
                coalesce(toStringOrNull(n.date), '') + ' ' +
                coalesce(toStringOrNull(n.paperless_id), '') + ' ' +
                reduce(text = '', alias IN coalesce(n.aliases, []) |
                       text + ' ' + coalesce(toStringOrNull(alias), ''))
            ) AS searchable
            WITH n, size([term IN $terms WHERE searchable CONTAINS term]) AS score
            WHERE size($terms) = 0 OR score > 0
        """
        parameters = {"terms": terms, "doc_type": doc_type or "", "limit": limit, "offset": offset,
                      "entity": entity}
        async with self.driver.session() as session:
            total = None
            facets = {}
            if include_page:
                counts = await session.run(match + """
                    WITH coalesce(toStringOrNull(n.doc_type), 'unknown') AS doc_type, count(*) AS count
                    RETURN coalesce(sum(CASE WHEN $doc_type = '' OR doc_type = $doc_type
                                             THEN count ELSE 0 END), 0) AS total,
                           collect({type: doc_type, count: count}) AS doc_types
                """, **parameters)
                record = await counts.single()
                total = int(record["total"]) if record else 0
                facets = {item["type"]: item["count"] for item in (record["doc_types"] if record else [])}
            fields = f""", {_EVIDENCE_DOC_COUNT} AS evidence_doc_count,
                CASE WHEN size($terms) = 0 OR any(term IN $terms WHERE toLower(coalesce(
                         toStringOrNull(n.name), toStringOrNull(n.title), toStringOrNull(n.display_name), '')) CONTAINS term) THEN null
                     ELSE head([alias IN coalesce(n.aliases, []) WHERE any(term IN $terms WHERE
                         toLower(coalesce(toStringOrNull(alias), '')) CONTAINS term) | toStringOrNull(alias)])
                END AS matched_alias""" if graph_fields else ""
            order = ("evidence_doc_count DESC, toLower(coalesce(toStringOrNull(n.name), toStringOrNull(n.title), toStringOrNull(n.display_name), '')) ASC"
                     if documents else f"{orders[sort]} {direction.upper()}")
            exact = ""
            if graph_fields and exclude_documents and sort == "relevance":
                # Keep exact names and aliases together. A source-backed alias precedes a stale, sourceless name.
                parameters["name"] = query.strip().lower()
                exact = """, toLower(trim(coalesce(toStringOrNull(n.name), toStringOrNull(n.display_name), ''))) = $name AS by_name,
                    head([alias IN coalesce(n.aliases, []) WHERE toLower(trim(toStringOrNull(alias))) = $name]) AS by_alias"""
                order = ("CASE WHEN by_name AND evidence_doc_count > 0 THEN 3 "
                         "WHEN by_alias IS NOT NULL AND evidence_doc_count > 0 THEN 2 "
                         "WHEN by_name THEN 1 ELSE 0 END DESC, " + order)
            result = await session.run(match + f"""
                WITH n, score{exact}
                WHERE $doc_type = '' OR coalesce(toStringOrNull(n.doc_type), 'unknown') = $doc_type
                RETURN labels(n) AS labels, properties(n) AS props{fields}{", by_name, by_alias" if exact else ""}
                ORDER BY {order},
                         coalesce(toStringOrNull(n.date), '') DESC,
                         coalesce(toStringOrNull(n.uuid), toStringOrNull(n.paperless_id), elementId(n)) ASC
                SKIP $offset LIMIT $limit
            """, **parameters)
            rows = [{"labels": row["labels"], "properties": row["props"],
                     **({"evidence_doc_count": row["evidence_doc_count"],
                         "matched_alias": row["by_alias"] if exact and not row["by_name"] and row["by_alias"] else row["matched_alias"]}
                        if graph_fields else {})} async for row in result]
        if not include_page:
            return rows
        return {"results": rows, "total": total, "offset": offset, "limit": limit,
                "has_more": offset + len(rows) < total, "doc_types": facets}

    async def get_node(self, node_uuid: str) -> Optional[dict]:
        async with self.driver.session() as session:
            result = await session.run(
                """
                MATCH (n) WHERE n.uuid = $uuid OR n.paperless_id = $pid
                OPTIONAL MATCH (n)-[r]-(m)
                WITH n, r, m ORDER BY elementId(r)
                RETURN labels(n) AS labels, properties(n) AS props,
                       collect({rel_type: type(r), direction: CASE WHEN startNode(r) = n THEN 'out' ELSE 'in' END,
                               rel_props: properties(r), neighbor_labels: labels(m),
                               neighbor_props: properties(m)}) AS relationships
                """,
                uuid=node_uuid, pid=_try_int(node_uuid),
            )
            record = await result.single()
            if not record:
                return None
            return {
                "labels": record["labels"],
                "properties": record["props"],
                "relationships": record["relationships"],
            }

    async def get_overview(self) -> dict:
        """Compact entity map, with undirected pairs and no evidence content."""
        _, owner, _ = await self.get_owner_matches()
        limit = 8000
        linked = """EXISTS { (n)-[r]-(m) WHERE NOT m:Document AND m.uuid IS NOT NULL
                             AND m <> n AND NOT type(r) IN $evidence }"""
        async with self.driver.session() as session:
            # Send the compact rows in one bounded result. The extra row detects a truncated map.
            result = await session.run(f"""
                RETURN COLLECT {{
                    MATCH (n) WHERE NOT n:Document AND n.uuid IS NOT NULL AND {linked}
                    WITH n, {_LINK_COUNT} AS link_count
                    ORDER BY link_count DESC, n.uuid LIMIT $take
                    RETURN [n.uuid, head(labels(n)),
                            left(coalesce(toStringOrNull(n.name), toStringOrNull(n.title), toStringOrNull(n.display_name), ''), 60),
                            {_EVIDENCE_DOC_COUNT}, link_count] AS node
                }} AS nodes, COUNT {{
                    MATCH (n) WHERE NOT n:Document AND n.uuid IS NOT NULL
                        AND EXISTS {{ (n)--(:Document) }} AND NOT {linked}
                }} AS unlinked
            """, evidence=EVIDENCE_TYPES, take=limit + 1)
            summary = await result.single()
            truncated = len(summary["nodes"]) > limit
            nodes = sorted(summary["nodes"][:limit], key=lambda row: row[0])
            indices = {row[0]: i for i, row in enumerate(nodes)}
            # Only a truncated map needs an 8,000-id membership test in the database.
            scope = "AND a.uuid IN $ids AND b.uuid IN $ids" if truncated else ""
            result = await session.run(f"""
                MATCH (a)-[r]->(b)
                WHERE a.uuid IS NOT NULL AND b.uuid IS NOT NULL AND NOT a:Document AND NOT b:Document
                      AND a <> b AND NOT type(r) IN $evidence {scope}
                RETURN a.uuid AS source, b.uuid AS target, type(r) AS type,
                       r {{ .support_records, .source_doc, .source_doc_ids, .inferred, .implied }} AS props
                ORDER BY elementId(r)
            """, ids=list(indices) if truncated else [], evidence=EVIDENCE_TYPES)
            edges = {}
            async for row in result:
                # An update between reads can add a pair whose endpoints the first read did not see.
                if row["source"] in indices and row["target"] in indices:
                    key = f"{row['source']}~{row['type']}~{row['target']}"
                    _collect_link(edges, key, row, row["props"])
        pairs = {}
        family_indices = {key: i for i, key in enumerate(f[0] for f in FAMILIES if f[0] != "evidence")}
        for row, props in edges.values():
            pair = tuple(sorted((indices[row["source"]], indices[row["target"]])))
            merged = pairs.setdefault(pair, {"documents": set(), "inferred": [], "families": 0})
            records = support_records(props)
            merged["documents"].update(records)
            merged["inferred"].extend([record["inferred"] for record in records.values()] or
                                      [bool(props.get("inferred") or props.get("implied"))])
            merged["families"] |= 1 << family_indices[classify_relationship(row["type"])[0]]
        links = []
        for (source, target), merged in sorted(pairs.items()):
            inferred = merged["inferred"]
            support = 2 if all(inferred) else 1 if any(inferred) else 0
            links.append([source, target, len(merged["documents"]), support, merged["families"]])
        version = hashlib.sha256(json.dumps([list(indices), sorted(edges)], separators=(',', ':')).encode()).hexdigest()
        return {"version": version, "columns": ["id", "label", "name", "evidence_doc_count", "link_count"],
                "nodes": nodes,
                "links": links, "link_columns": ["source", "target", "weight", "support", "families"],
                "owner": indices.get(owner), "unlinked": summary["unlinked"], "truncated": truncated}

    async def get_relationships(self, *, owner_hidden: bool = False, families: Optional[Collection[str]] = None,
                                support: str = "all", min_docs: int = 1, entity: Optional[str] = None,
                                neighbor: Optional[str] = None, after: str = "", limit: int = 500) -> dict:
        """Every directed entity relationship Overview summarizes, one per source~type~target, in key order.

        Same scope as `get_overview` without its entity cap: no Documents, evidence types or self-links. Filters apply
        to each relationship; `total` counts every match, and `next` is the key to pass as `after` for the next page.
        The version covers the owner and every relationship's key and support records, regardless of filters.
        """
        version, owner, relationships = await self._until_commit("relationships", self._read_relationships)
        page, nodes = [], {}
        total, more = 0, False
        for item, source, target in relationships:
            ends = (item["source"], item["target"])
            if (owner_hidden and owner in ends) or (entity and entity not in ends) or (neighbor and neighbor not in ends) \
                    or (families is not None and item["family"] not in families) \
                    or (support == "supported" and item["support_state"] == "inferred") \
                    or (support == "inferred" and item["support_state"] != "inferred") \
                    or (min_docs > 1 and len(item["records"]) < min_docs):
                continue
            total += 1
            if item["key"] <= after:
                continue
            if len(page) >= limit:
                more = True
                continue
            nodes[item["source"]], nodes[item["target"]] = source, target
            page.append(item)
        async with self.driver.session() as session:
            result = await session.run(f"""
                MATCH (d:Document) WHERE d.paperless_id IN $ids
                RETURN d.paperless_id AS id, d.title AS title, d.date AS date, d.doc_type AS doc_type,
                       {_DATE_SORT_KEY.replace("n.date", "d.date")} AS parsed_date
                ORDER BY id
            """, ids=sorted({record["doc_id"] for item in page for record in item["records"]}))
            documents = {str(row["id"]): {**{key: row[key] for key in ("title", "date", "doc_type")},
                                           "parsed_date": _parsed_graph_date(row["parsed_date"])}
                         async for row in result}
        return {"version": version, "total": total,
                "relationships": page, "next": page[-1]["key"] if more else None, "owner": owner,
                "nodes": dict(sorted(nodes.items())), "documents": documents}

    async def _until_commit(self, name: str, read):
        """The result of `read()`, shared by every reader until the next commit to the graph or change of owner setting.

        A read's bookmark names the last committed transaction, so an equal bookmark means an unchanged graph.
        """
        async with self.driver.session() as session:
            await (await session.run("RETURN 1")).consume()
            bookmarks = await session.last_bookmarks()
        state = (frozenset(bookmarks.raw_values), settings.owner_name, settings.owner_aliases)
        if not state[0]:
            return await read()  # Without a bookmark a change would go unseen.

        async def load():
            # The named transaction can still be reaching the store; a session given its bookmark waits for it.
            async with self.driver.session(bookmarks=bookmarks) as session:
                await (await session.run("RETURN 1")).consume()
            return await read()

        def finished(task):
            self._loads.discard(task)
            # Reading the exception here also keeps asyncio from logging it when every reader has left.
            failed = task.cancelled() or task.exception()
            if failed and name in self._kept and self._kept[name][1] is task:
                del self._kept[name]

        if name not in self._kept or self._kept[name][0] != state:
            # shortcut: any commit rereads the whole archive; keep one entry per result, revisit above ~100k relationships or mentions.
            task = asyncio.create_task(load())
            self._loads.add(task)
            task.add_done_callback(finished)
            self._kept[name] = (state, task)
        # A reader that goes away must not cancel the read that others wait for.
        return await asyncio.shield(self._kept[name][1])

    async def _read_relationships(self) -> tuple[str, Optional[str], list[tuple[dict, dict, dict]]]:
        """(version, owner, every relationship with its two end nodes, in key order)."""
        _, owner, _ = await self.get_owner_matches()
        async with self.driver.session() as session:
            result = await session.run("""
                MATCH (a)-[r]->(b)
                WHERE a.uuid IS NOT NULL AND b.uuid IS NOT NULL AND NOT a:Document AND NOT b:Document
                      AND a <> b AND NOT type(r) IN $evidence
                RETURN a.uuid AS source, b.uuid AS target, type(r) AS type, properties(r) AS props,
                       head(labels(a)) AS source_label, coalesce(toStringOrNull(a.name), toStringOrNull(a.title), toStringOrNull(a.display_name), '') AS source_name,
                       head(labels(b)) AS target_label, coalesce(toStringOrNull(b.name), toStringOrNull(b.title), toStringOrNull(b.display_name), '') AS target_name
                ORDER BY elementId(r)
            """, evidence=EVIDENCE_TYPES)
            # The order fixes how parallel edges merge (the last scalar flag wins), so a stable archive keeps one version.
            merged = {}
            async for row in result:
                key = f"{row['source']}~{row['type']}~{row['target']}"
                _collect_link(merged, key, row, row["props"])
        relationships, nodes = [], {}
        fingerprint = hashlib.sha256(json.dumps(owner).encode())
        for key in sorted(merged):
            row, props = merged.pop(key)
            records = support_records(props)
            state = link_support(props, records=records)
            evidence = [(doc_id, record["inferred"], record.get("confidence")) for doc_id, record in sorted(records.items())]
            fingerprint.update(json.dumps([key, state["support_state"], evidence]).encode())
            source, target = (nodes.setdefault((row[end], row[f"{end}_label"], row[f"{end}_name"]),
                                               {"label": row[f"{end}_label"], "name": row[f"{end}_name"]}) for end in ("source", "target"))
            relationships.append(({"key": key, "source": row["source"], "target": row["target"], "type": row["type"],
                                   "family": classify_relationship(row["type"])[0], **state, "records": _summary_records(records)},
                                  source, target))
        return fingerprint.hexdigest(), owner, relationships

    async def get_mentions(self, *, owner_hidden: bool = False, after: str = "", limit: int = 1000) -> dict:
        """Every recorded document mention: one per Document and entity joined by MENTIONS, keyed `<doc_id>~<uuid>`.

        Pages like `get_relationships`: `total` counts every match, `next` is the `after` of the next page, and `version`
        identifies the whole mention set and the owner, whatever the filter. Only the owner filter applies. Rows carry
        document ids, never titles or dates, so a page shows nothing of a source the reader may not open.
        """
        version, owner, keys, rows = await self._until_commit("mentions", self._read_mentions)
        matches = [key for key in keys if rows[key]["entity"] != owner] if owner_hidden else keys
        start = bisect.bisect_right(matches, after)
        page = matches[start:start + limit]
        return {"version": version, "total": len(matches),
                "mentions": [{"key": key, "doc_id": rows[key]["doc_id"], "entity": rows[key]["entity"]} for key in page],
                "next": page[-1] if start + limit < len(matches) else None, "owner": owner,
                "nodes": {rows[key]["entity"]: {"label": rows[key]["label"], "name": rows[key]["name"]} for key in page}}

    async def _read_mentions(self) -> tuple[str, Optional[str], list[str], dict[str, dict]]:
        """(version, owner, every key in order, the row of each key)."""
        _, owner, _ = await self.get_owner_matches()
        async with self.driver.session() as session:
            result = await session.run("""
                MATCH (d:Document)-[:MENTIONS]-(n)
                WHERE d.paperless_id IS NOT NULL AND n.uuid IS NOT NULL AND NOT n:Document
                RETURN DISTINCT d.paperless_id AS doc_id, n.uuid AS entity, head(labels(n)) AS label,
                       coalesce(toStringOrNull(n.name), toStringOrNull(n.title), toStringOrNull(n.display_name), '') AS name
            """)
            rows = {f"{row['doc_id']}~{row['entity']}": dict(row) async for row in result}
        keys = sorted(rows)
        return hashlib.sha256(json.dumps([owner, keys]).encode()).hexdigest(), owner, keys, rows

    async def get_node_summary(self, node_uuid: str) -> Optional[dict]:
        # shortcut: return all links; revisit server paging above about 2,000 links per entity.
        node = await self.get_node(node_uuid)
        if not node:
            return None
        focus_id = _graph_node_id(node["properties"])
        relationships = [r for r in node["relationships"] if r["rel_type"] is not None]
        neighbor_ids = [_graph_node_id(r["neighbor_props"]) for r in relationships]
        owner_status, owner, matches = await self.get_owner_matches()
        fields = await self.get_node_fields(list(dict.fromkeys([focus_id, *neighbor_ids])), owner)
        focus = {"id": focus_id, "label": node["labels"][0],
                 "name": _display(node["properties"]),
                 "can_review": can_review(node["labels"], node["properties"]),
                 "aliases": node["properties"].get("aliases") or [], **fields[focus_id]}
        document_ids = set(node["properties"].get("source_doc_ids") or [])
        if "Document" in node["labels"]:
            document_ids.add(node["properties"]["paperless_id"])
        merged = {}
        for rel, neighbor_id in zip(relationships, neighbor_ids):
            if neighbor_id is None:
                continue
            source, target = (focus_id, neighbor_id) if rel["direction"] == "out" else (neighbor_id, focus_id)
            _collect_link(merged, f"{source}~{rel['rel_type']}~{target}", rel, rel["rel_props"])
        links = []
        for key, (rel, props) in merged.items():
            neighbor = rel["neighbor_props"]
            neighbor_id = _graph_node_id(neighbor)
            if "Document" in rel["neighbor_labels"]:
                document_ids.add(neighbor["paperless_id"])
            records = support_records(props)
            document_ids.update(records)
            links.append({
                "key": key, "type": rel["rel_type"],
                "family": classify_relationship(rel["rel_type"])[0], "direction": rel["direction"],
                **link_support(props, records=records), "records": _summary_records(records),
                "neighbor": {"id": neighbor_id, "label": rel["neighbor_labels"][0],
                             "name": _display(neighbor),
                             **{key: value for key, value in fields[neighbor_id].items() if key != "is_hub"}},
            })
        async with self.driver.session() as session:
            result = await session.run(f"""
                MATCH (d:Document) WHERE d.paperless_id IN $ids
                RETURN d.paperless_id AS id, d.title AS title, d.date AS date, d.doc_type AS doc_type,
                       {_DATE_SORT_KEY.replace("n.date", "d.date")} AS parsed_date
                ORDER BY id
            """, ids=sorted(document_ids))
            documents = {str(row["id"]): {**{key: row[key] for key in ("title", "date", "doc_type")},
                                           "parsed_date": _parsed_graph_date(row["parsed_date"])}
                         async for row in result}
        return {"focus": focus, "links": sorted(links, key=lambda link: link["key"]),
                "documents": documents, "owner_status": owner_status, "owner_match_count": len(matches),
                "owner_duplicates": [{"id": person["uuid"], "label": "Person", "name": person.get("name") or "",
                                      "evidence_doc_count": person["evidence_doc_count"]}
                                     for person in matches[1:]] if focus_id == owner else []}

    async def get_links_among(self, entity_ids: list[str]) -> dict:
        async with self.driver.session() as session:
            result = await session.run("""
                MATCH (a)-[r]->(b)
                WHERE a.uuid IN $ids AND b.uuid IN $ids
                  AND NOT a:Document AND NOT b:Document
                  AND NOT type(r) IN $evidence_types
                RETURN a.uuid AS source, b.uuid AS target, type(r) AS type, properties(r) AS props
                ORDER BY elementId(r)
            """, ids=entity_ids, evidence_types=EVIDENCE_TYPES)
            merged = {}
            async for row in result:
                key = f"{row['source']}~{row['type']}~{row['target']}"
                _collect_link(merged, key, row, row["props"])
            links = []
            for key, (row, props) in merged.items():
                records = support_records(props)
                links.append({
                    "key": key, "type": row["type"], "family": classify_relationship(row["type"])[0],
                    "source": row["source"], "target": row["target"],
                    **link_support(props, records=records), "records": _summary_records(records),
                })
            total = len(links)
            links = sorted(links, key=lambda link: (-len(link["records"]), link["key"]))[:600]
            document_ids = sorted({record["doc_id"] for link in links for record in link["records"]})
            result = await session.run(f"""
                MATCH (d:Document) WHERE d.paperless_id IN $ids
                RETURN d.paperless_id AS id, d.title AS title, d.date AS date, d.doc_type AS doc_type,
                       {_DATE_SORT_KEY.replace("n.date", "d.date")} AS parsed_date
                ORDER BY id
            """, ids=document_ids)
            documents = {str(row["id"]): {**{key: row[key] for key in ("title", "date", "doc_type")},
                                           "parsed_date": _parsed_graph_date(row["parsed_date"])}
                         async for row in result}
        return {"links": links, "documents": documents, "total": total, "truncated": total > len(links)}

    async def get_link(self, source: str, rel_type: str, target: str) -> Optional[dict]:
        """The per-document records of one link, with quotes and rationale; None when no such link exists."""
        async with self.driver.session() as session:
            result = await session.run("""
                MATCH (a) WHERE a.uuid = $source OR 'doc-' + toString(a.paperless_id) = $source
                MATCH (a)-[r]->(b) WHERE type(r) = $type AND (b.uuid = $target OR 'doc-' + toString(b.paperless_id) = $target)
                RETURN properties(r) AS props ORDER BY elementId(r)
            """, source=source, type=rel_type, target=target)
            props = [row["props"] async for row in result]
        if not props:
            return None
        records = support_records(merge_support_properties(*props))
        rows = []
        for doc_id in sorted(records):
            record = records[doc_id]
            quotes = [span.get("quote") if isinstance(span, dict) else span for span in record.get("evidence_spans") or []]
            rationale = record.get("rationale")
            rationale = " ".join(rationale) if isinstance(rationale, list) else rationale
            rows.append({"doc_id": doc_id, "inferred": record["inferred"], "confidence": record.get("confidence"),
                         "quotes": [quote for quote in quotes if isinstance(quote, str) and quote.strip()],
                         "rationale": rationale if isinstance(rationale, str) and rationale.strip() else None})
        return {"records": rows}

    async def get_neighbors(self, node_uuid: str, depth: int = 2) -> dict:
        depth = max(1, min(int(depth), 4))
        try:
            async with self.driver.session() as session:
                result = await session.run(
                    """
                    MATCH (start) WHERE start.uuid = $uuid OR start.paperless_id = $pid
                    CALL apoc.path.subgraphAll(start, {maxLevel: $depth})
                    YIELD nodes, relationships
                    RETURN [n IN nodes | {labels: labels(n), props: properties(n)}] AS nodes,
                           [r IN relationships | {id: elementId(r), type: type(r), props: properties(r),
                            start: coalesce(startNode(r).uuid, 'doc-' + toString(startNode(r).paperless_id)),
                            end: coalesce(endNode(r).uuid, 'doc-' + toString(endNode(r).paperless_id))}] AS rels
                    """,
                    uuid=node_uuid, pid=_try_int(node_uuid), depth=depth,
                )
                record = await result.single()
                return {"nodes": record["nodes"], "relationships": record["rels"]} if record else {"nodes": [], "relationships": []}
        except Exception as error:
            # Only a missing optional procedure should trigger a different query.
            if getattr(error, "code", "") != "Neo.ClientError.Procedure.ProcedureNotFound":
                raise
            return await self._get_neighbors_no_apoc(node_uuid, depth)

    async def _get_neighbors_no_apoc(self, node_uuid: str, depth: int) -> dict:
        """Fallback neighborhood query without APOC."""
        depth = max(1, min(int(depth), 4))
        async with self.driver.session() as session:
            result = await session.run(
                f"""
                MATCH (start) WHERE start.uuid = $uuid OR start.paperless_id = $pid
                MATCH path = (start)-[*0..{depth}]-(end)
                WITH collect(DISTINCT end) AS nodes
                UNWIND nodes AS a
                OPTIONAL MATCH (a)-[r]->(b)
                WHERE b IN nodes
                WITH nodes, collect(DISTINCT r) AS relationships
                RETURN [n IN nodes | {{labels: labels(n), props: properties(n)}}] AS nodes,
                       [r IN relationships | {{id: elementId(r), type: type(r), props: properties(r),
                        start: coalesce(startNode(r).uuid, 'doc-' + toString(startNode(r).paperless_id)),
                        end: coalesce(endNode(r).uuid, 'doc-' + toString(endNode(r).paperless_id))}}] AS rels
                """,
                uuid=node_uuid, pid=_try_int(node_uuid),
            )
            record = await result.single()
            if not record:
                return {"nodes": [], "relationships": []}
            return {"nodes": record["nodes"], "relationships": record["rels"]}

    async def get_relationship_types(self) -> list[dict]:
        """Count every stored relationship type, with stable ordering for ties."""
        async with self.driver.session() as session:
            result = await session.run("""
                MATCH ()-[r]->()
                RETURN type(r) AS type, count(*) AS count
                ORDER BY count DESC, type ASC
            """)
            return [{"type": row["type"], "count": row["count"]} async for row in result]

    async def get_documents_by_entity_types(self, entity_types: list[str], limit: int = 100) -> list[int]:
        """Get document IDs connected to entities of the given types.
        Returns the most recent documents first (highest paperless_id = newest).
        """
        if not entity_types:
            return []
        async with self.driver.session() as session:
            result = await session.run(
                """
                MATCH (d:Document)-[r]-(e)
                WHERE any(label IN labels(e) WHERE label IN $types)
                WITH d.paperless_id AS pid, count(DISTINCT e) AS entity_count
                ORDER BY pid DESC
                LIMIT $limit
                RETURN pid
                """,
                types=entity_types,
                limit=limit,
            )
            doc_ids = []
            async for record in result:
                pid = record["pid"]
                if pid is not None:
                    doc_ids.append(int(pid))
            return doc_ids

    async def get_recent_docs_per_organization(self, limit_per_org: int = 2) -> list[dict]:
        """For each Organization in the graph, find the most recent documents.
        Returns list of {org_name, doc_id} dicts, most recent doc per org.
        Perfect for 'what are my bills?' queries — ensures every payee is represented."""
        async with self.driver.session() as session:
            result = await session.run(
                """
                MATCH (o:Organization)-[]-(d:Document)
                WITH o.name AS org_name, d.paperless_id AS pid
                ORDER BY pid DESC
                WITH org_name, collect(pid)[0..$limit] AS doc_ids
                UNWIND doc_ids AS did
                RETURN org_name, did AS doc_id
                ORDER BY org_name
                """,
                limit=limit_per_org,
            )
            results = []
            async for record in result:
                results.append({
                    "org_name": record["org_name"],
                    "doc_id": int(record["doc_id"]),
                })
            return results

    async def get_recent_docs_per_organization_filtered(
        self, entity_types: list[str], limit_per_org: int = 2
    ) -> list[dict]:
        """For each Organization connected to entities of the specified types
        OR to Documents with relevant doc_types, find the most recent documents.
        This dual filter ensures orgs whose documents lack entity extraction
        (e.g., Starlink invoices without FinancialItem entities) still get included
        if their documents are typed as financial_invoice, insurance, etc.
        Query-agnostic: works for any entity type combination."""
        if not entity_types:
            return await self.get_recent_docs_per_organization(limit_per_org)

        # Map entity types to relevant document doc_types for fallback matching
        doc_type_map = {
            "FinancialItem": ["financial_invoice", "financial_statement", "tax_document"],
            "InsurancePolicy": ["insurance"],
            "Contract": ["contract", "legal"],
            "MedicalResult": ["medical", "health"],
            "Condition": ["medical", "health"],
            "Product": ["product", "manual", "warranty"],
            "System": ["product", "manual"],
            "DateEvent": [],
            "Event": [],
            "Location": [],
            "Address": ["property_home"],
            "Person": [],
            "Organization": [],
            "DocumentRef": [],
        }
        relevant_doc_types = set()
        for etype in entity_types:
            for dt in doc_type_map.get(etype, []):
                relevant_doc_types.add(dt)

        async with self.driver.session() as session:
            result = await session.run(
                """
                // Strategy 1: Orgs connected to entities of the specified types
                OPTIONAL MATCH (o1:Organization)-[]-(e)
                WHERE any(label IN labels(e) WHERE label IN $types)
                WITH collect(DISTINCT o1) AS entity_orgs

                // Strategy 2: Orgs connected to documents with relevant doc_types
                OPTIONAL MATCH (o2:Organization)-[]-(d2:Document)
                WHERE d2.doc_type IN $doc_types
                WITH entity_orgs, collect(DISTINCT o2) AS doctype_orgs

                // Union both sets
                WITH [o IN entity_orgs + doctype_orgs WHERE o IS NOT NULL] AS all_orgs
                UNWIND all_orgs AS o
                WITH DISTINCT o

                // Get most recent docs for each qualifying org
                MATCH (o)-[]-(d:Document)
                WITH o.name AS org_name, d.paperless_id AS pid
                ORDER BY pid DESC
                WITH org_name, collect(pid)[0..$limit] AS doc_ids
                UNWIND doc_ids AS did
                RETURN org_name, did AS doc_id
                ORDER BY org_name
                """,
                types=entity_types,
                doc_types=list(relevant_doc_types),
                limit=limit_per_org,
            )
            results = []
            async for record in result:
                results.append({
                    "org_name": record["org_name"],
                    "doc_id": int(record["doc_id"]),
                })
            return results

    async def check_health(self) -> dict:
        """Check Neo4j connectivity and return health info."""
        try:
            async with self.driver.session() as session:
                result = await session.run("RETURN 1 AS ok")
                record = await result.single()
                if record and record["ok"] == 1:
                    return {"status": "healthy"}
        except Exception as e:
            return {"status": "unhealthy", "error": str(e)}
        return {"status": "unhealthy", "error": "unexpected"}

    async def get_owner_matches(self) -> tuple[str, Optional[str], list[dict]]:
        """Return (status, owner uuid, every matching Person) for OWNER_NAME and OWNER_ALIASES; see app.graph_fields.owner_matches."""
        if not settings.owner_name.strip():
            return "unset", None, []
        async with self.driver.session() as session:
            result = await session.run(
                f"""
                MATCH (n:Person) RETURN n.uuid AS uuid, n.name AS name, n.aliases AS aliases,
                       {_EVIDENCE_DOC_COUNT} AS evidence_doc_count,
                       {_LINK_COUNT} AS link_count
                """, evidence=EVIDENCE_TYPES)
            persons = [dict(row) async for row in result]
        return owner_matches(settings.owner_name, persons, settings.owner_aliases)

    async def get_node_fields(self, uuids: list[str], owner: Optional[str] = None) -> dict[str, dict]:
        """Derived fields by graph id (uuid or doc-N). Evidence links do not count as links."""
        async with self.driver.session() as session:
            result = await session.run(f"""
                MATCH (n) WHERE n.uuid IN $uuids OR 'doc-' + toString(n.paperless_id) IN $uuids
                RETURN coalesce(n.uuid, 'doc-' + toString(n.paperless_id)) AS uuid,
                       {_EVIDENCE_DOC_COUNT} AS evidence_doc_count,
                       {_LINK_COUNT} AS link_count
                """, uuids=uuids, evidence=EVIDENCE_TYPES)
            return {row["uuid"]: {"evidence_doc_count": row["evidence_doc_count"],
                                  "link_count": row["link_count"],
                                  "is_hub": row["link_count"] > HUB_LINKS,
                                  "is_owner": row["uuid"] == owner}
                    async for row in result}

    async def find_paths(self, a: str, b: str, *, max_len: int, k: int, exclude: Collection[str],
                         allow_inferred: bool, owner: Optional[str], timeout: float) -> dict:
        """Up to k simple paths over semantic links between two entities, at most max_len links each.

        Shorter lengths are searched first, and at most PATH_CANDIDATES paths are checked in all;
        `exhausted` is false when that cap stopped the search. No node in `exclude` is on a path.
        """
        candidates, links, checked = {}, {}, 0
        async with self.driver.session() as session:
            for length in range(1, max_len + 1):
                # Meet in the middle so a four-step search only expands two hops per end.
                # Keep a predicate on each half to prune evidence links during traversal.
                if length == 1:
                    pattern = "(a)-[steps*1]-(b)"
                    legs = ("steps",)
                else:
                    half = length // 2
                    pattern = f"(a)-[first*{half}]-(middle)-[last*{length - half}]-(b) USING JOIN ON middle"
                    legs = ("first", "last")
                step = "NOT type(r) IN $evidence"
                if not allow_inferred:
                    step += f" AND NOT {_INFERRED_ONLY}"
                allowed = " AND ".join(f"all(r IN {leg} WHERE {step})" for leg in legs)
                # Send support once per distinct key, including parallel edges pruned by the filter.
                result = await session.run(Query(f"""
                    MATCH (a {{uuid: $a}}) WHERE NOT a:Document
                    MATCH (b {{uuid: $b}}) WHERE NOT b:Document
                    MATCH p = {pattern}
                    WHERE {allowed}
                      AND all(x IN nodes(p) WHERE NOT x:Document AND x.uuid IS NOT NULL AND NOT x.uuid IN $exclude)
                      AND all(x IN nodes(p) WHERE single(y IN nodes(p) WHERE y = x))
                    WITH p LIMIT $remaining
                    WITH collect(p) AS paths
                    RETURN [p IN paths | {{
                        nodes: [x IN nodes(p) | {{id: x.uuid, label: head(labels(x)),
                                                  name: coalesce(x.name, x.title, x.display_name, '')}}],
                        links: [r IN relationships(p) | startNode(r).uuid + '~' + type(r) + '~' + endNode(r).uuid]
                    }}] AS paths, COLLECT {{
                        UNWIND paths AS path
                        UNWIND relationships(path) AS edge
                        WITH DISTINCT startNode(edge) AS source, endNode(edge) AS target, type(edge) AS kind
                        MATCH (source)-[r]->(target) WHERE type(r) = kind
                        WITH source, target, kind, r ORDER BY elementId(r)
                        RETURN {{source: source.uuid, type: kind, target: target.uuid,
                                props: r {{ .support_records, .source_doc, .source_doc_ids, .inferred, .implied, .weight }}}} AS link
                    }} AS edges
                    """, timeout=timeout), a=a, b=b, evidence=EVIDENCE_TYPES,
                    exclude=list(exclude), remaining=PATH_CANDIDATES - checked)
                row = await result.single()
                checked += len(row["paths"])
                merged = {}
                for edge in row["edges"]:
                    key = f"{edge['source']}~{edge['type']}~{edge['target']}"
                    _collect_link(merged, key, edge, edge["props"])
                for key, (edge, props) in merged.items():
                    records = support_records(props)
                    links[key] = {"source": edge["source"], "type": edge["type"], "target": edge["target"],
                                  "family": classify_relationship(edge["type"])[0], "weight": props.get("weight") or len(records),
                                  **link_support(props, records=records)}
                for path in row["paths"]:
                    candidates[tuple(path["links"])] = path["nodes"]
                if checked >= PATH_CANDIDATES:
                    break

            # A second copy of a path must not take a result slot or hide a stronger combined link.
            found = []
            for keys, nodes in candidates.items():
                inferred = sum(links[key]["support_state"] == "inferred" for key in keys)
                if inferred and not allow_inferred:
                    continue
                weakest = min(links[key]["weight"] for key in keys)
                found.append({"nodes": nodes, "links": list(keys), "length": len(keys),
                              "weakest_weight": weakest, "inferred": inferred})
            found.sort(key=lambda p: (-p["weakest_weight"], p["length"], p["inferred"], p["links"]))
            found = found[:k]
            # With no path, the response still names both ends, so the path view can show them.
            ends = [] if found else [row.data() async for row in await session.run("""
                MATCH (n) WHERE n.uuid IN $ids AND NOT n:Document
                RETURN n.uuid AS id, head(labels(n)) AS label, coalesce(n.name, n.title, n.display_name, '') AS name
                """, ids=[a, b])]
        nodes = {n["id"]: n for path in found for n in path["nodes"]} or {n["id"]: n for n in ends}
        fields = await self.get_node_fields(list(nodes), owner)
        return {
            "paths": [{"nodes": [n["id"] for n in p["nodes"]], "links": p["links"],
                       "length": p["length"], "weakest_weight": p["weakest_weight"], "has_inferred": p["inferred"] > 0}
                      for p in found],
            "exhausted": checked < PATH_CANDIDATES,
            "nodes": {i: {**n, **fields.get(i, {})} for i, n in nodes.items()},
            "links_detail": {key: links[key] for path in found for key in path["links"]},
        }


# The entity's stored source documents, or else the distinct Document nodes linked to it.
_EVIDENCE_DOC_COUNT = """CASE WHEN size(coalesce(n.source_doc_ids, [])) > 0 THEN size(n.source_doc_ids)
    ELSE COUNT { MATCH (n)--(d:Document) RETURN DISTINCT d } END"""

# The same directed key as Focus, including when a second stored edge supplies more evidence.
_LINK_COUNT = """COUNT { MATCH (n)-[r]-(other) WHERE NOT type(r) IN $evidence
    AND (other.uuid IS NOT NULL OR other.paperless_id IS NOT NULL)
    RETURN DISTINCT startNode(r), type(r), endNode(r) }"""

PATH_CANDIDATES = 1000
# Keep inferred-only routes out of the candidate budget. merge_support_properties writes
# sorted IDs and matching sorted JSON records. An extra legacy ID can supply stated support,
# so leave noncanonical records to link_support after merging every copy of the link.
_INFERRED_ONLY = """((coalesce(r.inferred, false) OR coalesce(r.implied, false)) AND
    CASE WHEN size(coalesce(r.support_records, [])) = 0 THEN size(coalesce(r.source_doc_ids, [])) = 0
    ELSE size(coalesce(r.source_doc_ids, [])) = size(r.support_records)
      AND (r.source_doc IS NULL OR r.source_doc IN r.source_doc_ids)
      AND all(i IN range(0, size(r.support_records) - 1) WHERE
          r.support_records[i] CONTAINS '"inferred": true'
          AND NOT r.support_records[i] CONTAINS '"inferred": false'
          AND r.support_records[i] ENDS WITH '"source_doc": ' + toString(r.source_doc_ids[i]) + '}')
    END)"""


def _display(props: dict) -> str:
    """The name a page shows: a record node has only its stored `display_name`."""
    return props.get("name") or props.get("title") or props.get("display_name") or ""


def _sanitize_rel_type(rel_type: str) -> str:
    """Sanitize relationship type for Neo4j: uppercase, underscores, no special chars."""
    import re
    sanitized = rel_type.strip().replace(' ', '_').replace('-', '_')
    sanitized = re.sub(r'[^A-Za-z0-9_]', '', sanitized)
    sanitized = sanitized.upper()
    sanitized = re.sub(r'_+', '_', sanitized).strip('_')
    return sanitized or 'RELATED_TO'


def _graph_node_id(props: dict) -> Optional[str]:
    node_uuid = props.get("uuid")
    if isinstance(node_uuid, str) and node_uuid.strip():
        return node_uuid
    pid = props.get("paperless_id")
    if isinstance(pid, bool) or not isinstance(pid, (str, int)):
        return None
    if str(pid).isdigit() and int(pid) > 0:
        return f"doc-{int(pid)}"
    return None


def _try_int(val: str) -> int:
    try:
        if isinstance(val, str) and val.startswith("doc-"):
            val = val[4:]
        return int(val)
    except (ValueError, TypeError):
        return -1



graph_store = GraphStore()
