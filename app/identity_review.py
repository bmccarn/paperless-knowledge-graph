"""Selections for human review. Similar spelling and shared evidence never authorize a match."""
import hashlib
import json
from collections import defaultdict

from rapidfuzz import fuzz

from app.entity_decisions import (EntityMergeProhibited, alias_replay_prohibited, alias_revocations,
                                  carried_vetoes, entity_identity, identity_has_unresolved_veto, merge_is_prohibited)
from app.entity_policy import (ENTITY_TYPES, TERMINAL_DECISIONS, EXPLICIT_REVIEW_METHOD, alias_is_quarantined,
                               alias_records, display_name, human_alias_record, name_key, trusted_aliases)
from app.graph_fields import EVIDENCE_TYPES, link_support
from app.relationship_support import merge_support_properties, support_records


MAX_SELECTION = 200


def can_review(labels: list[str], props: dict) -> bool:
    return (len(labels) == 1 and labels[0] in ENTITY_TYPES and labels[0] != "Document"
            and "paperless_id" not in props and props.get("entity_type", labels[0]) == labels[0]
            and isinstance(props.get("uuid"), str) and bool(props["uuid"])
            and isinstance(props.get("name"), str) and bool(props["name"].strip()))


def fingerprint(primary_uuid: str, image: dict) -> str:
    """Bind a confirmation to the selected survivor, exact nodes and every incident edge."""
    return hashlib.sha256(json.dumps([primary_uuid, image], sort_keys=True).encode()).hexdigest()


def aliases(props: dict) -> list[str]:
    values = props.get("aliases") or []
    return [value for value in (values if isinstance(values, list) else [values])
            if isinstance(value, str) and value.strip()]


def alias_fields(props: dict) -> dict:
    # Preserve absent fields as null. Undo must restore the original merge image exactly.
    return {key: props.get(key) for key in ("aliases", "alias_records")}


def alias_version(props: dict) -> str:
    return fingerprint(props["uuid"], {**alias_fields(props), "name": props["name"],
                                        "identity_hints": props.get("identity_hints"),
                                        "resolution_status": props.get("resolution_status")})


def alias_events(uid: str, decisions: list[dict]):
    for row in decisions:
        if (row.get("decision") not in {"alias_confirmed", "alias_removed"}
                or row.get("provenance") != "human_review" or not row.get("review_id")
                or row.get("review_method") != EXPLICIT_REVIEW_METHOD):
            continue
        for side in ("left_identity", "right_identity"):
            detail = row.get(side) or {}
            if detail.get("change", {}).get("target") == uid:
                yield row, detail


def latest_alias_event(uid: str, decisions: list[dict]):
    events = (item for item in alias_events(uid, decisions) if item[0]["identity_status"] in {"active", "pending"})
    return max(events, key=lambda item: str(item[0]["created_at"]), default=None)


def alias_details(node: dict, decisions: list[dict]) -> dict:
    props, kind = node["properties"], node["labels"][0]
    version = alias_version(props)
    reviewed = {name_key(name, kind) for name in trusted_aliases(props, kind, -1, "")}
    groups = defaultdict(list)
    for value in dict.fromkeys(aliases(props)):
        groups[name_key(value, kind)].append(value)
    entries = []
    for key, values in groups.items():
        if alias_is_quarantined(props, values[0], kind) or alias_replay_prohibited(props, values[0], kind, decisions):
            status = "blocked"
        elif key == name_key(props["name"], kind):
            status = "spelling"
        else:
            status = "confirmed" if key in reviewed else "unverified"
        entries.append({"name": values[0], "forms": values[1:], "status": status})
    latest = latest_alias_event(props["uuid"], decisions)
    history = [{"review_id": row["review_id"], "alias": detail["canonical_name"], "action": row["decision"],
                "created_at": row.get("created_at"), "status": row["identity_status"],
                "can_undo": bool(latest and latest[0] is row and detail["change"]["after"] == version)}
               for row, detail in alias_events(props["uuid"], decisions)]
    history.sort(key=lambda item: str(item["created_at"]), reverse=True)
    return {"version": version, "aliases": entries, "alias_history": history}


def alias_change(node: dict, decisions: list[dict], alias: str, action: str, review_id: str,
                 candidates: list[dict]) -> tuple[dict, dict]:
    """Return the exact graph edit and an undo receipt. Never promote other legacy aliases."""
    props, kind = node["properties"], node["labels"][0]
    alias = display_name(alias)
    key = name_key(alias, kind)
    if not key or not any(c.isalnum() for c in key) or key == name_key(props["name"], kind):
        raise ValueError("Enter an alternate name that differs from the primary name.")
    if (props.get("resolution_status") in {"quarantined", "isolated"}
            or alias_is_quarantined(props, alias, kind) or alias_replay_prohibited(props, alias, kind, decisions)):
        raise EntityMergeProhibited("This alias is blocked. Undo its removal or review the previous decision.")
    existing = aliases(props)
    records = list(props.get("alias_records") or [])
    if action == "confirm":
        identity = entity_identity(node)
        other = entity_identity({"name": alias, "entity_type": kind})
        if merge_is_prohibited(identity, other, decisions):
            raise EntityMergeProhibited("A previous decision keeps these identities separate.")
        if any(row["uuid"] != props["uuid"] and isinstance(row.get("name"), str)
               and any(name_key(value, kind) == key for value in [row["name"], *trusted_aliases(row, kind, -1, "")])
               for row in candidates):
            raise EntityMergeProhibited("Another record has this name. Review the records together under Find duplicates.")
        if any(key == name_key(value, kind) for value in trusted_aliases(props, kind, -1, "")):
            raise ValueError("This alias is already confirmed.")
        if alias not in existing:
            existing.append(alias)
        record = human_alias_record(props["name"], alias, kind, review_id, review_method=EXPLICIT_REVIEW_METHOD)
        records.append(json.dumps(record, sort_keys=True))
    elif action == "remove":
        if not any(key == name_key(value, kind) for value in existing):
            raise ValueError("This alias is no longer present.")
        existing = [value for value in existing if name_key(value, kind) != key]
        records = [raw for raw in records if not any(record.get("type") == kind
                   and name_key(record.get("alias") or "", kind) == key
                   for record in alias_records({"alias_records": [raw]}))]
    else:
        raise ValueError("Unknown alias action.")
    updates = {"aliases": existing, "alias_records": records}
    detail = {"type": kind, "canonical_name": alias,
              "change": {"target": props["uuid"], "before": alias_fields(props),
                         "after": alias_version({**props, **updates})}}
    return updates, detail


def subjects(image: dict, ids: list[str]) -> dict:
    """Only named entities qualify. A display name, document id or partial UUID cannot identify one."""
    if not 1 <= len(ids) <= MAX_SELECTION or len(set(ids)) != len(ids) or not all(ids):
        raise ValueError(f"Choose between 1 and {MAX_SELECTION} distinct records.")
    rows = image["nodes"]
    if len(rows) != len(ids) or {row["props"]["uuid"] for row in rows} != set(ids):
        raise ValueError("A record is missing or its ID is ambiguous. Check the selection again.")
    nodes = {}
    for row in rows:
        props, labels = row["props"], row["labels"]
        if not can_review(labels, props):
            raise ValueError("Choose a named entity. Documents and unnamed records cannot be merged.")
        nodes[props["uuid"]] = {"labels": labels, "properties": props, "relationships": []}
    if len({n["labels"][0] for n in nodes.values()}) != 1:
        raise ValueError("Choose records of the same type.")
    for edge in image["edges"]:
        for side, other in (("start", "end"), ("end", "start")):
            uid = edge[side].get("uuid")
            if uid in nodes:
                nodes[uid]["relationships"].append({"rel_props": edge["props"], "neighbor_props": edge[other]})
    return {uid: nodes[uid] for uid in ids}


def review_selection(nodes: dict, decisions: list[dict]) -> tuple[list[dict], list[dict]]:
    """Check the entire group, including vetoes between two records that would both disappear."""
    if len(nodes) < 2:
        raise ValueError("Choose at least two records.")
    identities = [entity_identity(node) for node in nodes.values()]
    for identity, node in zip(identities, nodes.values()):
        if not node["properties"].get("identity_hints"):
            identity["unqualified"] = True
    kind = identities[0]["type"]
    decisions = decisions + [row for node in nodes.values() for row in alias_revocations(node)]
    for identity in identities:
        if identity_has_unresolved_veto(identity, decisions):
            raise EntityMergeProhibited("A previous decision needs review before these records can be merged.")
    revoked = any(row.get("decision") in ("alias_revoked", "alias_removed") for row in decisions)
    names = {name for identity in identities for name in [identity["canonical_name"], *identity["reviewed_names"]]}
    for node in nodes.values():
        props = node["properties"]
        if props.get("resolution_status") in {"quarantined", "isolated"}:
            raise EntityMergeProhibited("An isolated or quarantined record needs review before merging.")
        if revoked and any(alias_replay_prohibited(props, name, kind, decisions) for name in names):
            raise EntityMergeProhibited("A blocked alias is part of this selection.")
    carried = carried_vetoes(identities[0], identities[1], decisions, *identities[2:])
    return identities, carried


def preview(image: dict, nodes: dict, flags: list[str], conflicts: dict[str, set[str]]) -> dict:
    """Group the same directed endpoints and relationship types as the writer, preserving source support."""
    primary = next(iter(nodes))
    kind = nodes[primary]["labels"][0]
    docs = {uid: set(entity_identity(node)["source_doc_ids"]) for uid, node in nodes.items()}
    grouped = defaultdict(list)
    for edge in image["edges"]:
        ids = [edge[side].get("uuid") for side in ("start", "end")]
        for uid in set(ids) & nodes.keys():
            docs[uid].update(support_records(edge["props"]))
        if None in ids or edge["type"] in EVIDENCE_TYPES:
            continue
        start, end = (primary if uid in nodes else uid for uid in ids)
        grouped[start, edge["type"], end].append((ids, edge["props"]))
    links = []
    for (start, rel, end), edges in grouped.items():
        neighbor = end if start == primary else start
        combined = merge_support_properties(*(props for _, props in edges))
        members = sorted({uid for ids, _ in edges for uid in ids if uid in nodes})
        links.append({"type": rel, "direction": "self" if start == end else "out" if start == primary else "in",
                      "neighbor": neighbor, "members": members,
                      "documents": sorted(support_records(combined)), **link_support(combined)})
    return {"version": fingerprint(primary, image), "primary_uuid": primary, "label": kind, "risk_flags": flags,
            "records": [{"uuid": uid, "name": node["properties"]["name"], "documents": sorted(docs[uid]),
                         "conflicts": sorted(conflicts[uid]),
                         "aliases": aliases(node["properties"]),
                         "reviewed": sorted(set(trusted_aliases(node["properties"], kind, -1, "")))}
                        for uid, node in nodes.items()],
            "links": sorted(links, key=lambda link: (link["type"], link["direction"], link["neighbor"])),
            "documents": {str(doc): {"title": None} for doc in sorted(set().union(*docs.values()))}}


def _related_name(first: str, second: str, shared: int, kind: str) -> tuple[int, str]:
    if first == second:
        return 100, "Same name"
    a, b = first.split(), second.split()
    if kind == "Person" and min(len(a), len(b)) >= 2:
        if a[0] == b[0] and a[-1] == b[-1]:
            if len(a) == 2 or len(b) == 2:
                return 94, "Same first and last name"
            if len(a) == len(b) and all(x == y or (min(len(x), len(y)) == 1 and x[0] == y[0])
                                        for x, y in zip(a, b)):
                return 96, "Matching middle initial"
            return 0, ""
        if shared and a[0] == b[0]:
            return 78, "Same first name and shared document"
    score = fuzz.token_sort_ratio(first, second)
    return (round(score), "Similar spelling") if score >= 82 else (0, "")


def hides_pair(row: dict) -> bool:
    """An undone group can be reviewed again. Explicit decisions to keep records apart still apply."""
    return row.get("decision") in TERMINAL_DECISIONS and not (
        row["decision"] == "merged" and row.get("identity_status") == "reverted")


def suggestions(subject: dict, rows: list[dict], decisions: list[dict]) -> list[dict]:
    """Compare a single record with its own type. No archive-wide pair scan or arbitrary first page."""
    identity = entity_identity(subject)
    uid, kind = identity["uuid"], identity["type"]
    target = name_key(identity["canonical_name"], kind)
    keys = {name_key(alias, kind) for alias in aliases(subject["properties"])}
    confirmed = {name_key(alias, kind) for alias in identity["reviewed_names"]}
    docs = set(identity["source_doc_ids"])
    skipped = {value for row in decisions if hides_pair(row)
               and uid in (row["left_uuid"], row["right_uuid"]) for value in (row["left_uuid"], row["right_uuid"])}
    matches = []
    for row in rows:
        if (row["uuid"] == uid or row["uuid"] in skipped or row.get("status") in {"quarantined", "isolated"}
                or not isinstance(row.get("name"), str) or not row["name"].strip()):
            continue
        candidate = name_key(row["name"], kind)
        sources = {value for value in row["docs"] if type(value) is int}
        shared = sorted(sources & docs)
        score, reason = _related_name(target, candidate, len(shared), kind)
        if score < 98 and candidate in confirmed:
            score, reason = 98, "Confirmed alternate name"
        elif score < 76 and (candidate in keys or target in {name_key(alias, kind) for alias in aliases(row)}):
            score, reason = 76, "Unverified alternate name"
        if score and not alias_replay_prohibited(subject["properties"], row["name"], kind, decisions):
            other = entity_identity({**row, "entity_type": kind, "source_doc_ids": sorted(sources)})
            if merge_is_prohibited(identity, other, decisions):
                continue
            matches.append({"uuid": row["uuid"], "name": row["name"], "documents": len(sources),
                            "shared": shared, "reason": reason, "score": score})
    matches.sort(key=lambda row: (-row["score"], -len(row["shared"]), -row["documents"],
                                  display_name(row["name"]).casefold(), row["uuid"]))
    return matches
