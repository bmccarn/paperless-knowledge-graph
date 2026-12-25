"""Conservative human no-merge policy independent of graph UUID generations."""
import json
import re
from collections import defaultdict

NO_MERGE_DECISIONS = frozenset({"split", "never_merge"})


class EntityMergeProhibited(ValueError):
    """A human decision prohibits the requested entity merge."""


def _names(value):
    if not isinstance(value, list):
        value = [value]
    return {
        " ".join(re.sub(r"[^\w]+", " ", str(name).casefold()).split())
        for name in value if isinstance(name, str) and name.strip()
    }


def _document_ids(value):
    if not isinstance(value, (list, tuple, set)):
        value = [value]
    ids = set()
    for item in value:
        if isinstance(item, bool):
            continue
        try:
            ids.add(int(item))
        except (TypeError, ValueError):
            continue
    return ids


def entity_identity(node: dict) -> dict:
    """Capture review identity; names constrain merging, not prove sameness."""
    props = node.get("properties", node)
    labels = node.get("labels") or []
    kind = props.get("entity_type") or (labels[0] if labels else "")
    kind = "DocumentRef" if kind == "Document" else kind
    name = props.get("name")
    if kind == "Address" and not (isinstance(name, str) and name.strip()):
        name = props.get("full_address")  # document-owned addresses have no name
    names = _names(name) | _names(props.get("aliases") or [])
    if kind == "Address":  # a recorded veto must still meet a respelled copy of the address
        from app.entity_policy import address_key
        names |= {address_key(name)} - {""}
    docs = _document_ids(props.get("source_doc_ids") or [])
    for relationship in node.get("relationships") or []:
        docs |= _document_ids((relationship.get("neighbor_props") or {}).get("paperless_id"))
        rel_props = relationship.get("rel_props") or {}
        docs |= _document_ids(rel_props.get("source_doc"))
        docs |= _document_ids(rel_props.get("source_doc_ids") or [])
    from app.entity_policy import trusted_aliases
    reviewed_names = trusted_aliases(props, kind, -1, "")
    return {"uuid": props.get("uuid"), "type": kind, "canonical_name": name or "",
            "reviewed_names": reviewed_names,
            "names": sorted(names), "source_doc_ids": sorted(docs)}


def _snapshot(value):
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except (ValueError, TypeError):
            return {}
    return value if isinstance(value, dict) else {}


def _matches(candidate, node_uuid, snapshot, other_snapshot):
    if candidate.get("uuid") and candidate["uuid"] == node_uuid:
        return True
    if not snapshot or candidate.get("type") != snapshot.get("type"):
        return False
    names = set(candidate.get("names") or [])
    snapshot_names = set(snapshot.get("names") or [])
    if not names & snapshot_names:
        from app.entity_policy import name_key
        kind = candidate.get("type")
        # A user can type an inverted name or a punctuated initial when confirming an alias.
        canonical = snapshot.get("canonical_name")
        if (not canonical or not candidate.get("canonical_name")
                or name_key(candidate["canonical_name"], kind) != name_key(canonical, kind)):
            return False
    # For reviewed same-name entities, a known source can identify the opposite
    # side. An unknown/new source remains ambiguous and cannot authorize merging.
    if snapshot_names & set(other_snapshot.get("names") or []):
        docs = set(candidate.get("source_doc_ids") or [])
        own_docs = set(snapshot.get("source_doc_ids") or [])
        other_docs = set(other_snapshot.get("source_doc_ids") or [])
        if docs & other_docs and not docs & own_docs:
            return False
    return True


def identity_has_unresolved_veto(identity: dict, decisions: list[dict]) -> bool:
    """Whether this identity itself matches an identifiable partial-veto side."""
    for row in decisions:
        if row.get("decision") not in NO_MERGE_DECISIONS or row.get("identity_status") != "unresolved_legacy":
            continue
        left, right = _snapshot(row.get("left_identity")), _snapshot(row.get("right_identity"))
        if left and right:
            continue
        for snapshot, side, other in ((left, "left", right), (right, "right", left)):
            if snapshot and _matches(identity, row.get(f"{side}_uuid"), snapshot, other):
                return True
    return False


def merge_is_prohibited(left: dict, right: dict, decisions: list[dict]) -> bool:
    """Evaluate both orientations of each durable human veto."""
    # Candidate rejection can protect either endpoint. Source isolation must
    # separately ask whether the incoming identity itself is implicated.
    if identity_has_unresolved_veto(left, decisions) or identity_has_unresolved_veto(right, decisions):
        return True
    for row in decisions:
        if row.get("decision") not in NO_MERGE_DECISIONS:
            continue
        a = _snapshot(row.get("left_identity"))
        b = _snapshot(row.get("right_identity"))
        for first, second in ((left, right), (right, left)):
            if _matches(first, row.get("left_uuid"), a, b) and _matches(second, row.get("right_uuid"), b, a):
                return True
    return False


def _readable(snapshot):
    """Whether every field `_matches` reads has the shape entity_identity writes, so that it cannot raise."""
    kind, canonical = snapshot.get("type"), snapshot.get("canonical_name")
    return (isinstance(kind, (str, type(None))) and (not canonical or isinstance(canonical, str))
            and all(isinstance(values, list) and all(isinstance(value, (str, int)) for value in values)
                    for values in (snapshot.get("names"), snapshot.get("source_doc_ids")) if values))


def _match_unreadable(identities, vetoes, sides, unresolved):
    """Match both sides of a row `_matches` may raise on, and raise exactly when comparing every pair would.

    Only a pair with a raising node can raise, and an earlier veto can decide it first, so those pairs get the
    original check. Each one either raises, which ends the scan, or is a pair the report lists.
    """
    matched, raising = (set(), set()), (set(), set())
    for side, arguments in enumerate(sides):
        for at, identity in enumerate(identities):
            try:
                if _matches(identity, *arguments):
                    matched[side].add(at)
            except Exception:
                raising[side].add(at)
    everyone = range(len(identities))
    scans = [(raising[0] | raising[1] if unresolved else raising[0], everyone), (matched[0], raising[1])]
    for firsts, seconds in scans:
        for first in firsts:
            for second in seconds:
                if first != second:
                    merge_is_prohibited(identities[min(first, second)], identities[max(first, second)], vetoes)
    return matched


def prohibited_partners(identities: list[dict], decisions: list[dict]):
    """Yield, for each identity in order, the indexes `merge_is_prohibited` rejects it with (it may include its own).

    Every veto condition reads one identity and one row, so each side of a row is matched once, not once per pair.
    """
    from app.entity_policy import name_key
    vetoes = [row for row in decisions if row.get("decision") in NO_MERGE_DECISIONS]
    index = defaultdict(set)  # finds the identities `_matches` can accept; it still decides each one
    for at, item in enumerate(identities):
        kind = item["type"]
        index["uuid", item["uuid"]].add(at)
        index["key", kind, name_key(item["canonical_name"], kind)].add(at)
        for name in item["names"]:
            index["name", kind, name].add(at)

    def candidates(node_uuid, snapshot, _other):
        kind, canonical = snapshot.get("type"), snapshot.get("canonical_name")
        keys = [("uuid", node_uuid), *(("name", kind, name) for name in snapshot.get("names") or [])]
        if canonical:
            keys.append(("key", kind, name_key(canonical, kind)))
        return [index[key] for key in keys if key in index]

    unresolved, partners = set(), defaultdict(list)
    for row in vetoes:
        a, b = _snapshot(row.get("left_identity")), _snapshot(row.get("right_identity"))
        sides = (row.get("left_uuid"), a, b), (row.get("right_uuid"), b, a)
        partial = row.get("identity_status") == "unresolved_legacy" and not (a and b)
        if _readable(a) and _readable(b):
            matched, found = [set(), set()], [candidates(*side) for side in sides]
            # The side with fewer candidates first: when it matches nothing, the other side cannot form a pair.
            for side in sorted((0, 1), key=lambda side: sum(map(len, found[side]))):
                matched[side] = {at for at in set().union(*found[side]) if _matches(identities[at], *sides[side])}
                if not matched[side] and not partial:
                    break
        else:
            matched = _match_unreadable(identities, vetoes, sides, partial)
        left, right = matched
        if partial:
            unresolved |= (left if a else set()) | (right if b else set())
        for at in left:
            partners[at].append(right)
        for at in right:
            partners[at].append(left)
    everyone = range(len(identities))
    for at in everyone:
        yield everyone if at in unresolved else unresolved.union(*partners.get(at, ()))


def carried_vetoes(keep: dict, remove: dict, decisions: list[dict], *others: dict) -> list[dict]:
    """Carry every affected veto onto the surviving canonical identity."""
    identities = (keep, remove, *others)
    combined = {
        **keep,
        "names": sorted({name for item in identities for name in item.get("names") or []}),
        "source_doc_ids": sorted({doc for item in identities for doc in item.get("source_doc_ids") or []}),
    }
    carried = []
    for row in decisions:
        if row.get("decision") not in NO_MERGE_DECISIONS:
            continue
        result = dict(row)
        snapshots = {side: _snapshot(row.get(f"{side}_identity")) for side in ("left", "right")}
        changed = False
        for side, other in (("left", "right"), ("right", "left")):
            if any(_matches(candidate, row.get(f"{side}_uuid"), snapshots[side], snapshots[other]) for candidate in identities):
                result[f"{side}_uuid"] = keep["uuid"]
                result[f"{side}_identity"] = {
                    **combined,
                    "names": sorted(set(combined["names"]) | set(snapshots[side].get("names") or [])),
                    "source_doc_ids": sorted(set(combined["source_doc_ids"]) | set(snapshots[side].get("source_doc_ids") or [])),
                }
                changed = True
        if changed:
            if result["left_uuid"] == result["right_uuid"]:
                raise EntityMergeProhibited("Human no-merge decision has ambiguous entity identities")
            carried.append(result)
    return carried


def alias_revocations(node: dict) -> list[dict]:
    """Stable negative authority with the same name lineage as positive replay.

    Independent of graph UUID, source revision and resolution-policy generation.
    Records are appended to the durable review ledger, never replacing reviews.
    """
    from app.entity_policy import alias_records, digest, name_key
    props = node.get("properties", node)
    revoked = [record for record in alias_records(props) if record.get("status") in {"quarantined", "revoked", "untrusted"}]
    if not revoked:
        return []  # most nodes have none; building their identity first made each resolve scan the whole label
    identity = entity_identity(node)
    records = []
    for record in revoked:
        kind, alias = record.get("type"), record.get("alias")
        canonical = record.get("canonical_name") or identity["canonical_name"]
        if not isinstance(alias, str) or not alias.strip() or kind != identity["type"] or not canonical:
            continue
        hints = sorted(set(props.get("identity_hints") or []))
        key = digest(json.dumps([kind, name_key(canonical, kind), name_key(alias, kind), hints]))
        records.append({"left_uuid": "alias-lineage-" + key, "right_uuid": "alias-revocation-" + key,
            "decision": "alias_revoked", "identity_status": "active", "provenance": "alias_quarantine",
            "review_id": key, "review_method": "alias_quarantine",
            "left_identity": {**identity, "canonical_name": canonical,
                              "identity_hints": hints},
            "right_identity": {"type": kind, "canonical_name": alias},
            "note": "Durable alias revocation; historical positive reviews retained"})
    return records


def reviewed_names(decisions: list[dict], kind: str) -> dict[str, set[str]]:
    """Combine only the names explicitly approved in the same review, even after a rebuild."""
    from app.entity_policy import EXPLICIT_REVIEW_METHOD, name_key
    groups = {}
    for row in decisions:
        if (row.get("decision") not in {"merged", "alias_confirmed"} or row.get("provenance") != "human_review"
                or row.get("identity_status") != "active" or not row.get("review_id")
                or row.get("review_method") != EXPLICIT_REVIEW_METHOD):
            continue
        pair = [_snapshot(row.get(side)) for side in ("left_identity", "right_identity")]
        if any(item.get("type") != kind or not item.get("canonical_name") for item in pair):
            continue
        names = {name_key(value, kind) for item in pair
                 for value in [item["canonical_name"], *(item.get("reviewed_names") or [])]}
        if "" not in names:
            groups.setdefault(row["review_id"], set()).update(names)
    return groups


def alias_replay_prohibited(canonical: dict, alias: str, kind: str, decisions: list[dict]) -> bool:
    """Negative pair authority follows explicitly reviewed lineage, not UUIDs."""
    from app.entity_policy import name_key
    canonical_key, alias_key = name_key(canonical.get("name", ""), kind), name_key(alias, kind)
    for row in decisions:
        if row.get("decision") != "alias_revoked" and not (
                row.get("decision") == "alias_removed" and row.get("identity_status") in {"active", "pending"}):
            continue
        left, right = _snapshot(row.get("left_identity")), _snapshot(row.get("right_identity"))
        if row.get("decision") == "alias_removed" and "change" in left:
            left, right = right, left
        if left.get("type") != kind or right.get("type") != kind:
            continue
        hints, current_hints = left.get("identity_hints") or [], canonical.get("identity_hints") or []
        if hints and current_hints and not set(hints) & set(current_hints):
            continue
        revoked = name_key(right.get("canonical_name", ""), kind)
        if revoked not in {alias_key, canonical_key}:
            continue
        lineage = {name_key(left.get("canonical_name", ""), kind)}
        # Follow positive canonical lineage, but do not traverse the revoked
        # alias itself: that would turn a pair veto into a global name ban.
        groups = reviewed_names(decisions, kind).values()
        size = 0
        while size < len(lineage):
            size = len(lineage)
            for group in groups:
                if (group - {revoked}) & lineage:
                    lineage |= group - {revoked}
        if (alias_key == revoked and canonical_key in lineage) or (canonical_key == revoked and alias_key in lineage):
            return True
    return False
