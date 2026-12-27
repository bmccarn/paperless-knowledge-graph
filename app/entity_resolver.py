"""Conservative identity resolution: proof selects; similarity only suggests."""
import asyncio
import logging
import re
import uuid
from collections import defaultdict

from app.config import settings
from app.embeddings import embeddings_store, entity_embedding_text
from app.graph import MergeDrift, graph_store, selection_flags
from app.identity_review import (alias_change, alias_details, alias_fields, alias_version, fingerprint, latest_alias_event, preview,
                                 review_selection, subjects, suggestions)
from app.name_support import supported_names
from app.entity_decisions import (EntityMergeProhibited, NO_MERGE_DECISIONS,
                                  carried_vetoes, entity_identity, merge_is_prohibited, identity_has_unresolved_veto,
                                  indexable, prohibited_partners, alias_revocations, alias_replay_prohibited, reviewed_names)
from app.entity_policy import (ENTITY_TYPES, RESOLUTION_POLICY, EXPLICIT_REVIEW_METHOD, display_name, name_key,
    AUTO_MERGE_REVIEW_METHOD, AUTO_MERGE_LABELS, TERMINAL_DECISIONS, auto_merge_blocker, auto_merge_key, auto_merge_survivor,
    context_bound_name, trusted_aliases, source_alias_record, alias_is_quarantined, initialism_expansions,
    has_local_alias_definition, verified_coreference, valid_identity_receipt, digest)

logger = logging.getLogger(__name__)

# The legal forms name_key writes in short, and the one it only strips of punctuation: a key word that may not be in the raw name.
LEGAL_FORMS = frozenset({"inc", "corp", "ltd", "llc", "llp", "plc"})

# Checking every veto first costs more than the few pairs of a small group: with 10,000 vetoes, up to 120 ms more at 2 nodes, 72 ms at 12.
INDEX_FROM_NODES = 12


class AutoMergeBlocked(ValueError):
    """Fresh reads under the lock no longer pass the automatic merge gate."""


def _every_pair(nodes: list[dict], kind: str, decisions: list[dict]) -> list[dict]:
    """The review report by comparing every pair: slow, but defined for whatever the stores hold."""
    pairs = []
    for index, left in enumerate(nodes):
        for right in nodes[index+1:]:
            prohibited = merge_is_prohibited(entity_identity(left), entity_identity(right), decisions)
            if prohibited or name_key(left.get("name", ""), kind) == name_key(right.get("name", ""), kind):
                pairs.append({"a": left["uuid"], "b": right["uuid"],
                    "reason": "human no-merge decision" if prohibited else "human identity review required"})
    return pairs


def _review_pairs(nodes: list[dict], kind: str, decisions: list[dict]) -> list[dict]:
    """Every pair of nodes that shares a name key or that a veto prohibits, in node order."""
    # shortcut: the report lists every pair, so one name on 2,000 nodes is 2M rows; cap or page it if archives reach that
    if len(nodes) < INDEX_FROM_NODES:
        return _every_pair(nodes, kind, decisions)
    try:
        identities = [entity_identity(node) for node in nodes]
        keys = [name_key(identity["canonical_name"], kind) for identity in identities]
        use_index = (all("properties" not in node and node.get("entity_type") == kind for node in nodes)
                     and indexable(identities, keys, decisions))
    except Exception:  # comparing every pair raises the same error, unless no comparison reaches it
        use_index = False
    if not use_index:
        return _every_pair(nodes, kind, decisions)
    same_key = defaultdict(list)
    for index, key in enumerate(keys):
        same_key[key].append(index)
    pairs = []
    for index, prohibited in enumerate(prohibited_partners(identities, keys, decisions)):
        for other in sorted(at for at in {*prohibited, *same_key[keys[index]]} if at > index):
            pairs.append({"a": nodes[index]["uuid"], "b": nodes[other]["uuid"],
                "reason": "human no-merge decision" if other in prohibited else "human identity review required"})
    return pairs


class EntityResolver:
    def __init__(self):
        self._mutation_lock = asyncio.Lock()

    async def _ensure_embedding(self, props: dict, *, verify: bool = False, prune: bool = False) -> str:
        """Fill a missing row. A stored name is indexed only when a remaining document supports it (verify).

        With prune, an existing row whose indexed spelling no remaining document quotes is deleted first.
        Ingestion indexes the spelling a document quotes, which can differ from the stored name."""
        if not isinstance(props.get("name"), str) or not props["name"].strip():
            return props["uuid"]  # nameless record nodes have no entity vector
        if prune:
            indexed = await embeddings_store.get_entity_embedding_name(props["uuid"])
            if indexed and not await supported_names(graph_store.driver, {props["uuid"]: indexed}):
                await embeddings_store.delete_entity_embeddings([props["uuid"]])
        if verify and not await supported_names(graph_store.driver, {props["uuid"]: props["name"]}):
            return props["uuid"]
        # No description: it may come from a document that was purged since. Ingestion writes the full row.
        await embeddings_store.store_entity_embedding(
            props["uuid"], props["name"], props["entity_type"], only_missing=True)
        return props["uuid"]

    async def record_decision(self, left_uuid: str, right_uuid: str, decision: str, note: str = "",
                              *, review_method: str | None = None) -> dict:
        """Record an explicitly admitted review; no caller origin is inferred."""
        if review_method != EXPLICIT_REVIEW_METHOD:
            raise ValueError("Explicit review origin is required")
        if decision not in {"split", "never_merge", "ignore"}:
            raise ValueError("Unsupported human entity decision")
        if left_uuid == right_uuid:
            raise ValueError("An entity decision requires two different entities")
        async with self._mutation_lock:
            left = await graph_store.get_node(left_uuid)
            right = await graph_store.get_node(right_uuid)
            if not left or not right:
                raise ValueError("Entity pair not found")
            return await embeddings_store.add_entity_review_decision(
                left_uuid, right_uuid, decision, note,
                left_identity=entity_identity(left), right_identity=entity_identity(right),
                provenance="human_review", identity_status="active",
                review_method=review_method, review_id=str(uuid.uuid4()),
            )

    async def _review_decisions(self) -> list[dict]:
        decisions = await embeddings_store.get_entity_review_decisions()
        for row in decisions:
            if row.get("decision") not in NO_MERGE_DECISIONS:
                continue
            for side in ("left", "right"):
                if not row.get(f"{side}_identity"):
                    node = await graph_store.get_node(row[f"{side}_uuid"])
                    if node:
                        row[f"{side}_identity"] = entity_identity(node)
            if not row.get("left_identity") or not row.get("right_identity"):
                row["identity_status"] = "unresolved_legacy"
        return decisions

    async def hydrate_review_identities(self) -> dict:
        """Persist legacy veto identities before reindex can remove their nodes."""
        report = {"hydrated": 0, "unresolved": []}
        async with self._mutation_lock:
            for row in await embeddings_store.get_entity_review_decisions():
                if row.get("decision") not in NO_MERGE_DECISIONS:
                    continue
                changed = False
                missing = []
                for side in ("left", "right"):
                    if row.get(f"{side}_identity"):
                        continue
                    node = await graph_store.get_node(row[f"{side}_uuid"])
                    if node:
                        row[f"{side}_identity"] = entity_identity(node)
                        changed = True
                    else:
                        missing.append(row[f"{side}_uuid"])
                status = "unresolved_legacy" if missing else "active"
                if missing:
                    # Keep every surviving anchor of a partial legacy veto. A
                    # snapshot is useful history, not permission to delete it.
                    for side in ("left", "right"):
                        if row[f"{side}_uuid"] not in missing:
                            await graph_store.protect_review_anchor(row[f"{side}_uuid"])
                if changed or row.get("identity_status") != status:
                    await embeddings_store.hydrate_entity_review_identities(row, status)
                if changed:
                    report["hydrated"] += 1
                if missing:
                    report["unresolved"].append({"left_uuid": row["left_uuid"], "right_uuid": row["right_uuid"], "missing_uuid": missing})
        if report["unresolved"]:
            logger.warning("%s legacy no-merge decisions have missing identities; reindex persistence cannot be fully recovered", len(report["unresolved"]))
        return report

    async def _candidate_allowed(self, incoming: dict, candidate: dict, decisions: list[dict]) -> bool:
        # Candidate lists come from fresh graph reads. Full neighborhoods are
        # needed only to distinguish the source context of a human veto.
        if not any(row.get("decision") in NO_MERGE_DECISIONS for row in decisions):
            return True
        node = await graph_store.get_node(candidate["uuid"])
        return bool(node) and not merge_is_prohibited(incoming, entity_identity(node), decisions)

    async def _auto_merge_gate(self, left_uuid: str, right_uuid: str, decisions: list[dict]) -> tuple[str, str, str]:
        """Every automatic merge rule except the agent and the cap, on fresh reads.

        Returns (blocker, primary_uuid, duplicate_uuid); "" means eligible. The caller holds the lock.
        """
        nodes = {left_uuid: await graph_store.get_node(left_uuid), right_uuid: await graph_store.get_node(right_uuid)}
        if not all(nodes.values()) or left_uuid == right_uuid:
            return "missing", left_uuid, right_uuid
        left, right = nodes[left_uuid], nodes[right_uuid]
        label = (left.get("labels") or [""])[0]
        if label not in AUTO_MERGE_LABELS:
            return "label", left_uuid, right_uuid
        key = auto_merge_key(left["properties"], label)
        # shortcut: reads the whole label per pair; batch the count if labels reach tens of thousands of nodes.
        count = sum(1 for node in await graph_store.get_entities_by_type(label) if auto_merge_key(node, label) == key)
        primary, duplicate = auto_merge_survivor({**left["properties"], "uuid": left_uuid},
                                                 {**right["properties"], "uuid": right_uuid})
        primary_uuid, duplicate_uuid = primary["uuid"], duplicate["uuid"]
        blocker = auto_merge_blocker(left, right, label, count)
        if blocker:
            return blocker, primary_uuid, duplicate_uuid
        if any({row.get("left_uuid"), row.get("right_uuid")} == {left_uuid, right_uuid}
               and (row.get("decision") in TERMINAL_DECISIONS
                    or (row.get("provenance") or "legacy_unknown") == "legacy_unknown")
               for row in decisions):
            return "decision_row", primary_uuid, duplicate_uuid
        keep, remove = entity_identity(nodes[primary_uuid]), entity_identity(nodes[duplicate_uuid])
        decisions = decisions + alias_revocations(left) + alias_revocations(right)
        if (alias_replay_prohibited(nodes[primary_uuid]["properties"], remove["canonical_name"], keep["type"], decisions)
                or merge_is_prohibited(keep, remove, decisions)):
            return "prohibited", primary_uuid, duplicate_uuid
        return "", primary_uuid, duplicate_uuid

    async def auto_merge_check(self, left_uuid: str, right_uuid: str) -> dict:
        """Read-only gate for the steward; merge_entities checks it again before merging."""
        async with self._mutation_lock:
            blocker, primary_uuid, duplicate_uuid = await self._auto_merge_gate(
                left_uuid, right_uuid, await self._review_decisions())
        return {"blocker": blocker, "primary_uuid": primary_uuid, "duplicate_uuid": duplicate_uuid}

    async def identity_review(self, node_uuid: str) -> dict:
        image = await graph_store.review_image([node_uuid])
        node = subjects(image, [node_uuid])[node_uuid]
        kind = node["labels"][0]
        decisions = await self._review_decisions()
        candidates = await graph_store.review_candidates(kind)
        return {"uuid": node_uuid, "label": kind, "name": node["properties"]["name"],
                "matches": suggestions(node, candidates, decisions), **alias_details(node, decisions)}

    async def edit_alias(self, node_uuid: str, version: str, action: str, alias: str, undo_id: str,
                         *, review_method: str) -> dict:
        if review_method != EXPLICIT_REVIEW_METHOD:
            raise ValueError("Explicit review origin is required for aliases.")
        async with self._mutation_lock:
            image = await graph_store.review_image([node_uuid])
            node = subjects(image, [node_uuid])[node_uuid]
            kind, props = node["labels"][0], node["properties"]
            if alias_version(props) != version:
                raise MergeDrift("This record changed. Reload its aliases before editing.")
            decisions = await self._review_decisions()
            if action == "undo":
                event = latest_alias_event(node_uuid, decisions)
                if not event or event[0]["review_id"] != undo_id:
                    raise MergeDrift("Undo the latest alias change first.")
                row, detail = event
                change = detail["change"]
                if change["after"] != version:
                    raise MergeDrift("The aliases changed. Undo the latest change first.")
                if row["decision"] == "alias_removed":
                    # Restore a search-only spelling without claiming another record's name.
                    others = [item for item in decisions if item is not row]
                    previous = trusted_aliases({**props, **change["before"]}, kind, -1, "")
                    trusted = any(name_key(value, kind) == name_key(detail["canonical_name"], kind) for value in previous)
                    candidates = await graph_store.review_candidates(kind, for_alias=True) if trusted else []
                    alias_change(node, others, detail["canonical_name"], "confirm", undo_id, candidates)
                await graph_store.replace_aliases(node_uuid, kind, version, change["before"])
                try:
                    await embeddings_store.set_entity_review_decision_status(
                        row["left_uuid"], row["right_uuid"], row["decision"], "reverted")
                except Exception:
                    # The ledger still authorizes the old state. Restore it only if the graph has not moved on.
                    await graph_store.replace_aliases(node_uuid, kind, alias_version({**props, **change["before"]}),
                                                      alias_fields(props))
                    raise
                return {"review_id": undo_id, "status": "reverted"}
            review_id = str(uuid.uuid4())
            candidates = await graph_store.review_candidates(kind, for_alias=True) if action == "confirm" else []
            updates, detail = alias_change(node, decisions, alias, action, review_id, candidates)
            decision = "alias_confirmed" if action == "confirm" else "alias_removed"
            other_uuid = f"alias-{review_id}"
            await embeddings_store.add_entity_review_decision(
                node_uuid, other_uuid, decision, left_identity=entity_identity(node), right_identity=detail,
                provenance="human_review", identity_status="pending", review_id=review_id, review_method=review_method)
            try:
                await graph_store.replace_aliases(node_uuid, kind, version, updates)
            except MergeDrift:
                await embeddings_store.set_entity_review_decision_status(node_uuid, other_uuid, decision, "reverted")
                raise
            try:
                await embeddings_store.set_entity_review_decision_status(node_uuid, other_uuid, decision, "active")
            except Exception:
                await graph_store.replace_aliases(node_uuid, kind, detail["change"]["after"], detail["change"]["before"])
                await embeddings_store.set_entity_review_decision_status(node_uuid, other_uuid, decision, "reverted")
                raise
            return {"review_id": review_id, "status": "active"}

    async def preview_merge(self, ids: list[str]) -> dict:
        image = await graph_store.review_image(ids)
        nodes = subjects(image, ids)
        review_selection(nodes, await self._review_decisions())
        result = preview(image, nodes, *selection_flags(image, ids[0]))
        names, documents = await graph_store.review_names(image, [int(doc) for doc in result["documents"]])
        for link in result["links"]:
            link["name"] = names.get(link["neighbor"])
        result["documents"].update(documents)
        return result

    async def merge_entities(self, primary_uuid: str, duplicate_uuid: str,
                             *, review_method: str | None = None, note: str = "",
                             additional_uuids: tuple[str, ...] = (), expected_version: str | None = None) -> dict:
        """Merge only with explicit review origin, after durably carrying vetoes.

        The steward's automatic origin also needs the setting "on" and the full
        automatic gate on fresh reads; it records `auto_merged` and no human alias.
        """
        automatic = review_method == AUTO_MERGE_REVIEW_METHOD
        if automatic and settings.entity_steward_auto_merge != "on":
            raise ValueError("Automatic entity merge is not enabled")
        if review_method != EXPLICIT_REVIEW_METHOD and not automatic:
            raise ValueError("Explicit review origin is required for entity merge")
        if primary_uuid == duplicate_uuid:
            raise ValueError("An entity merge requires two different entities")
        if (additional_uuids and not expected_version) or (automatic and (expected_version or additional_uuids)):
            raise ValueError("Group merges require explicit review of a preview.")
        async with self._mutation_lock:
            options = {}
            if expected_version:
                ids = [primary_uuid, duplicate_uuid, *additional_uuids]
                image = await graph_store.review_image(ids)
                if expected_version != fingerprint(primary_uuid, image):
                    raise MergeDrift("Records changed. Review a fresh preview before merging.")
                nodes = subjects(image, ids)
                primary, duplicate = nodes[primary_uuid], nodes[duplicate_uuid]
                options = {"expected_version": expected_version, "additional_uuids": additional_uuids}
            else:
                primary = await graph_store.get_node(primary_uuid)
                duplicate = await graph_store.get_node(duplicate_uuid)
            if not primary or not duplicate:
                raise ValueError("Entity pair not found")
            keep = entity_identity(primary)
            remove = entity_identity(duplicate)
            # A nameless Address has the address as its identity; only the automatic gate merges one.
            if any(not isinstance(identity.get("canonical_name"), str) or not identity["canonical_name"].strip()
                   for identity in (keep, remove)) or (not automatic and any(
                       not isinstance(node["properties"].get("name"), str) for node in (primary, duplicate))):
                raise ValueError("Malformed canonical identity requires explicit repair before merge")
            if not keep["type"] or keep["type"] != remove["type"]:
                raise ValueError("Only entities of the same type may merge")
            if "Document" in primary.get("labels", []) or "Document" in duplicate.get("labels", []):
                raise ValueError("Paperless documents cannot be merged as entities")
            decisions = await self._review_decisions()
            if automatic:
                blocker, survivor, _ = await self._auto_merge_gate(primary_uuid, duplicate_uuid, decisions)
                if blocker or survivor != primary_uuid:
                    raise AutoMergeBlocked(blocker or "survivor")
            if not expected_version:
                nodes = {primary_uuid: primary, duplicate_uuid: duplicate}
            revocations = [row for node in nodes.values() for row in alias_revocations(node)]
            await embeddings_store.preserve_alias_revocations(revocations)
            if expected_version:
                identities, carried = review_selection(nodes, decisions)
            else:
                decisions += revocations
                if alias_replay_prohibited(primary["properties"], remove["canonical_name"], keep["type"], decisions):
                    raise EntityMergeProhibited("Alias quarantine requires explicit fresh reauthorization")
                if merge_is_prohibited(keep, remove, decisions):
                    raise EntityMergeProhibited("Human no-merge decision prohibits this entity pair")
                identities, carried = [keep, remove], carried_vetoes(keep, remove, decisions)
            for row in carried:
                await embeddings_store.add_entity_review_decision(
                    row["left_uuid"], row["right_uuid"], row["decision"], row.get("note") or "",
                    left_identity=row.get("left_identity"), right_identity=row.get("right_identity"),
                    provenance=row.get("provenance", "legacy_unknown"),
                    identity_status=row.get("identity_status", "active"),
                    review_method=row.get("review_method", "legacy_unknown"), review_id=row.get("review_id"),
                )
            # No review_id: the graph then writes no human_review alias record.
            review_id = None if automatic else str(uuid.uuid4())
            merge_id = str(uuid.uuid4())
            props = primary["properties"]
            merged = await graph_store.merge_entities(primary_uuid, duplicate_uuid, merge_id=merge_id,
                                                       review_id=review_id, review_method=review_method, **options)
            if expected_version:
                await embeddings_store.record_group_review(identities, review_id, note, review_method=review_method)
            else:
                await embeddings_store.add_entity_review_decision(
                    primary_uuid, duplicate_uuid, "auto_merged" if automatic else "merged", note,
                    left_identity=keep, right_identity=remove,
                    provenance="automated_merge" if automatic else "human_review", identity_status="active",
                    review_id=review_id, review_method=review_method,
                )
            # After the graph commit, so the survivor's links include the duplicate's mentions.
            await self._ensure_embedding({**props, "entity_type": keep["type"]}, verify=True)
            await embeddings_store.set_merge_journal_status(merge_id, "applied")
            return {**merged, "merge_id": merge_id}

    async def unmerge_entities(self, merge_id: str, note: str = "", *, review_method: str | None = None) -> dict:
        """Restore a reviewed group. Only quick pair undo also marks the two records as distinct."""
        if review_method != EXPLICIT_REVIEW_METHOD:
            raise ValueError("Explicit review origin is required for entity unmerge")
        async with self._mutation_lock:
            journal = await embeddings_store.get_merge_journal(merge_id)
            if not journal:
                raise ValueError("Merge not found")
            if journal["status"] in {"reverted", "conflict"}:
                raise ValueError(f"Merge was already undone ({journal['status']})")
            primary_uuid, duplicate_uuid = journal["primary_uuid"], journal["duplicate_uuid"]
            nodes = {n["props"]["uuid"]: {"labels": n["labels"], "properties": n["props"]}
                     for n in journal["before_image"]["nodes"]}
            group = journal.get("decision") == "reviewed_group"
            if group:
                await graph_store.check_group_undo(journal)
                await embeddings_store.set_merge_journal_status(merge_id, "reverting")
            else:
                # The veto must match rebuilt nodes by name and documents, as for a live node.
                for edge in journal["before_image"]["edges"]:
                    for near, far in (("start", "end"), ("end", "start")):
                        if edge[near].get("uuid") in nodes:
                            nodes[edge[near]["uuid"]].setdefault("relationships", []).append(
                                {"neighbor_props": edge[far], "rel_props": edge["props"]})
                await embeddings_store.set_merge_journal_status(merge_id, "reverting", reverted_by=review_method, note=note)
                merged_decision = "auto_merged" if journal.get("review_method") == AUTO_MERGE_REVIEW_METHOD else "merged"
                await embeddings_store.set_entity_review_decision_status(primary_uuid, duplicate_uuid, merged_decision, "reverted")
                await embeddings_store.add_entity_review_decision(
                    primary_uuid, duplicate_uuid, "split", note,
                    left_identity=entity_identity(nodes[primary_uuid]), right_identity=entity_identity(nodes[duplicate_uuid]),
                    provenance="human_review", identity_status="active",
                    review_method=review_method, review_id=str(uuid.uuid4()),
                )
            try:
                await graph_store.unmerge_entities(journal)
            except MergeDrift as drift:
                if group:
                    await embeddings_store.set_merge_journal_status(merge_id, journal["status"])
                    raise
                logger.warning("Merge %s drifted (%s); resetting fields and reindexing the duplicate's documents",
                               merge_id, drift)
                primary, duplicate = nodes[primary_uuid]["properties"], nodes[duplicate_uuid]["properties"]
                kind = primary.get("entity_type") or nodes[primary_uuid]["labels"][0]
                # A same-name revocation would quarantine the survivor's own name; the split veto suffices.
                if (await graph_store.reset_unmerged_fields(journal) and journal.get("review_id")
                        and name_key(duplicate["name"], kind) != name_key(primary["name"], kind)):
                    await graph_store.add_entity_alias_record(primary_uuid, {
                        "alias": duplicate["name"], "canonical_name": primary["name"], "type": kind,
                        "status": "revoked", "review_id": journal["review_id"], "review_method": review_method})
                await embeddings_store.set_merge_journal_status(merge_id, "conflict")
                docs = nodes[duplicate_uuid]["properties"].get("source_doc_ids") or []
                # Document-owned nodes have none; their document is on the journaled edges.
                docs = docs or entity_identity(nodes[duplicate_uuid])["source_doc_ids"]
                return {"status": "conflict", "merge_id": merge_id,
                        "reindex_doc_ids": sorted(d for d in docs if type(d) is int)}
            # A named duplicate's saved row may hold text of a document purged since, so the loop below
            # rebuilds it from a supported name. A nameless record keeps its saved row.
            if not (isinstance(nodes[duplicate_uuid]["properties"].get("name"), str) and nodes[duplicate_uuid]["properties"]["name"].strip()):
                await embeddings_store.restore_merge_embedding(merge_id)
            if group:
                await embeddings_store.revert_group_review(journal["review_id"])
                await self._restore_group_embeddings(nodes)
            else:
                for node in nodes.values():
                    props = node["properties"]
                    await self._ensure_embedding({**props, "entity_type": props.get("entity_type") or node["labels"][0]},
                                                 verify=True, prune=True)  # the links went back to the duplicate
            await embeddings_store.set_merge_journal_status(merge_id, "reverted", reverted_by=review_method, note=note)
            return {"status": "reverted", "merge_id": merge_id, "reindex_doc_ids": []}

    async def _restore_group_embeddings(self, nodes: dict):
        """Rebuild only missing, still-quoted names. Request one vector per distinct text, in batches."""
        indexed = await embeddings_store.get_entity_embedding_names(list(nodes))
        valid = await supported_names(graph_store.driver, indexed)
        if stale := sorted(indexed.keys() - valid):
            await embeddings_store.delete_entity_embeddings(stale)
        missing = {uid: node["properties"]["name"] for uid, node in nodes.items() if uid not in valid}
        supported = await supported_names(graph_store.driver, missing)
        if not supported:
            return
        kind = next(iter(nodes.values()))["labels"][0]
        names = sorted({missing[uid] for uid in supported})
        vectors = await embeddings_store.generate_embeddings([entity_embedding_text(name, kind, name) for name in names])
        by_name = dict(zip(names, vectors, strict=True))
        for uid in supported:
            await embeddings_store.store_entity_embedding(uid, missing[uid], kind, only_missing=True,
                                                          embedding=by_name[missing[uid]])

    async def resolve_person(self, name: str, source_doc_id: int, role: str = None,
                             description: str = None, **evidence) -> str:
        return await self.resolve(name, "Person", source_doc_id, description=description, role=role, **evidence)

    async def resolve_organization(self, name: str, source_doc_id: int,
                                   org_type: str = None, description: str = None, **evidence) -> str:
        return await self.resolve(name, "Organization", source_doc_id, description=description, org_type=org_type, **evidence)

    async def resolve_generic(self, name: str, entity_type: str, source_doc_id: int,
                              description: str = None, **evidence) -> str:
        return await self.resolve(name, entity_type, source_doc_id, description=description, **evidence)

    async def resolve(self, name: str, entity_type: str, source_doc_id: int, *,
                      description: str = None, source: str = "", identity_hint: str = "",
                      role: str = None, org_type: str = None, identity_proofs: list | None = None,
                      name_usage: str = "") -> str:
        """Resolve once under the review lock; callers must bind the returned UUID.

        Source-less paths preserve the supplied type. Hints must already have
        passed literal source validation; direct callers cannot invent them.
        """
        if not isinstance(name, str) or not name.strip() or entity_type not in ENTITY_TYPES:
            raise ValueError("An explicit supported entity type and name are required")
        if identity_hint and (not source or identity_hint not in source):
            raise ValueError("Identity discriminator requires literal source evidence")
        name = display_name(name)
        label = "DocumentRef" if entity_type == "Document" else entity_type
        async with self._mutation_lock:
            decisions = await self._review_decisions()  # unavailable => no mutation
            incoming = entity_identity({"name": name, "entity_type": label,
                                        "source_doc_ids": [source_doc_id]})
            expansions = initialism_expansions(name, source)
            local_definition = has_local_alias_definition(name, source)
            source_folded = display_name(source).casefold()
            for expansion in expansions:
                incoming["names"] = sorted(set(incoming["names"]) | set(entity_identity({"name": expansion})["names"]))
            isolated_key = digest(str(source_doc_id) + ":" + digest(source) + ":" + label + ":"
                                  + name_key(name, label) + ":" + identity_hint + ":" + RESOLUTION_POLICY)
            groups = self._reviewed_groups(name, label, decisions)
            reviewed = set().union(*groups.values())
            candidates = await graph_store.get_entity_candidates(
                label, self._candidate_tokens(name, label, expansions, identity_proofs, decisions, reviewed), isolated_key)
            # While a reviewed record exists, a different record with the same spelling cannot inherit its review.
            live = {candidate.get("uuid") for candidate in candidates} - {None}
            anchored = {}
            for row in decisions:
                if (review_id := row.get("review_id")) in groups:
                    for uid in live.intersection((row.get("left_uuid"), row.get("right_uuid"))):
                        anchored.setdefault(uid, set()).add(review_id)
            unbound = groups.keys() - set().union(*anchored.values())
            replay = set().union(*(groups[rid] for rid in unbound))
            revocations = [row for candidate in candidates for row in alias_revocations(candidate)]
            await embeddings_store.preserve_alias_revocations(revocations)
            decisions += revocations
            # This is idempotent source identity, NOT attachment to a canonical
            # real-world identity. It may bypass candidate veto filtering only
            # for an explicitly isolated node with this exact generation key.
            isolated = [candidate for candidate in candidates
                        if candidate.get("isolated_source_key") == isolated_key
                        and candidate.get("resolution_status") == "isolated"
                        and candidate.get("source_doc_ids") == [source_doc_id]]
            if len(isolated) == 1:
                return await self._ensure_embedding({**isolated[0], "name": name})
            eligible = []
            # A quarantined candidate elsewhere in this type must not isolate
            # unrelated incoming identities. Preserve the incoming veto even
            # when its original graph anchor is no longer present.
            vetoed = identity_has_unresolved_veto(incoming, decisions)
            for candidate in candidates:
                if (not isinstance(candidate.get("name"), str) or not candidate["name"].strip()
                        or not isinstance(candidate.get("uuid"), str) or not candidate["uuid"]):
                    continue  # preserve malformed legacy rows, but never use them as identity proof
                if candidate.get("resolution_status") == "quarantined":
                    continue
                if candidate.get("resolution_status") == "isolated":
                    continue
                # The typed snapshot already contains the evidence needed to
                # reject unrelated identities. Load a full neighborhood only for
                # a possible match, retaining every source-context veto check.
                current = anchored.get(candidate["uuid"], ())
                keys = replay.union(*(groups[rid] for rid in current)) if current else replay
                reason, span = self._match(name, label, source_doc_id, source, candidate, decisions,
                                          expansions, local_definition, source_folded, identity_proofs, name_usage, keys)
                if not reason:
                    continue
                if not await self._candidate_allowed(incoming, candidate, decisions):
                    vetoed = True
                    continue
                hints = candidate.get("identity_hints") or []
                own_source = source_doc_id in (candidate.get("source_doc_ids") or [])
                if candidate.get("resolution_status") == "ambiguous" and not own_source:
                    continue
                if identity_hint and hints and identity_hint not in hints:
                    continue
                # An unqualified mention cannot choose between qualified homonyms.
                if (bool(hints) != bool(identity_hint) and not own_source
                        and not (not identity_hint and reason == "human_review"
                                 and self._reviewed_unqualified(name, candidate["uuid"], label, decisions))):
                    continue
                eligible.append((candidate, reason, span))
            # Prefer an already-bound source only among otherwise proven matches.
            scoped = [item for item in eligible if source_doc_id in (item[0].get("source_doc_ids") or [])]
            if len(scoped) == 1:
                eligible = scoped
            if len(eligible) == 1:
                candidate, reason, span = eligible[0]
                if span:
                    await graph_store.add_entity_alias_record(candidate["uuid"],
                        source_alias_record(candidate["name"], name, label, source_doc_id, source, span))
                await graph_store.record_entity_source(candidate["uuid"], source_doc_id,
                                                       identity_hint=identity_hint)
                return await self._ensure_embedding({**candidate, "name": name})
            # Ambiguous exact names/aliases are not first-row-wins. A source-local
            # node is reused next time, limiting duplicate growth without guessing.
            props = {"name": name, "entity_type": label, "aliases": [], "alias_records": [],
                     "source_doc_ids": [source_doc_id], "resolution_policy": RESOLUTION_POLICY,
                     "resolution_status": "ambiguous" if eligible else "new",
                     "identity_hints": [identity_hint] if identity_hint else [], "name_usage": name_usage}
            if vetoed:
                props.update(resolution_status="isolated", isolated_source_key=isolated_key)
            if description:
                props["description"] = description
            if label == "Person" and role:
                props["role"] = role
            if label == "Organization" and org_type:
                props["type"] = org_type
            node_uuid = await graph_store.create_node(label, props)
            return await self._ensure_embedding({**props, "uuid": node_uuid})

    @staticmethod
    def _reviewed_unqualified(name, uid, kind, decisions):
        """An explicitly reviewed unqualified spelling stays usable on a combined, qualified record."""
        key = name_key(name, kind)
        for row in decisions:
            if (row.get("decision") not in {"merged", "alias_confirmed"} or row.get("identity_status") != "active"
                    or row.get("provenance") != "human_review" or not row.get("review_id")
                    or row.get("review_method") != EXPLICIT_REVIEW_METHOD
                    or uid not in (row.get("left_uuid"), row.get("right_uuid"))):
                continue
            pair = [row.get(side) or {} for side in ("left_identity", "right_identity")]
            if not all(identity.get("type") == kind and identity.get("canonical_name") for identity in pair):
                continue
            if row["decision"] == "alias_confirmed":
                if any(item.get("change", {}).get("target") == uid and name_key(item["canonical_name"], kind) == key
                       for item in pair):
                    return True
            elif any(name_key(value, kind) == key for identity in pair if identity.get("unqualified") is True
                     for value in [identity["canonical_name"], *(identity.get("reviewed_names") or [])]):
                return True
        return False

    @staticmethod
    def _reviewed_groups(name, kind, decisions):
        """Compute once per resolution. Never combine unrelated reviews just because one name matches."""
        key = name_key(name, kind)
        return {rid: group for rid, group in reviewed_names(decisions, kind).items() if key in group}

    @staticmethod
    def _candidate_tokens(name, kind, expansions, identity_proofs, decisions, reviewed=None):
        """One word for each name key a matching node can have, or None when a key has no usable word.

        _match_reason accepts a node only when its name key is the incoming key, a source expansion, a name in
        a source identity proof or a name of a reviewed merge that also holds the incoming key, or when an alias
        record of the node has the incoming key. name_key only lowers case, drops spaces, periods, commas and a
        leading title, reorders one comma, and shortens a legal form at the end. So a plain ASCII name whose key
        equals one of these holds the longest word of that key once spaces, periods and commas are removed.
        get_entity_candidates returns every node that is not plain ASCII.
        """
        key = name_key(name, kind)
        keys = {key, *(name_key(expansion, kind) for expansion in expansions)}
        for proof in identity_proofs or []:
            if isinstance(proof, dict):
                keys |= {name_key(proof[field], kind) for field in ("left_name", "right_name")
                         if isinstance(proof.get(field), str)}
        if reviewed is None:
            reviewed = set().union(*EntityResolver._reviewed_groups(name, kind, decisions).values())
        keys |= reviewed
        tokens = set()
        for item in keys:
            words = [word for word in re.findall(r"[a-z0-9]+", item) if len(word) >= 3 and word not in LEGAL_FORMS]
            if not words:
                return None
            tokens.add(max(words, key=len))
        return sorted(tokens)

    @staticmethod
    def _match(name, kind, doc_id, source, candidate, decisions, expansions, local_definition, source_folded,
               identity_proofs=None, name_usage="", reviewed=None):
        reason, span = EntityResolver._match_reason(name, kind, doc_id, source, candidate, decisions, expansions,
                                                    local_definition, source_folded, identity_proofs, name_usage, reviewed)
        if not reason:
            return "", None
        # A veto only removes a match, so it needs checking only for a candidate that has a reason. Checking
        # it first ran the decision and proof scans once for every node of the label.
        canonical = candidate.get("name") or ""
        key = name_key(name, kind)
        if alias_is_quarantined(candidate, name, kind) or alias_replay_prohibited(candidate, name, kind, decisions):
            return "", None
        for proof in identity_proofs or []:
            if (valid_identity_receipt(proof, source)
                    and ("DocumentRef" if proof["type"] == "Document" else proof["type"]) == kind
                    and {name_key(proof["left_name"], kind), name_key(proof["right_name"], kind)} == {key, name_key(canonical, kind)}
                    and (proof["status"] != "affirmed" or proof["assertion_scope"] != "current_direct" or not proof["explicit"])):
                return "", None
        return reason, span

    @staticmethod
    def _match_reason(name, kind, doc_id, source, candidate, decisions, expansions, local_definition, source_folded,
                      identity_proofs=None, name_usage="", reviewed=None):
        canonical = candidate.get("name") or ""
        key = name_key(name, kind)
        # Source definitions outrank a globally reviewed abbreviation meaning.
        # Multiple local expansions remain ambiguous even if only one exists in
        # the current graph; otherwise first-seen graph state would choose sense.
        if len(expansions) > 1:
            return "", None
        if expansions:
            expansion = expansions[0]
            if name_key(expansion, kind) != name_key(canonical, kind):
                return "", None
            proof = verified_coreference(expansion, name, kind, source, identity_proofs)
            return ("source_coreference", proof) if proof else ("", None)
        # Necessary literal-name prefilter avoids scanning a large source with
        # multiple regexes for every unrelated corpus candidate. This is local
        # to this call/revision, never a cross-document decision cache.
        direct_span = None
        if display_name(canonical).casefold() in source_folded:
            direct_span = verified_coreference(canonical, name, kind, source, identity_proofs)
        if local_definition and not direct_span:
            return "", None
        # Newly human-reviewed merge decisions survive orphan cleanup. Only the
        # reviewed canonical names are authoritative, NOT their legacy aliases.
        if reviewed is None:
            reviewed = set().union(*EntityResolver._reviewed_groups(name, kind, decisions).values())
        if name_key(canonical, kind) in reviewed:
            return "human_review", None
        if any(key == name_key(alias, kind) for alias in trusted_aliases(candidate, kind, doc_id, source)):
            return "verified_alias", None
        if direct_span:
            return "source_coreference", direct_span
        if key == name_key(canonical, kind):
            if (not context_bound_name(name, kind, name_usage) and not context_bound_name(canonical, kind, candidate.get("name_usage", ""))) or doc_id in (candidate.get("source_doc_ids") or []):
                return "orthographic", None
        return "", None

    async def resolve_all_entities(self) -> dict:
        """Compatibility endpoint: candidate discovery only, never bulk merging.

        Even identical names can be homonyms. Ingestion reuses unique compatible
        exact identities; merging existing UUIDs is a separate human review act.
        """
        decisions = await self._review_decisions()
        report = {"merged_persons": [], "merged_orgs": [], "skipped": [], "errors": [],
                  "total_merged": 0, "policy": RESOLUTION_POLICY}
        for kind in ("Person", "Organization"):
            nodes = [node for node in await graph_store.get_entities_by_type(kind)
                     if isinstance(node.get("name"), str) and node["name"].strip() and node.get("uuid")]
            report["skipped"] += await asyncio.to_thread(_review_pairs, nodes, kind, decisions)
        report["total_skipped"] = len(report["skipped"])
        return report


entity_resolver = EntityResolver()
