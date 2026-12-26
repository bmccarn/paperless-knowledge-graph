import math
import re
import asyncio
import logging
import time
from datetime import datetime, timedelta, timezone
from contextvars import ContextVar
import json as _json
from app.entity_bindings import DocumentBindings, ResolvedEntity

from app.config import settings
from app.paperless import ListingCancelled, paperless_client, PaperlessClient
from app.classifier import classifier
from app.extractor import extractor, coerce_text
from app.entity_resolver import entity_resolver
from app.graph import graph_store, _sanitize_rel_type
from app.embeddings import embeddings_store, chunk_text, entity_embedding_text
from app.record_names import record_description, record_display_name
from app.cache import invalidate_on_sync

logger = logging.getLogger(__name__)

# Confidence threshold - entities below this are logged but not committed
CONFIDENCE_THRESHOLD = 0.5

# After this many failed extractions of one fingerprint, sync retries it only once per delay.
EXTRACTION_FAILURE_LIMIT = 3
EXTRACTION_RETRY_DELAY = timedelta(hours=24)


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _modified_after(doc: dict, checkpoint: datetime | None) -> bool:
    """Whether Paperless changed `doc` after `checkpoint`; a missing or unreadable time counts as changed."""
    if checkpoint is None:
        return True
    try:
        modified = datetime.fromisoformat(doc["modified"])
    except (KeyError, TypeError, ValueError):
        return True
    return modified.astimezone(timezone.utc) > checkpoint.astimezone(timezone.utc)


def deferred_extraction_ids(failures: dict[int, dict], docs: dict[int, dict]) -> set[int]:
    """IDs of `docs` whose current fingerprint failed enough times to wait out the retry delay."""
    now = _now()
    return {
        doc_id for doc_id, doc in docs.items()
        if (failure := failures.get(doc_id))
        and failure["fingerprint"] == PaperlessClient.ingestion_fingerprint(doc)
        and failure["attempts"] >= EXTRACTION_FAILURE_LIMIT
        and now < failure["last_failed_at"] + EXTRACTION_RETRY_DELAY
    }

# Type adjudication belongs to the extractor's source-aware verification pass.
# Never run a name/title-only alternate-meaning classifier after acceptance.
_document_bindings: ContextVar[DocumentBindings | None] = ContextVar("document_entity_bindings", default=None)


async def _create_relationship(from_uuid, from_label, to_uuid, to_label, rel_type, properties=None):
    """Carry exact resolved labels through legacy metadata processors too."""
    bindings = _document_bindings.get()
    rel_type = _sanitize_rel_type(rel_type)
    if bindings is not None:
        from app.relationship_support import merge_support_properties
        key = (str(from_uuid), str(to_uuid), rel_type)
        properties = merge_support_properties(bindings.relationship_support.get(key, {}), properties or {})
        bindings.relationship_support[key] = properties
    await graph_store.create_relationship(
        str(from_uuid), getattr(from_uuid, "entity_type", from_label),
        str(to_uuid), getattr(to_uuid, "entity_type", to_label), rel_type, properties)


async def purge_document_index(doc_id: int) -> None:
    """Remove a document's derived state, leaving interrupted work retryable."""
    await entity_resolver.hydrate_review_identities()
    try:
        await asyncio.to_thread(invalidate_on_sync)
        await embeddings_store.delete_doc_hash(doc_id)
        await embeddings_store.delete_extraction_failure(doc_id)
        await graph_store.delete_document_graph(doc_id)
        await embeddings_store.delete_document_embeddings(doc_id)
    finally:
        await asyncio.to_thread(invalidate_on_sync)


async def purge_stale_document(doc_id: int, *, held: bool = False, skip_tag_ids: set[int] | None = None) -> dict:
    """Keep snapshot omissions unless Paperless confirms they are ineligible."""
    if not held and not await paperless_client.should_purge_document(doc_id, skip_tag_ids=skip_tag_ids):
        logger.warning("Keeping document %s omitted from snapshot: still eligible in Paperless", doc_id)
        return {"doc_id": doc_id, "status": "skipped", "reason": "still eligible in Paperless"}
    await purge_document_index(doc_id)
    return {"doc_id": doc_id, "status": "processed", "reason": "removed stale document"}


async def process_document(doc: dict, *, force: bool = False, skip_tag_ids: set[int] | None = None) -> dict:
    """Process a single Paperless document through the full pipeline."""
    doc_id = doc["id"]
    title = doc.get("title", "")
    content = doc.get("content", "") or ""
    content_hash = PaperlessClient.content_hash(content)
    fingerprint = PaperlessClient.ingestion_fingerprint(doc)

    if skip_tag_ids is None:
        skip_tag_ids = await paperless_client.get_skip_tag_ids()
    if paperless_client.has_any_tag(doc, skip_tag_ids):
        logger.info(f"Doc {doc_id} has a configured skip tag, removing any KG index")
        await purge_document_index(doc_id)
        return {"doc_id": doc_id, "status": "skipped", "reason": "configured skip tag present"}

    mutation_started = False
    if force:
        # The old graph/chunks remain usable during preparation. A missing
        # completion marker makes a failed forced attempt discoverable by sync.
        await embeddings_store.delete_doc_hash(doc_id)
        await asyncio.to_thread(invalidate_on_sync)

    if not content or not content.strip():
        logger.warning(f"Doc {doc_id} has no content, recording metadata-only index")
        try:
            doc_type = "no_content"
            doc_date = _extract_date(doc, {})
            metadata_content = (
                f"Document: {title or f'Document {doc_id}'}\n"
                f"Type: {doc_type}\n"
                f"Date: {doc_date or 'unknown'}\n"
                f"Paperless ID: {doc_id}\n\n"
                "No OCR content is available for this Paperless document."
            )
            embedding = await embeddings_store.generate_embedding(metadata_content)
            if not embedding:
                raise ValueError("Metadata-only document embedding was not generated")
            mutation_started = True
            await purge_document_index(doc_id)
            await graph_store.create_document_node(
                paperless_id=doc_id,
                title=title,
                doc_type=doc_type,
                date=doc_date,
                content_hash=content_hash,
            )

            await embeddings_store.store_document_embedding(
                doc_id,
                metadata_content,
                chunk_index=0,
                title=title,
                doc_type=doc_type,
                embedding=embedding,
                source_kind="metadata",
            )
            await embeddings_store.set_doc_hash(doc_id, content_hash, ingestion_fingerprint=fingerprint)
            return {
                "doc_id": doc_id,
                "status": "processed",
                "doc_type": doc_type,
                "entities_extracted": 0,
                "chunks": 1,
                "confidence": 0.0,
                "reason": "metadata-only; no OCR content",
            }
        except Exception as e:
            logger.error(f"Failed to process metadata-only doc {doc_id}: {e}", exc_info=True)
            return {"doc_id": doc_id, "status": "error", "error": str(e)}
        finally:
            if mutation_started or force:
                await asyncio.to_thread(invalidate_on_sync)

    # Check if already processed with same content
    existing_hash = await embeddings_store.get_doc_hash(doc_id)
    indexed_fingerprint = (await embeddings_store.get_ingestion_fingerprints([doc_id])).get(doc_id)
    if not force and existing_hash == content_hash and indexed_fingerprint == fingerprint:
        logger.info(f"Doc {doc_id} unchanged, skipping")
        return {"doc_id": doc_id, "status": "skipped", "reason": "unchanged"}

    logger.info(f"Processing doc {doc_id}: {title}")

    binding_token = None
    extracting = True  # only classification and extraction failures count toward deferral
    try:
        # Step 1: Classify
        classification = await classifier.classify(title, content)
        doc_type = classification["doc_type"]
        logger.info(f"Doc {doc_id} classified as {doc_type} (confidence={classification['confidence']:.2f})")

        # Step 2: Extract (3-pass pipeline - no fallback)
        extracted = await extractor.extract(title, content, doc_type)
        if not isinstance(extracted, dict):
            raise ValueError("Extraction did not return a structured document")
        coverage = extracted.get("extraction_coverage") or {}
        if coverage.get("status") != "complete":
            raise ValueError("Extraction coverage is incomplete; previous index retained")
        extracting = False
        # Extraction succeeded; a later write failure must not keep the document deferred.
        await embeddings_store.delete_extraction_failure(doc_id)

        bindings = DocumentBindings(doc_id, extracted, content, entity_resolver)

        extraction_confidence = extracted.get("confidence", 1.0)

        # Prepare all required document vectors before deleting usable state.
        # Keep the complete OCR text; boilerplate heuristics must not remove facts.
        doc_date = _extract_date(doc, extracted)
        chunks = chunk_text(content, chunk_size=4000, overlap=800)
        metadata_prefix = f"Document: {title}\nType: {doc_type}\nDate: {doc_date or 'unknown'}\n\n"
        prepared_chunks = [(i, metadata_prefix + chunk, chunk, "ocr") for i, chunk in enumerate(chunks)]
        doc_summary = await _generate_document_summary(doc_id, title, doc_type, content, extracted)
        if doc_summary:
            prepared_chunks.append((9999, doc_summary, None, "generated"))
        embedded = await embeddings_store.generate_embeddings([text for _, text, _, _ in prepared_chunks])
        prepared_vectors = [(index, text, embedding, source_content, source_kind)
                            for (index, text, source_content, source_kind), embedding in zip(prepared_chunks, embedded, strict=True)]

        mutation_started = True
        # The completion marker commits last. A write failure is retryable even
        # when this forced document predates the corpus checkpoint.
        await purge_document_index(doc_id)

        # Step 4: Create document node
        doc_node_id = await graph_store.create_document_node(
            paperless_id=doc_id, title=title, doc_type=doc_type,
            date=doc_date, content_hash=content_hash,
            extraction_metadata={
                key: extracted.get(key)
                for key in ("extraction_coverage", "metadata_evidence", "metadata_conflicts", "extraction_issues")
                if extracted.get(key) is not None
            },
        )

        # Keep one generation's evidence accumulator across every graph writer,
        # including implied relationships after the metadata processor returns.
        binding_token = _document_bindings.set(bindings)

        # Step 5: Process extracted entities based on doc type
        await _process_extraction(doc_id, doc_node_id, doc_type, extracted, bindings=bindings)

        # Step 5b: Process implied relationships
        await _process_implied_relationships(doc_id, extracted, bindings=bindings)

        for index, text, embedding, source_content, source_kind in prepared_vectors:
            await embeddings_store.store_document_embedding(
                doc_id, text, chunk_index=index, title=title, doc_type=doc_type,
                embedding=embedding, source_content=source_content, source_kind=source_kind,
            )
        logger.info(f"Doc {doc_id}: stored {len(chunks)} embedding chunks")

        # Step 6b: Store entity embeddings for resolved entities (ALL entity types)
        entity_count = await _store_entity_embeddings(doc_id, bindings)
        if not bindings.resolved:
            logger.warning("Doc %s: no named entities extracted (type=%s, classification_conf=%.2f)",
                           doc_id, doc_type, classification["confidence"])
        logger.info("Doc %s: indexed %s entities and %s relationships (confidence=%s)",
                    doc_id, entity_count, len(bindings.relationship_support), extraction_confidence)

        # Step 7: Update hash
        await embeddings_store.set_doc_hash(doc_id, content_hash, ingestion_fingerprint=fingerprint)

        return {"doc_id": doc_id, "status": "processed", "doc_type": doc_type,
                "entities_extracted": entity_count, "_relationships": len(bindings.relationship_support),
                "chunks": len(chunks),
                "confidence": extraction_confidence}

    except Exception as e:
        logger.error(f"Failed to process doc {doc_id}: {e}", exc_info=True)
        if extracting:
            await embeddings_store.record_extraction_failure(doc_id, fingerprint, _now())
        return {"doc_id": doc_id, "status": "error", "error": str(e)}
    finally:
        if binding_token is not None:
            _document_bindings.reset(binding_token)
        if mutation_started or force:
            await asyncio.to_thread(invalidate_on_sync)



# Blocklist of generic terms that should not become entity nodes
BLOCKED_ENTITY_NAMES = {
    # Generic role terms
    "subject matter expert", "candidates", "applicant", "customer", "client",
    "employee", "employer", "vendor", "buyer", "seller", "user", "admin",
    "recipient", "sender", "owner", "tenant", "landlord", "borrower", "lender",
    "insured", "beneficiary", "claimant", "plaintiff", "defendant",
    "taxpayer", "filer", "spouse", "dependent", "subscriber", "member",
    "patient", "provider", "physician", "doctor", "nurse",
    "contractor", "subcontractor", "consultant", "freelancer", "specialist",
    # Placeholder/null values
    "n/a", "unknown", "none", "null", "other", "various", "multiple",
    "not specified", "not applicable", "see above", "see below",
    # Invoice/accounting line items
    "labor", "parts", "deductible", "sublet", "subtotal", "total",
    "total due", "amount due", "balance due", "sales tax", "tax",
    "shop supplies", "hazardous materials", "discounts", "discount",
    "special order deposit", "deposit", "payment", "credit",
    "warranties", "warranty", "shipping", "freight", "handling",
    "miscellaneous", "misc", "other charges", "surcharge", "fee",
    "document storage fee", "processing fee", "service charge",
    # Generic roles that aren't real entity names
    "owner/operator", "owner operator", "authorized representative",
    "account holder", "primary contact", "secondary contact",
    "emergency contact", "next of kin", "power of attorney",
    "legal guardian", "authorized agent", "authorized user",
    "motocross courses",
    # Process/action phrases that aren't entities
    "investigation request", "background investigations", "background investigation",
    "continuous evaluations", "personal interview", "investigation",
    "soliciting", "verifying ssn", "e qip",
    # Junk entities seen in reindexes
    "rating decision", "builders", "owners", "trane",
    "josh", "braesael", "homeowner",
}


def _is_valid_entity_name(name: str) -> bool:
    """Validate entity name - reject generic terms and junk."""
    name = coerce_text(name)
    if not name or len(name.strip()) < 2:
        return False
    
    name_clean = name.strip()
    name_lower = name_clean.lower()
    
    # Check blocked terms
    if name_lower in BLOCKED_ENTITY_NAMES:
        return False
    
    # Reject very short names
    if len(name_clean) < 3:
        return False
    
    # Reject single common words (not proper nouns)
    words = name_clean.split()
    if len(words) == 1:
        # Single word, all lowercase = probably not a proper noun
        if name_clean.islower() or name_lower in {"and", "or", "the", "a", "an", "in", "on", "at", "by", "for", "with", "to", "of"}:
            return False
    
    # Reject obvious role descriptions
    if any(term in name_lower for term in ["matter expert", "representative", "contact person", "point of contact"]):
        return False
    
    # Reject standalone numbers (zip codes, years, amounts)
    if re.match(r"^[\d,.$]+$", name_clean):
        return False
    
    # Reject lowercase phrases (not proper nouns) — 3+ words all lowercase
    if len(words) >= 3 and all(w.islower() for w in words):
        return False
    
    # Reject strings starting with common verbs/gerunds
    first_lower = words[0].lower() if words else ""
    if first_lower in {"soliciting", "verifying", "requesting", "processing", "providing",
                       "submitting", "reviewing", "conducting", "performing", "completing",
                       "maintaining", "obtaining", "ensuring", "managing", "handling"}:
        return False
    
    # Reject strings that are all uppercase and look like invoice codes/categories
    if name_clean.isupper() and len(words) <= 2 and name_clean not in {"FBI", "CIA", "IRS", "VA", "DOD", "NASA", "NCDOT", "DMV", "SSA", "USPS"}:
        # Allow known acronyms, block generic uppercase terms
        if len(name_clean) > 10:  # Long uppercase strings are usually line items
            return False
        
    return True




# Date patterns that should NOT be entity nodes
DATE_PATTERNS = [
    re.compile(r"^\w+ \d{1,2},? \d{4}$"),           # January 15, 2026
    re.compile(r"^\d{1,2}/\d{1,2}/\d{2,4}$"),       # 01/15/2026 or 12/23/25
    re.compile(r"^\d{4}-\d{2}-\d{2}$"),              # 2026-01-15
    re.compile(r"^\d{1,2}-\d{1,2}-\d{2,4}$"),       # 01-15-2026
    re.compile(r"^\w+ \d{4}$"),                        # January 2026
    re.compile(r"^\d{4}$"),                              # 2026
    re.compile(r"^(?:Q[1-4]|H[12])\s*\d{4}$", re.I), # Q1 2026, H1 2026
]

def _is_date_string(name: str) -> bool:
    """Check if a string is just a date (should not be an entity node)."""
    name = coerce_text(name)
    if any(p.match(name) for p in DATE_PATTERNS):
        return True
    # Also catch dates with label prefixes like "Date of Issue: 2015-10-30" or "R/O Open Date 12/23/25"
    # Strip common prefixes and re-check
    stripped = re.sub(r'^(?:Date of |R/O |In-Service |Delivery |Freight Bill |Setup |Expected date of )?\w*\s*(?:Date|date)?:?\s*', '', name).strip()
    if stripped != name and stripped and any(p.match(stripped) for p in DATE_PATTERNS):
        return True
    # Catch "Month DD, YYYY - Month DD, YYYY" date ranges
    if re.match(r'^\w+ \d{1,2},? \d{4}\s*[-–]\s*\w+ \d{1,2},? \d{4}$', name):
        return True
    # Catch "TOD DTD MM/DD/YYYY" style
    if re.match(r'^[A-Z]{2,5}\s+(?:DTD\s+)?\d{1,2}/\d{1,2}/\d{2,4}$', name):
        return True
    return False



def _is_full_address(name: str) -> bool:
    """Check if a string is a full street address or too granular for a Location entity."""
    name = coerce_text(name)
    # Standalone zip code
    if re.match(r"^\d{5}(-\d{4})?$", name):
        return True
    # Street address pattern: starts with number + street name
    if re.match(r"^\d+\s+(N|S|E|W|North|South|East|West|NE|NW|SE|SW)?\s*\w+\s+(St|Ave|Blvd|Rd|Dr|Ln|Way|Ct|Pl|Hwy|Highway|Pkwy|Cir|Loop|Ter|Trail)\b", name, re.I):
        return True
    # Long address with number prefix
    if re.match(r"^\d+\s+\w+", name) and len(name) > 20:
        return True
    # Contains zip code anywhere
    if re.search(r"\b\d{5}(-\d{4})?\b", name) and len(name) > 10:
        return True
    return False


# --- Document Summary Generator (Improvement A) ---
async def _generate_document_summary(doc_id: int, title: str, doc_type: str,
                                      content: str, extracted: dict) -> str:
    """Generate a concise document summary capturing key facts for embedding."""
    from app.config import settings as _settings
    from app.retry import model_client_options, retry_with_backoff
    from openai import AsyncOpenAI

    client = None
    try:
        client = AsyncOpenAI(
            base_url=_settings.litellm_url,
            api_key=_settings.litellm_api_key,
            **model_client_options(),
        )

        extracted_facts = []
        for key, val in extracted.items():
            if key in ("confidence", "extraction_method", "implied_relationships", "all_entities"):
                continue
            if isinstance(val, str) and val:
                extracted_facts.append(f"{key}: {val}")
            elif isinstance(val, list) and val:
                items = []
                for item in val[:10]:
                    if isinstance(item, dict):
                        items.append(str({k: v for k, v in item.items() if v}))
                    else:
                        items.append(str(item))
                extracted_facts.append(f"{key}: {', '.join(items)}")

        facts_text = "\n".join(extracted_facts[:30]) if extracted_facts else "No structured data extracted."

        prompt = f"""Summarize this document in 150-200 words. Focus on KEY FACTS: names, numbers, dates, amounts, ratings, percentages, decisions, and outcomes. Be specific and precise.

If this is a government/VA/military document, explicitly state any disability ratings, combined rating percentages, effective dates, permanent/total status, and decisions made.
If this is a financial document, state amounts, parties, account numbers, and dates.
If this is a medical document, state diagnoses, test results, providers, and dates.

Do NOT include boilerplate, instructions, or form descriptions. Only summarize the actual substantive content.

Document title: {title}
Document type: {doc_type}
Extracted metadata:
{facts_text}

Document content (first 8000 chars):
{content[:24000]}

Summary:"""

        async def _summarize(text_prompt):
            response = await client.chat.completions.create(
                model=_settings.gemini_model,
                messages=[{"role": "user", "content": text_prompt}],
                max_tokens=1500,
            )
            return (response.choices[0].message.content or "").strip()

        summary = await retry_with_backoff(lambda: _summarize(prompt), operation="generate_doc_summary")

        # If summary is suspiciously short, retry once with more explicit instruction
        if len(summary) < 200:
            logger.warning(f"Doc {doc_id}: summary too short ({len(summary)} chars), retrying with explicit prompt")
            retry_prompt = f"Write a 150-200 word factual summary of this document. Include ALL key numbers, dates, percentages, names, and decisions.\n\nTitle: {title}\nContent (first 12000 chars):\n{content[:24000]}"
            retry_summary = await retry_with_backoff(lambda: _summarize(retry_prompt), operation="generate_doc_summary_retry")
            if len(retry_summary) > len(summary):
                summary = retry_summary

        full_summary = f"DOCUMENT SUMMARY — {title} (Type: {doc_type}, Doc ID: {doc_id})\n\n{summary}"
        logger.info(f"Doc {doc_id}: generated summary ({len(summary)} chars)")
        return full_summary

    except Exception as e:
        logger.warning(f"Doc {doc_id}: summary generation failed: {e}")
        return ""
    finally:
        if client is not None:
            await client.close()


async def _store_entity_embeddings(doc_id: int, bindings: DocumentBindings) -> int:
    """Use UUID/type bindings; fuzzy search can attach vectors to the wrong node.

    Resolved entities and this document's record nodes share the batched requests. Every vector is
    generated before the first row is stored, so a failed request writes nothing and the document
    is not marked complete.
    """
    rows = {}  # uuid -> (name, entity type, stored text), one row per node
    for resolved in bindings.resolved.values():
        rows.setdefault(str(resolved), (resolved.name, resolved.entity_type,
                                        f"{resolved.name} | {resolved.entity_type.lower()} | {resolved.description} | from doc {doc_id}"))
    for uuid, name, label, description in bindings.records:
        rows.setdefault(uuid, (name, label, description))
    vectors = await embeddings_store.generate_embeddings([entity_embedding_text(*row) for row in rows.values()])
    for (uuid, (name, kind, content)), vector in zip(rows.items(), vectors, strict=True):
        await embeddings_store.store_entity_embedding(uuid, name, entity_type=kind, content=content, embedding=vector)
    return len(rows)


async def _process_implied_relationships(doc_id: int, extracted: dict, *, bindings: DocumentBindings | None = None):
    """Bind accepted identities and accumulate support even for direct callers."""
    relationships = extracted.get("implied_relationships") or []
    if not relationships:
        return
    if bindings is None or bindings.doc_id != doc_id:
        raise ValueError("Relationships require this document's identity bindings")
    token = _document_bindings.set(bindings)
    try:
        for rel in relationships:
            left = bindings.lookup(rel.get("from_entity", ""), rel.get("from_type", ""), rel.get("from_entity_id"))
            right = bindings.lookup(rel.get("to_entity", ""), rel.get("to_type", ""), rel.get("to_entity_id"))
            if not left or not right:
                raise ValueError("Relationship endpoint is missing or ambiguous in accepted identities")
            await _create_relationship(left, left.entity_type, right, right.entity_type,
                rel.get("relationship", "RELATED_TO"), {
                    "source_doc": doc_id, "confidence": rel.get("confidence", 0),
                    "implied": bool(rel.get("inferred", True)),
                    "rationale": coerce_text(rel.get("rationale") or rel.get("explanation")),
                    "evidence_json": _json.dumps(rel.get("evidence") or []),
                })
    finally:
        _document_bindings.reset(token)


VALID_ENTITY_TYPES = {"Person", "Organization", "Location", "System", "Product", "Document", "Event", "Condition", "FinancialItem", "InsurancePolicy", "Contract", "DateEvent", "Address"}
# Canonical PascalCase map — .title() breaks multi-capital types like FinancialItem
_CANONICAL_ENTITY_TYPE = {etype.lower(): etype for etype in VALID_ENTITY_TYPES | {"DocumentRef", "MedicalResult"}}

def _normalize_entity_type(etype: str) -> str:
    """Normalize entity type to canonical PascalCase. Handles multi-capital types."""
    etype = coerce_text(etype)
    if not etype:
        return etype
    cleaned = etype.strip()
    return _CANONICAL_ENTITY_TYPE.get(cleaned.lower(), cleaned.title())


async def _resolve_entity(name: str, entity_type: str, doc_id: int, *, allowed_types: set[str] | None = None) -> str:
    """Reuse identity without confusing a corrected type with a compatible role.

    Metadata processors specify their role's allowed endpoint types; generic
    mentions leave this unset. Independently reviewed relationships bypass these
    metadata assumptions and bind their exact accepted endpoints directly.
    """
    name, entity_type = coerce_text(name), _normalize_entity_type(entity_type)
    bindings = _document_bindings.get()
    if bindings is not None:
        if bindings.doc_id != doc_id:
            raise ValueError("Cross-document identity binding attempted")
        found = bindings.lookup(name) if bindings.authoritative else bindings.lookup(name, entity_type)
        if found:
            if allowed_types is not None and found.entity_type not in allowed_types:
                logger.warning("Metadata role omitted: doc_id=%s allowed_types=%s accepted_type=%s",
                               doc_id, sorted(allowed_types), found.entity_type)
                return ""
            return found
        if bindings.authoritative:
            return ""  # metadata cannot bypass an omitted/ambiguous entity
    if not _is_valid_entity_name(name) or _is_date_string(name):
        return ""
    if entity_type not in VALID_ENTITY_TYPES:
        raise ValueError("Unsupported entity type; name-only inference is prohibited")
    if allowed_types is not None and entity_type not in allowed_types:
        return ""
    # Source-less compatibility callers retain their explicit type and get only
    # conservative canonical/reviewed matching, with no type model or cache.
    uuid = await entity_resolver.resolve(name, entity_type, doc_id, description="")
    resolved = ResolvedEntity(uuid, entity_type, name)
    if bindings is not None:
        key = f"legacy:{entity_type}:{name.casefold()}"
        bindings.entities[key] = {"name": name, "type": entity_type}
        bindings.resolved[key] = resolved
    return resolved


async def _process_extraction(doc_id: int, doc_node_id: str, doc_type: str, extracted: dict, *, bindings=None):
    """One document-local map across enhanced and typed metadata processors."""
    bindings = bindings or DocumentBindings(doc_id, extracted, "", entity_resolver)
    await bindings.resolve_all()
    token = _document_bindings.set(bindings)
    try:
        for entity_id, entity in bindings.entities.items():
            resolved = bindings.resolved[entity_id]
            await _create_relationship(doc_node_id, "Document", resolved, resolved.entity_type,
                "MENTIONS", {"source_doc": doc_id, "confidence": entity.get("confidence", 0),
                             "evidence_json": _json.dumps(entity.get("evidence") or []),
                             "type_assessment_json": _json.dumps(entity.get("type_assessment") or {})})
        processors = {"medical_lab": _process_medical, "financial_invoice": _process_financial,
                      "legal_contract": _process_contract, "insurance": _process_insurance,
                      "government_tax": _process_tax, "military": _process_military,
                      "property_home": _process_property}
        await processors.get(doc_type, _process_generic)(doc_id, doc_node_id, extracted, {"source_doc": doc_id})
    finally:
        _document_bindings.reset(token)


def _metadata_field_support(data, field, source_props):
    """Carry only this field's exact current-source quotes into its role edge."""
    from app.entity_policy import verified_spans
    bindings = _document_bindings.get()
    value = data.get(field)
    if (bindings is None or not bindings.source or not isinstance(value, str)
            or source_props.get("source_doc") != bindings.doc_id):
        return source_props
    spans = []
    for evidence in (data.get("metadata_evidence") or {}).values():
        for span in verified_spans(value, evidence.get(field), bindings.source):
            exact = {key: span[key] for key in ("start", "end", "quote")}
            if exact not in spans:
                spans.append(exact)
    return {**source_props, "evidence_spans": spans} if spans else source_props


_PARTY = {"Person", "Organization"}
_PLACE = {"Location", "Address", "Organization"}


async def _link(doc_id, doc_node_id, name, entity_type, rel_type, props, allowed_types=None):
    """Resolve a valid named value and link it from the document; returns the entity or ""."""
    if not name or not _is_valid_entity_name(name):
        return ""
    entity = await _resolve_entity(name, entity_type, doc_id, allowed_types=allowed_types)
    if entity:
        await _create_relationship(doc_node_id, "Document", entity, entity_type, rel_type, props)
    return entity


async def _attach(doc_node_id, label, node_props, props, rel_type="CONTAINS_RESULT"):
    """Create a document-owned node and link it from the document.

    A record node gets a `display_name`, and a vector once the document's other vectors are
    stored (`_store_entity_embeddings`). Its `name` stays unset, so identity matching never sees it.
    """
    name = record_display_name(label, node_props)
    uuid = await graph_store.create_node(label, {**node_props, "display_name": name} if name else node_props)
    await _create_relationship(doc_node_id, "Document", uuid, label, rel_type, props)
    bindings = _document_bindings.get()
    if name and bindings is not None:
        bindings.records.append((uuid, name, label, record_description(label, node_props)))
    return uuid


async def _process_medical(doc_id, doc_node_id, data, source_props):
    patient = await _link(doc_id, doc_node_id, data.get("patient_name"), "Person", "PATIENT_OF", source_props, {"Person"})
    await _link(doc_id, doc_node_id, data.get("provider"), "Organization", "PROVIDER_FOR",
                _metadata_field_support(data, "provider", source_props), _PARTY)
    await _link(doc_id, doc_node_id, data.get("ordering_physician"), "Person", "AUTHORED_BY", source_props, {"Person"})

    for test in (data.get("tests") or []):
        if not isinstance(test, dict) or not test.get("name"):
            continue
        # A null (unquoted), bool or non-numeric model confidence counts as missing.
        raw_confidence = test.get("confidence")
        try:
            test_confidence = float(raw_confidence)
        except (TypeError, ValueError):
            test_confidence = 1.0
        if isinstance(raw_confidence, bool) or not math.isfinite(test_confidence):
            test_confidence = 1.0
        if test_confidence < CONFIDENCE_THRESHOLD:
            logger.debug(f"Skipping low-confidence test result: {test.get('name')} (conf={test_confidence})")
            continue
        await _attach(doc_node_id, "MedicalResult", {
            "test_name": test.get("name", ""),
            "value": str(test.get("value", "")),
            "unit": test.get("unit", "") or "",
            "reference_range": test.get("reference_range", "") or "",
            "flag": test.get("flag", "") or "",
            "confidence": test_confidence,
        }, source_props)

    for diagnosis in (data.get("diagnoses") or []):
        condition = await _link(doc_id, doc_node_id, diagnosis, "Condition", "DIAGNOSED_WITH", source_props, {"Condition"})
        if condition and patient:
            await _create_relationship(patient, "Person", condition, "Condition", "HAS_CONDITION", source_props)


async def _process_financial(doc_id, doc_node_id, data, source_props):
    await _link(doc_id, doc_node_id, data.get("vendor"), "Organization", "INVOICED_BY", source_props, _PARTY)
    amount = data.get("total_amount")
    if amount is not None:
        await _attach(doc_node_id, "FinancialItem", {
            "type": "invoice",
            "amount": str(amount),
            "date": data.get("date", "") or "",
            "reference_number": data.get("invoice_number", "") or "",
            "currency": data.get("currency", "USD") or "USD",
            "payment_status": data.get("payment_status", "") or "",
        }, source_props)


async def _process_contract(doc_id, doc_node_id, data, source_props):
    """Process contract with specific relationship types (PARTY_TO, CONTRACTED_WITH)."""
    for party in (data.get("parties") or []):
        if not isinstance(party, dict):
            continue
        name = coerce_text(party.get("name"))
        is_org = any(w in name.lower() for w in ["inc", "llc", "corp", "company", "ltd", "agency", "dept", "department"])
        role = coerce_text(party.get("role", "")).lower()
        rel_type = "CONTRACTED_WITH" if "sign" in role or "execute" in role or "enter" in role else "PARTY_TO"
        await _link(doc_id, doc_node_id, name, "Organization" if is_org else "Person", rel_type, source_props, _PARTY)

    await _attach(doc_node_id, "Contract", {
        "type": data.get("contract_type", "") or "",
        "effective_date": data.get("effective_date", "") or "",
        "expiration_date": data.get("expiration_date", "") or "",
        "terms_summary": data.get("terms_summary", "") or "",
        "renewal_info": data.get("renewal_info", "") or "",
    }, source_props)


async def _process_insurance(doc_id, doc_node_id, data, source_props):
    await _link(doc_id, doc_node_id, data.get("provider"), "Organization", "PROVIDER_FOR",
                _metadata_field_support(data, "provider", source_props), _PARTY)
    await _link(doc_id, doc_node_id, data.get("policyholder"), "Person", "COVERS", source_props, _PARTY)
    await _attach(doc_node_id, "InsurancePolicy", {
        "policy_number": data.get("policy_number", "") or "",
        "provider": data.get("provider", "") or "",
        "coverage_type": data.get("coverage_type", "") or "",
        "premium": str(data.get("premium", "")) if data.get("premium") else "",
        "effective_date": data.get("effective_date", "") or "",
        "expiration_date": data.get("expiration_date", "") or "",
    }, source_props)


async def _process_tax(doc_id, doc_node_id, data, source_props):
    await _link(doc_id, doc_node_id, data.get("filer_name"), "Person", "AUTHORED_BY", source_props, _PARTY)
    await _link(doc_id, doc_node_id, data.get("preparer"), "Person", "PREPARED_BY", source_props, _PARTY)
    await _attach(doc_node_id, "FinancialItem", {
        "type": data.get("form_type", "tax") or "tax",
        "amount": str(data.get("total_income", "")) if data.get("total_income") else "",
        "date": data.get("tax_year", "") or "",
        "reference_number": data.get("form_type", "") or "",
        "filing_status": data.get("filing_status", "") or "",
        "tax_owed": str(data.get("tax_owed", "")) if data.get("tax_owed") else "",
        "tax_paid": str(data.get("tax_paid", "")) if data.get("tax_paid") else "",
    }, source_props)


async def _process_property(doc_id, doc_node_id, data, source_props):
    address = data.get("property_address")
    if isinstance(address, list) and address and all(item == address[0] for item in address):
        address = address[0]
    if address and not isinstance(address, str):
        # Part of an address can match another unit. A null part can be a value validation or reconciliation dropped.
        logger.warning("Doc %s: property_address is not one text (%s, %d values); no Address stored", doc_id,
                       type(address).__name__, len(address) if isinstance(address, (list, dict)) else 1)
    elif address and _is_valid_entity_name(address):
        await _attach(doc_node_id, "Address", {"full_address": address}, source_props, "LOCATED_AT")
    for party in (data.get("parties") or []):
        if not isinstance(party, dict):
            continue
        await _link(doc_id, doc_node_id, party.get("name"), "Person", "MENTIONS", source_props)


async def _process_military(doc_id, doc_node_id, data, source_props):
    """Process military documents with service-specific relationships and VA rating data."""
    person = await _link(doc_id, doc_node_id, data.get("service_member"), "Person", "SERVICE_RECORD_OF", source_props, {"Person"})
    await _link(doc_id, doc_node_id, data.get("branch"), "Organization", "BRANCH_OF_SERVICE", source_props, {"Organization"})
    await _link(doc_id, doc_node_id, data.get("unit"), "Organization", "ASSIGNED_TO", source_props, {"Organization"})
    await _link(doc_id, doc_node_id, data.get("base"), "Location", "STATIONED_AT", source_props, _PLACE)

    for rating in (data.get("disability_ratings") or []):
        if not isinstance(rating, dict):
            continue
        condition = rating.get("condition", "")
        percentage = rating.get("percentage", "")
        if not condition:
            continue
        await _attach(doc_node_id, "MedicalResult", {
            "test_name": condition,
            "value": str(percentage) + "%" if percentage else "",
            "unit": "percent",
            "reference_range": "",
            "flag": rating.get("status", ""),
            "effective_date": rating.get("effective_date", ""),
            "confidence": 1.0,
        }, source_props)
        if person and _is_valid_entity_name(condition):
            condition_uuid = await _resolve_entity(condition, "Condition", doc_id, allowed_types={'Condition'})
            if condition_uuid:
                await _create_relationship(
                    person, "Person", condition_uuid, "Condition", "HAS_CONDITION",
                    {**source_props, "rating": str(percentage), "effective_date": rating.get("effective_date", "")})

    combined = data.get("combined_rating")
    if combined:
        combined_uuid = await _attach(doc_node_id, "MedicalResult", {
            "test_name": "Combined VA Disability Rating",
            "value": str(combined) + "%",
            "unit": "percent",
            "effective_date": data.get("combined_rating_effective_date", ""),
            "flag": "permanent_and_total" if data.get("permanent_and_total") else "",
            "confidence": 1.0,
        }, source_props)
        if person:
            await _create_relationship(
                person, "Person", combined_uuid, "MedicalResult", "RATED_AT",
                {**source_props, "combined_rating": str(combined),
                 "effective_date": data.get("combined_rating_effective_date", "")})

    for cond in (data.get("conditions") or []):
        name = cond.get("name") if isinstance(cond, dict) else cond
        condition = await _link(doc_id, doc_node_id, name, "Condition", "DIAGNOSED_WITH", source_props, {"Condition"})
        if condition and person:
            status = cond.get("status", "") if isinstance(cond, dict) else ""
            await _create_relationship(person, "Person", condition, "Condition", "HAS_CONDITION",
                                       {**source_props, "status": status})

    for benefit in (data.get("benefits") or []):
        if not isinstance(benefit, dict):
            continue
        benefit_type = benefit.get("benefit_type", "")
        if not benefit_type:
            continue
        await _attach(doc_node_id, "InsurancePolicy", {
            "policy_number": "",
            "provider": "Department of Veterans Affairs",
            "coverage_type": benefit_type,
            "effective_date": benefit.get("effective_date", ""),
            "eligibility": benefit.get("eligibility", ""),
        }, source_props)

    for org in (data.get("organizations") or []):
        name = coerce_text(org.get("name") if isinstance(org, dict) else org)
        await _link(doc_id, doc_node_id, name, "Organization", "MENTIONS", source_props)

    for loc in (data.get("locations") or []):
        name = coerce_text(loc.get("name") if isinstance(loc, dict) else loc)
        if _is_full_address(name):
            continue
        context = coerce_text(loc.get("context", "mentioned")).lower() if isinstance(loc, dict) else "mentioned"
        rel_type = "DEPLOYED_TO" if "deploy" in context else "STATIONED_AT" if "station" in context else "LOCATED_AT"
        await _link(doc_id, doc_node_id, name, "Location", rel_type, source_props, _PLACE)


async def _process_generic(doc_id, doc_node_id, data, source_props):
    """Legacy people/org metadata; 3-pass all_entities already produced MENTIONS edges."""
    if data.get("all_entities"):
        return
    for key, entity_type in (("people", "Person"), ("organizations", "Organization")):
        for item in (data.get(key) or []):
            name = coerce_text(item.get("name") if isinstance(item, dict) else item)
            if not name or not _is_valid_entity_name(name):
                continue
            if isinstance(item, dict):
                confidence = float(item.get("confidence", 1.0))
                if confidence < CONFIDENCE_THRESHOLD:
                    logger.debug(f"Skipping low-confidence {entity_type}: {name} (conf={confidence})")
                    continue
            await _link(doc_id, doc_node_id, name, entity_type, "MENTIONS", source_props)


def _extract_date(doc: dict, extracted: dict) -> str:
    """Extract the primary date for document node properties."""
    for key in ("date", "effective_date"):
        if extracted.get(key):
            return str(extracted[key])
    created = doc.get("created")
    if created:
        return str(created)[:10]
    return ""


def report_document_result(progress_callback, result, title):
    """Only the progress log needs titles and link counts. Keep the stored task result compact."""
    relationships = result.pop("_relationships", 0)
    if progress_callback:
        progress_callback("result", {**result, "title": title, "relationships": relationships})


async def _process_document_batch(docs, force_ids, progress_callback, cancel_event, skip_tag_ids):
    # Consume in input order without creating a suspended asyncio task per archive document.
    remaining = enumerate(docs)
    results = [None] * len(docs)

    async def worker():
        for index, doc in remaining:
            doc_id = doc["id"]
            title = doc.get("title") or f"Document {doc_id}"
            if cancel_event.is_set():
                result = {"doc_id": doc_id, "status": "skipped", "reason": "cancelled"}
            else:
                if progress_callback:
                    progress_callback("current", {"doc_id": doc_id, "title": title})
                try:
                    result = await process_document(doc, force=doc_id in force_ids, skip_tag_ids=skip_tag_ids)
                except Exception as exc:
                    logger.exception("Unexpected error processing document %s", doc_id)
                    result = {"doc_id": doc_id, "status": "error", "error": str(exc)}
            report_document_result(progress_callback, result, title)
            results[index] = result

    # Stop admitting work and finish all writes even if shutdown cancels the owner more than once.
    concurrency = min(len(docs), max(1, settings.max_concurrent_docs))
    pending = asyncio.gather(*(worker() for _ in range(concurrency)))
    try:
        await asyncio.shield(pending)
    except asyncio.CancelledError:
        cancel_event.set()
        while not pending.done():
            try:
                await asyncio.shield(pending)
            except asyncio.CancelledError:
                pass
        raise
    return results


async def _ingest_documents(*, force=False, progress_callback=None, cancel_event=None):
    cancel_event = cancel_event or asyncio.Event()
    start_time = time.time()
    scan_started_at = datetime.now(timezone.utc)
    last_sync = await embeddings_store.get_last_sync()
    try:
        skip_tag_ids = await paperless_client.get_skip_tag_ids(refresh=True, cancel_event=cancel_event)
        # One complete snapshot serves deletion detection, interrupted replacements across stores
        # and the documents modified since the checkpoint.
        all_docs = await paperless_client.get_all_documents(cancel_event=cancel_event)
    except ListingCancelled:
        # Cancel ended the listing, so nothing is selected: the usual cancelled result follows.
        skip_tag_ids, docs, force_ids, deleted_ids, held, held_ids, deferred_ids = set(), [], set(), set(), [], set(), set()
    else:
        indexable, held = paperless_client.partition_indexable_documents(all_docs, skip_tag_ids)
        current = {int(doc["id"]): doc for doc in indexable}
        graph_ids = await graph_store.get_all_document_ids()
        embedding_ids = await embeddings_store.get_document_embedding_ids()
        hash_ids = await embeddings_store.get_document_hash_ids()
        complete_ids = graph_ids & embedding_ids & hash_ids
        missing_ids = set(current) - complete_ids
        fingerprints = await embeddings_store.get_ingestion_fingerprints()
        changed_index_ids = {doc_id for doc_id, doc in current.items()
                             if fingerprints.get(doc_id) != PaperlessClient.ingestion_fingerprint(doc)}
        changed_ids = {doc_id for doc_id, doc in current.items() if _modified_after(doc, last_sync)}
        selected_ids = set(current) if force else (changed_ids | missing_ids | changed_index_ids) & set(current)
        deferred_ids = set()
        if not force and selected_ids:
            deferred_ids = deferred_extraction_ids(
                await embeddings_store.get_extraction_failures(), {i: current[i] for i in selected_ids})
            selected_ids -= deferred_ids
        docs = [current[doc_id] for doc_id in sorted(selected_ids)]
        force_ids = selected_ids if force else missing_ids
        deleted_ids = (graph_ids | embedding_ids | hash_ids) - set(current)
        held_ids = {int(doc["id"]) for doc in held}

    if progress_callback:
        progress_callback("init", {"total_docs": len(docs) + len(deleted_ids)})
    results = await _process_document_batch(docs, force_ids, progress_callback, cancel_event, skip_tag_ids)
    deleted_count = 0
    for doc_id in sorted(deleted_ids):
        title = f"Removing stale document #{doc_id}"
        if cancel_event.is_set():
            result = {"doc_id": doc_id, "status": "skipped", "reason": "cancelled"}
        else:
            if progress_callback:
                progress_callback("current", {"doc_id": doc_id, "title": title})
            try:
                result = await purge_stale_document(doc_id, held=doc_id in held_ids, skip_tag_ids=skip_tag_ids)
                deleted_count += result["status"] == "processed"
            except Exception as exc:
                logger.exception("Failed to purge stale document %s", doc_id)
                result = {"doc_id": doc_id, "status": "error", "error": str(exc)}
        results.append(result)
        report_document_result(progress_callback, result, title)

    errors = sum(result["status"] == "error" for result in results)
    processed = sum(result["status"] == "processed" for result in results) - deleted_count
    postprocess_errors = []
    if force and processed and not cancel_event.is_set():
        try:
            resolution = await entity_resolver.resolve_all_entities()
            if not isinstance(resolution, dict):
                raise ValueError("Entity resolution returned no completion report")
            postprocess_errors.extend(str(error) for error in resolution.get("errors", []))
        except Exception as exc:
            logger.exception("Reindex post-processing failed")
            postprocess_errors.append(str(exc))
    errors += len(postprocess_errors)
    cancelled = cancel_event.is_set()
    checkpoint_advanced = not cancelled and errors == 0
    if checkpoint_advanced:
        # A completion-time watermark loses changes made while scanning.
        await embeddings_store.set_last_sync(scan_started_at)
    elapsed = time.time() - start_time
    skipped = sum(result["status"] == "skipped" for result in results)
    entity_count = sum(result.get("entities_extracted", 0) for result in results if result["status"] == "processed")
    await asyncio.to_thread(invalidate_on_sync)
    return {
        "total": len(docs) + len(deleted_ids),
        "processed": processed,
        "skipped": skipped,
        "held": len(held),
        "deferred_failures": sorted(deferred_ids),
        "errors": errors,
        "deleted": deleted_count,
        "cancelled": cancelled,
        "status": "cancelled" if cancelled else ("failed" if errors else "completed"),
        "checkpoint_advanced": checkpoint_advanced,
        "scan_started_at": scan_started_at.isoformat(),
        "previous_checkpoint": last_sync.isoformat() if last_sync else None,
        "elapsed_seconds": round(elapsed, 1),
        "docs_per_minute": round(processed / (elapsed / 60), 1) if elapsed > 0 else 0,
        "avg_entities_per_doc": round(entity_count / processed, 1) if processed else 0,
        "postprocess_errors": postprocess_errors,
        "results": results,
    }


async def sync_documents(progress_callback=None, cancel_event=None):
    """Incremental scan with complete-store reconciliation and retryable markers."""
    return await _ingest_documents(progress_callback=progress_callback, cancel_event=cancel_event)


async def reindex_all(progress_callback=None, cancel_event=None):
    """Prepare and replace every source document without clearing usable data."""
    return await _ingest_documents(force=True, progress_callback=progress_callback, cancel_event=cancel_event)


async def reindex_document(doc_id: int):
    """Force preparation before replacing a single document's usable index."""
    doc = await paperless_client.get_document(doc_id)
    return await process_document(doc, force=True)
