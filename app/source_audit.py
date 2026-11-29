"""Native source-audit decision protocol, separate from factual source validation.

The model's explanation is transient editor input. Neither it nor these checks
certifies a fact; original references and the finalizer's other gates still apply.
"""
import difflib
import json


FACETS = ('subject', 'predicate', 'record_role', 'conditions', 'temporal', 'comparison')
CORE_FACETS = frozenset(FACETS[:3])
CHECK_STATUSES = ('supported', 'not_established', 'contradicted', 'not_applicable')
VERDICTS = ('supported', 'unsupported', 'missing', 'conflicting')
SCOPES = ('historical', 'documented', 'current', 'none')
ASSERTIONS = ('source_observation', 'retrieved_comparison', 'present_world', 'none')
VALID_TEMPORAL_PAIRS = frozenset({
    ('historical', 'source_observation'), ('none', 'source_observation'),
    ('none', 'none'), ('documented', 'retrieved_comparison'),
    ('current', 'present_world'),
})


def metadata_rejections(row):
    """Contract coherence only; references and factual support remain separate gates."""
    pair = (row['temporal_scope'], row['temporal_assertion'])
    reasons = [] if pair in VALID_TEMPORAL_PAIRS else ['semantic_temporal']
    compared = row['comparison_document_ids']
    active = (row['comparison_scope'] is not None or compared
              or row['temporal_scope'] == 'documented'
              or row['temporal_assertion'] == 'retrieved_comparison')
    if active and (pair != ('documented', 'retrieved_comparison')
                   or row['comparison_scope'] != 'retrieved_documents'
                   or not compared or not all(type(doc) is int for doc in compared)):
        reasons.append('semantic_comparison')
    return reasons


AUDIT_BATCH_SIZE = 4
MAX_BASIS_CHARS = 1200
MAX_ASSUMPTIONS = 6
MAX_ASSUMPTION_CHARS = 240
PROTOCOL_ERRORS = frozenset({
    'invalid_json', 'duplicate_key', 'invalid_object', 'invalid_assessments',
    'invalid_assessment', 'invalid_unit_ids', 'invalid_source_basis',
    'invalid_checks', 'invalid_assumptions', 'invalid_references',
    'invalid_temporal_metadata', 'invalid_status', 'unknown_source_handle', 'inconsistent_scope_checks',
})


class SourceAuditProtocolError(ValueError):
    def __init__(self, reason):
        self.reason = reason if reason in PROTOCOL_ERRORS else 'invalid_assessment'
        super().__init__(self.reason)


def response_format(unit_ids, *, reference_schema=None):
    """One schema for every audit request of an answer: a changed format invalidates the provider's
    prompt cache. parse_decisions enforces each request's exact unit ids and count."""
    properties = {
        'unit_id': {'type': 'string'},
        'source_basis': {'type': 'string', 'minLength': 1, 'maxLength': MAX_BASIS_CHARS,
                         'description': 'Briefly state what the original sources establish about this assertion, including relevant field roles, selected options and action stage. Do not defend the candidate or supply new evidence.'},
        'checks': {'type': 'object', 'additionalProperties': False, 'required': list(FACETS),
                   'properties': {facet: {'type': 'string', 'enum': list(CHECK_STATUSES[:-1] if facet in CORE_FACETS else CHECK_STATUSES)}
                                  for facet in FACETS}},
        'unresolved_assumptions': {'type': 'array', 'maxItems': MAX_ASSUMPTIONS,
                                   'items': {'type': 'string', 'minLength': 1, 'maxLength': MAX_ASSUMPTION_CHARS},
                                   'description': 'Any inference required to make the assertion true that the source does not establish. Empty only if none.'},
        'references': {'type': 'array',
                       'description': 'Passages that directly establish or contradict an asserted fact. For a first, latest or only occurrence, cite the record of the occurrence and any passage directly contradicting it. A document checked solely to rule out another occurrence belongs only in comparison_document_ids unless the unit specifically asserts what that document says. Cite every side of an asserted change or contrast.',
                       'items': reference_schema if reference_schema is not None else
                      {'type': 'object', 'additionalProperties': False,
                       'required': ['span_id'], 'properties': {'span_id': {'type': 'string'}}}},
        'temporal_scope': {'type': 'string', 'enum': list(SCOPES)},
        'temporal_assertion': {'type': 'string', 'enum': list(ASSERTIONS),
                               'description': 'source_observation reports what an original records, with or without a date; none is a non-temporal assertion without source-report framing. Neither proves present-world validity.'},
        'comparison_scope': {'type': ['string', 'null'], 'enum': ['retrieved_documents', None]},
        'comparison_document_ids': {'type': 'array', 'items': {'type': 'integer'},
                                    'description': 'Documents examined for this retrieved comparison, including cited documents and alternatives ruled out. Empty for other assertions.'},
        'status': {'type': 'string', 'enum': list(VERDICTS)},
    }
    return {'type': 'json_schema', 'json_schema': {
        'name': 'source_audit_decisions', 'strict': True,
        'schema': {'type': 'object', 'additionalProperties': False, 'required': ['assessments'],
                   'properties': {'assessments': {'type': 'array', 'minItems': 1,
                                  'maxItems': max(len(unit_ids), AUDIT_BATCH_SIZE), 'items': {'type': 'object',
                                  'additionalProperties': False, 'required': list(properties),
                                  'properties': properties}}}},
    }}


def _require(condition, reason):
    if not condition:
        raise SourceAuditProtocolError(reason)


def _bounded_text(value, limit):
    return isinstance(value, str) and bool(value.strip()) and len(value) <= limit


def unknown_handle_class(handle, allowed):
    """Content-free shape of an unknown handle relative to the offered ones, for logs."""
    if any(span_id.startswith(handle) for span_id in allowed):
        return 'truncated'
    if any(handle.startswith(span_id) for span_id in allowed):
        return 'extended'
    if any(span_id.split(':')[:2] == handle.split(':')[:2] for span_id in allowed):
        return 'same_chunk'
    if any(difflib.SequenceMatcher(None, handle, span_id).ratio() >= 0.9 for span_id in allowed):
        return 'near_miss'
    return 'other'


def parse_decisions(text, unit_ids, *, allowed_span_ids=None, source_scope=None,
                    reject_unknown_handle_units=False, unknown_handle_misses=None):
    """Reject malformed protocols; downgrade semantic inconsistency without retry.

    An unknown handle rejects the batch, unless reject_unknown_handle_units makes it
    reject only its own unit, which can then never be supported."""
    def unique_object(pairs):
        result = {}
        for key, value in pairs:
            _require(key not in result, 'duplicate_key')
            result[key] = value
        return result

    try:
        raw = json.loads(text, object_pairs_hook=unique_object)
    except SourceAuditProtocolError:
        raise
    except (ValueError, TypeError, RecursionError):
        raise SourceAuditProtocolError('invalid_json') from None
    _require(isinstance(raw, dict) and set(raw) == {'assessments'}, 'invalid_object')
    rows = raw['assessments']
    _require(isinstance(rows, list), 'invalid_assessments')
    expected_keys = set(response_format(unit_ids)['json_schema']['schema']['properties']['assessments']['items']['required'])
    normalized, seen = [], []
    for row in rows:
        _require(isinstance(row, dict) and set(row) == expected_keys, 'invalid_assessment')
        unit_id = row['unit_id']
        _require(isinstance(unit_id, str) and unit_id in unit_ids and unit_id not in seen, 'invalid_unit_ids')
        seen.append(unit_id)
        _require(_bounded_text(row['source_basis'], MAX_BASIS_CHARS), 'invalid_source_basis')
        checks = row['checks']
        _require(isinstance(checks, dict) and set(checks) == set(FACETS), 'invalid_checks')
        _require(all(isinstance(value, str) and value in CHECK_STATUSES
                     and not (facet in CORE_FACETS and value == 'not_applicable')
                     for facet, value in checks.items()), 'invalid_checks')
        assumptions = row['unresolved_assumptions']
        _require(isinstance(assumptions, list) and len(assumptions) <= MAX_ASSUMPTIONS
                 and all(_bounded_text(value, MAX_ASSUMPTION_CHARS) for value in assumptions), 'invalid_assumptions')
        refs = row['references']
        resolution = None
        if source_scope is not None:
            from app.source_scopes import SourceScopeError
            try:
                resolution = source_scope.resolve(refs)
                refs = row['references'] = resolution.references
            except SourceScopeError:
                raise SourceAuditProtocolError('invalid_references') from None
        _require(isinstance(refs, list) and all(isinstance(ref, dict) and set(ref) == {'span_id'}
                 and isinstance(ref['span_id'], str) and bool(ref['span_id']) for ref in refs), 'invalid_references')
        unknown = [ref['span_id'] for ref in refs
                   if allowed_span_ids is not None and ref['span_id'] not in allowed_span_ids]
        if unknown_handle_misses is not None:
            unknown_handle_misses.extend(unknown_handle_class(handle, allowed_span_ids) for handle in unknown)
        _require(not unknown or reject_unknown_handle_units, 'unknown_source_handle')
        _require(isinstance(row['temporal_scope'], str) and row['temporal_scope'] in SCOPES
                 and isinstance(row['temporal_assertion'], str) and row['temporal_assertion'] in ASSERTIONS
                 and row['comparison_scope'] in ('retrieved_documents', None)
                 and isinstance(row['comparison_document_ids'], list)
                 and all(type(doc) is int for doc in row['comparison_document_ids']), 'invalid_temporal_metadata')
        _require(isinstance(row['status'], str) and row['status'] in VERDICTS, 'invalid_status')
        if (checks['comparison'] == 'not_applicable' and row['comparison_scope'] is None
                and row['temporal_scope'] == 'historical'
                and row['temporal_assertion'] == 'source_observation'):
            # Inert metadata cannot turn a historical observation into a comparison.
            row['comparison_document_ids'] = []
        reasons = ['semantic_' + facet for facet in FACETS
                   if checks[facet] in ('not_established', 'contradicted')]
        if assumptions:
            reasons.append('semantic_assumptions')
        if unknown:
            reasons.append('unknown_source_handle')
        if (checks['temporal'] == 'not_applicable'
                and (row['temporal_scope'] != 'none'
                     or row['temporal_assertion'] not in {'none', 'source_observation'})):
            reasons.append('semantic_temporal')
        if (checks['comparison'] == 'not_applicable'
                and (row['temporal_scope'] == 'documented' or row['temporal_assertion'] == 'retrieved_comparison'
                     or row['comparison_scope'] is not None or row['comparison_document_ids'])):
            reasons.append('semantic_comparison')
        reasons.extend(reason for reason in metadata_rejections(row) if reason not in reasons)
        normalized.append({
            **{key: row[key] for key in ('unit_id', 'references', 'temporal_scope', 'temporal_assertion',
                                        'comparison_scope', 'comparison_document_ids')},
            'status': 'unsupported' if row['status'] == 'supported' and reasons else row['status'],
            'model_status': row['status'],
            'semantic_decision': {'checks': dict(checks), 'rejection_reasons': reasons,
                                  'source_basis': row['source_basis'], 'unresolved_assumptions': list(assumptions)},
        })
        if resolution is not None:
            normalized[-1]['semantic_decision']['reference_scope_resolution'] = resolution.receipt
    _require(set(seen) == set(unit_ids), 'invalid_unit_ids')
    return {'assessments': normalized}


def validate_scope_consistency(parsed):
    """Allow bounded metadata correction only when no semantic rejection can reroll."""
    rows = parsed['assessments']
    for row in rows:
        semantic = row['semantic_decision']
        if (row['model_status'] != 'supported' or semantic['unresolved_assumptions']
                or any(value in {'not_established', 'contradicted'} for value in semantic['checks'].values())):
            return
    for row in rows:
        semantic = row['semantic_decision']
        if metadata_rejections(row) or any(semantic['checks'][facet] == 'not_applicable'
               and 'semantic_' + facet in semantic['rejection_reasons']
               for facet in ('temporal', 'comparison')):
            raise SourceAuditProtocolError('inconsistent_scope_checks')
