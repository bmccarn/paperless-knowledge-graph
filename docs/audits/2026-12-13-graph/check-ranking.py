"""Check identifiers, names, late matches, document types and freshness without model calls."""
import json
from pathlib import Path

from tests.runtime import configure_test_environment

configure_test_environment()
from app import query

# Each case supplies a query, a distractor, and a single relevant chunk.
CASES = [
    ("W-2", "Other form", "W2"),
    ("K1", "Other form", "K-1"),
    ("VA", "available", "VA"),
    ("VIN", "living", "VIN"),
    ("EIN", "being", "EIN"),
    ("IRS", "first", "IRS"),
    ("Lab", "collaboration", "lab"),
    ("car", "care", "car"),
    ("policy", "directory", "policy"),
    ("orchid", "rose", "orchid"),
    ("license", "letter", "license"),
    ("TSH", "schedule", "TSH"),
    ("QR", "label", "QR"),
    ("BX-17", "Other code", "BX17"),
    ("PO/98", "Other code", "PO98"),
    ("1099", "Other form", "1099"),
]
NAMES = [
    ("Müller", "LLER", "MÜLLER"),
    ("José", "Other name", "Jose\u0301"),
    ("青空商店", "Other merchant", "青空商店"),
    ("台北", "Other city", "台北"),
    ("София", "Other city", "София"),
    ("دبي", "Other city", "دبي"),
    ("Ελένη", "Other name", "Ελένη"),
]
TYPES = [
    ("government_tax", "first", "IRS"),
    ("registration", "living", "VIN"),
    ("medical_lab", "collaboration", "labs"),
    ("vehicle", "care", "car"),
]
FRESHNESS = ["W-2", "w2", "K-1", "K1s", "VA", "taxes", "accounts", "doctors", "premiums", "lease"]


def has_boost(engine, kind, term):
    record = {"document_id": 1, "doc_type": kind, "similarity": 0.8, "content": ""}
    ranked = engine._merge_and_rank([record], [], term)[0]
    return ranked["rerank_score"] > ranked["combined_score"]


def check_development_cases(engine):
    # Pool one passage per document. Case membership is a proxy for topical relevance.
    data = json.loads(Path("evals/reliability/question-development-r2.json").read_text())
    assert data["synthetic_only"]
    cases = data["cases"]
    documents = [doc for case in cases for doc in case["documents"]]
    assert len({doc["document_id"] for doc in documents}) == len(documents)
    results = {}
    for direction in ("asc", "desc"):
        rows = sorted(documents, key=lambda doc: doc["document_id"], reverse=direction == "desc")
        ids = [doc["document_id"] for doc in rows]
        chunks = [doc["content"] for doc in rows]
        for case in cases:
            expected = {doc["document_id"] for doc in case["documents"]}
            question = case["question"]
            passages = [ids[i] for i, _ in engine._rank_full_document_chunks(question, chunks)]
            combined = [row["document_id"] for row in engine._merge_and_rank(rows, [], question)]
            for method, order in (("passages", passages), ("combined", combined)):
                ranks = sorted(order.index(doc_id) + 1 for doc_id in expected)
                results.setdefault(f"{method} {direction}", {})[case["id"]] = ranks
    return results


def main():
    engine = object.__new__(query.QueryEngine)
    scores = {}
    for count in (1, 150):
        for label, cases in (("best", CASES), ("names", NAMES)):
            results = {}
            for term, other, match in cases:
                ranked = engine._rank_full_document_chunks(term, [other] * count + [match])
                results[term] = ranked[0][0] == count
            scores[f"{label}_of_{count + 1}"] = results

    scores["correct_type_boost"] = {term: has_boost(engine, kind, term) for kind, _, term in TYPES}
    scores["avoids_false_boost"] = {term: not has_boost(engine, kind, term) for kind, term, _ in TYPES}
    scores["requests_freshness"] = {term: engine._requires_latest_check(term) for term in FRESHNESS}
    scores["development_ranks"] = check_development_cases(engine)
    print(json.dumps(scores, indent=2))


if __name__ == "__main__":
    main()
