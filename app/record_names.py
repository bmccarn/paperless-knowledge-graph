"""Display names for record nodes. Pure functions: no clients, no I/O.

Five labels carry typed fields instead of a `name`. The name built here is stored as
`display_name`, never as `name`: identity code (resolution, review, merge) reads `name`
only, so a derived label cannot make two different records match.
"""
from __future__ import annotations

RECORD_LABELS = ("MedicalResult", "FinancialItem", "InsurancePolicy", "Contract", "Address")
# Longer than any real label; a model-written field must not become a page-wide heading.
MAX_NAME = 200
_EMPTY = {"none", "null", "nan", "n/a"}
# Extra fields that describe a record but stay out of its name; embedded and searchable as text.
_DETAILS = {
    "MedicalResult": ("flag", "reference_range", "effective_date"),
    "FinancialItem": ("payment_status", "filing_status", "tax_owed", "tax_paid"),
    "InsurancePolicy": ("provider", "premium", "effective_date", "expiration_date", "eligibility"),
    "Contract": ("expiration_date", "terms_summary", "renewal_info"),
    "Address": (),
}
_NAMED = {
    "MedicalResult": ("test_name", "value", "unit"),
    "FinancialItem": ("type", "reference_number", "amount", "currency", "date"),
    "InsurancePolicy": ("policy_number", "coverage_type", "provider"),
    "Contract": ("type", "effective_date"),
    "Address": ("full_address",),
}


def _text(value) -> str:
    """A field as one line of text; a missing, boolean or placeholder value is empty."""
    if value is None or isinstance(value, (bool, dict, list)):
        return ""
    text = " ".join(str(value).split())
    return "" if text.lower() in _EMPTY else text


def record_display_name(label: str, props: dict) -> str:
    """The name for a record node, or "" when none of its naming fields has a value."""
    if label not in RECORD_LABELS:
        return ""
    f = {key: _text(props.get(key)) for key in _NAMED[label]}
    if label == "Address":
        parts = [f["full_address"]]
    elif label == "MedicalResult":
        # A value such as "70%" already carries its unit.
        value = f["value"] if f["value"].endswith("%") else f"{f['value']} {f['unit']}".strip()
        parts = [f"{f['test_name']} {value}".strip()]
    elif label == "FinancialItem":
        # A tax form stores its form type as the reference number too.
        reference = "" if f["reference_number"].casefold() == f["type"].casefold() else f["reference_number"]
        kind = f["type"][:1].upper() + f["type"][1:]
        amount = f"{f['amount']} {f['currency']}".strip() if f["amount"] else ""
        parts = [" ".join(p for p in (kind, reference) if p) or ("Financial item" if amount or f["date"] else ""),
                 amount, f["date"]]
    elif label == "InsurancePolicy":
        number = f"Policy {f['policy_number']}" if f["policy_number"] else ""
        coverage = f["coverage_type"][:1].upper() + f["coverage_type"][1:]
        parts = [number, coverage] if number else [coverage or ("Policy" if f["provider"] else ""), f["provider"]]
    else:  # Contract
        parts = [f["type"] or ("Contract" if f["effective_date"] else ""), f["effective_date"]]
    return " · ".join(part for part in parts if part)[:MAX_NAME]


def record_description(label: str, props: dict) -> str:
    """Embedding text for a record: every field it has, as `field: value`, in a fixed order."""
    if label not in RECORD_LABELS:
        return ""
    keys = [*_NAMED[label], *_DETAILS[label]]
    return "; ".join(f"{key.replace('_', ' ')}: {text}" for key in keys if (text := _text(props.get(key))))


def record_label(labels) -> str:
    """The record label among a node's labels, or ""."""
    return next((label for label in labels or [] if label in RECORD_LABELS), "")

