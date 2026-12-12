"""Event contract for the synthetic claim-status event stream.

This module is deliberately dependency-free (standard library only). The same
validation rules are used by:

* the pure-Python fallback demo (``fallback_demo.py``), which runs anywhere;
* the PySpark Structured Streaming job (``streaming_job.py``), which builds
  its explicit ``StructType`` from the field list defined here and mirrors
  these reason codes in Spark SQL expressions.

Keeping one contract in one place is the point: batch, streaming, and test
code can never drift apart on what "valid" means.

All data is synthetic. Member and provider identifiers are generated tokens
(``MBR-...`` / ``PRV-...``); no real PHI exists anywhere in this project.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

# --------------------------------------------------------------------------
# Contract
# --------------------------------------------------------------------------

EVENT_TYPES = (
    "CLAIM_SUBMITTED",
    "CLAIM_PENDED",
    "CLAIM_ADJUDICATED",
    "CLAIM_PAID",
    "CLAIM_DENIED",
)

SOURCE_SYSTEMS = (
    "claims_gateway",
    "adjudication_engine",
    "payment_service",
)

# Schema v1 fields, in order. (name, kind) where kind is one of
# "string" | "double" | "int" | "timestamp".
SCHEMA_V1_FIELDS = (
    ("event_id", "string"),
    ("claim_id", "string"),
    ("member_id", "string"),
    ("provider_id", "string"),
    ("event_type", "string"),
    ("event_timestamp", "timestamp"),
    ("source_system", "string"),
    ("amount_usd", "double"),
    ("schema_version", "int"),
)

# Schema v2 (appears mid-stream, from micro-batch 4 in the demo data) adds
# two nullable fields. Old producers keep sending v1; the consumer must
# accept both without a restart or a failed parse. That is the schema
# evolution scenario this project demonstrates.
SCHEMA_V2_ADDED_FIELDS = (
    ("submission_channel", "string"),   # EDI | PORTAL | API
    ("denial_reason_code", "string"),   # populated only for CLAIM_DENIED
)

ALL_FIELDS = SCHEMA_V1_FIELDS + SCHEMA_V2_ADDED_FIELDS

SUBMISSION_CHANNELS = ("EDI", "PORTAL", "API")
DENIAL_REASON_CODES = ("CO-11", "CO-16", "CO-97", "CO-197")

# --------------------------------------------------------------------------
# Dead-letter reason codes
# --------------------------------------------------------------------------

INVALID_JSON = "INVALID_JSON"
MISSING_EVENT_ID = "MISSING_EVENT_ID"
MISSING_CLAIM_ID = "MISSING_CLAIM_ID"
MISSING_EVENT_TYPE = "MISSING_EVENT_TYPE"
UNKNOWN_EVENT_TYPE = "UNKNOWN_EVENT_TYPE"
INVALID_EVENT_TIMESTAMP = "INVALID_EVENT_TIMESTAMP"
NEGATIVE_AMOUNT = "NEGATIVE_AMOUNT"
INVALID_AMOUNT = "INVALID_AMOUNT"
UNKNOWN_SOURCE_SYSTEM = "UNKNOWN_SOURCE_SYSTEM"


def parse_timestamp(value):
    """Parse an ISO-8601 timestamp to an aware UTC datetime, or return None."""
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def validate_event(raw):
    """Validate one raw event payload.

    Parameters
    ----------
    raw : str | dict
        The raw Kafka message value (a JSON string) or an already-parsed dict.

    Returns
    -------
    (event, reason_code, reason_detail)
        On success: ``(normalized_event_dict, None, None)``.
        On failure: ``(None, REASON_CODE, human_readable_detail)`` — the
        caller routes the raw payload to the dead-letter path with the code.

    Normalization rules (schema evolution handling):
    * v1 events (no ``submission_channel`` / ``denial_reason_code``) are
      accepted; the v2 fields are filled with ``None``.
    * Unknown extra fields are ignored by the typed layer but preserved in
      bronze, so a producer adding a field never breaks the consumer.
    * ``schema_version`` defaults to 1 when absent.
    """
    if isinstance(raw, str):
        try:
            event = json.loads(raw)
        except (json.JSONDecodeError, ValueError) as exc:
            return None, INVALID_JSON, f"payload is not valid JSON: {exc}"
        if not isinstance(event, dict):
            return None, INVALID_JSON, "payload is valid JSON but not an object"
    elif isinstance(raw, dict):
        event = dict(raw)
    else:
        return None, INVALID_JSON, f"unsupported payload type: {type(raw).__name__}"

    event_id = event.get("event_id")
    if not event_id or not isinstance(event_id, str):
        return None, MISSING_EVENT_ID, "event_id is missing or not a string"

    claim_id = event.get("claim_id")
    if not claim_id or not isinstance(claim_id, str):
        return None, MISSING_CLAIM_ID, "claim_id is missing or not a string"

    event_type = event.get("event_type")
    if not event_type:
        return None, MISSING_EVENT_TYPE, "event_type is missing"
    if event_type not in EVENT_TYPES:
        return None, UNKNOWN_EVENT_TYPE, f"event_type {event_type!r} is not in the contract"

    event_ts = parse_timestamp(event.get("event_timestamp"))
    if event_ts is None:
        return None, INVALID_EVENT_TIMESTAMP, (
            f"event_timestamp {event.get('event_timestamp')!r} is not ISO-8601"
        )

    source_system = event.get("source_system")
    if source_system is not None and source_system not in SOURCE_SYSTEMS:
        return None, UNKNOWN_SOURCE_SYSTEM, f"source_system {source_system!r} is not recognized"

    amount = event.get("amount_usd")
    if amount is not None:
        if isinstance(amount, bool) or not isinstance(amount, (int, float)):
            return None, INVALID_AMOUNT, f"amount_usd {amount!r} is not numeric"
        if amount < 0:
            return None, NEGATIVE_AMOUNT, f"amount_usd {amount} is negative"

    # --- schema evolution: fill v2 fields with None for v1 producers -------
    normalized = {name: event.get(name) for name, _kind in ALL_FIELDS}
    normalized["event_timestamp"] = event_ts.isoformat().replace("+00:00", "Z")
    normalized["schema_version"] = int(event.get("schema_version") or 1)
    normalized["amount_usd"] = float(amount) if amount is not None else None
    return normalized, None, None
