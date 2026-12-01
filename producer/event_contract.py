"""Validation helpers for the synthetic e-commerce event contract."""

from datetime import datetime
from typing import Any

REQUIRED_FIELDS = (
    "event_id",
    "user_id",
    "product_id",
    "category",
    "amount",
    "quantity",
    "country",
    "timestamp",
)


def validate_event(event: Any) -> tuple[bool, str | None]:
    """Return whether *event* conforms to the pipeline's JSON event contract."""
    if not isinstance(event, dict):
        return False, "event_must_be_a_json_object"

    missing = [field for field in REQUIRED_FIELDS if field not in event or event[field] is None]
    if missing:
        return False, "missing_fields:" + ",".join(missing)

    for field in ("event_id", "user_id", "product_id", "category", "country"):
        if not isinstance(event[field], str) or not event[field].strip():
            return False, f"{field}_must_be_a_non_empty_string"

    amount = event["amount"]
    if isinstance(amount, bool) or not isinstance(amount, (int, float)) or amount <= 0:
        return False, "amount_must_be_a_positive_number"

    quantity = event["quantity"]
    if isinstance(quantity, bool) or not isinstance(quantity, int) or quantity <= 0:
        return False, "quantity_must_be_a_positive_integer"

    if len(event["country"].strip()) != 2:
        return False, "country_must_be_an_iso_3166_1_alpha_2_code"

    timestamp = event["timestamp"]
    if not isinstance(timestamp, str):
        return False, "timestamp_must_be_an_iso_8601_string"
    try:
        datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
    except ValueError:
        return False, "timestamp_must_be_an_iso_8601_string"

    return True, None
