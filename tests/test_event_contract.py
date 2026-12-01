from datetime import datetime, timezone

import pytest

from producer.event_contract import validate_event
from producer.producer import generate_event


def valid_event():
    return {
        "event_id": "evt-001",
        "user_id": "USR-00001",
        "product_id": "PROD-001",
        "category": "electronics",
        "amount": 25.5,
        "quantity": 2,
        "country": "EG",
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


def test_generated_event_matches_contract():
    event = generate_event()
    is_valid, reason = validate_event(event)
    assert is_valid, reason


def test_valid_event_is_accepted():
    assert validate_event(valid_event()) == (True, None)


@pytest.mark.parametrize(
    ("field", "value", "expected_reason"),
    [
        ("event_id", "", "event_id_must_be_a_non_empty_string"),
        ("amount", 0, "amount_must_be_a_positive_number"),
        ("amount", -1, "amount_must_be_a_positive_number"),
        ("quantity", 0, "quantity_must_be_a_positive_integer"),
        ("quantity", 1.5, "quantity_must_be_a_positive_integer"),
        ("country", "EGY", "country_must_be_an_iso_3166_1_alpha_2_code"),
        ("timestamp", "not-a-date", "timestamp_must_be_an_iso_8601_string"),
    ],
)
def test_invalid_fields_are_rejected(field, value, expected_reason):
    event = valid_event()
    event[field] = value
    is_valid, reason = validate_event(event)
    assert not is_valid
    assert reason == expected_reason


def test_missing_fields_are_reported():
    event = valid_event()
    del event["user_id"]
    assert validate_event(event) == (False, "missing_fields:user_id")


def test_non_object_payload_is_rejected():
    assert validate_event(["not", "an", "object"]) == (False, "event_must_be_a_json_object")
