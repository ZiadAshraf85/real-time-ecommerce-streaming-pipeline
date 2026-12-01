from producer.event_contract import REQUIRED_FIELDS
from producer.producer import generate_event


def test_event_contract_field_names_are_unique():
    assert len(REQUIRED_FIELDS) == len(set(REQUIRED_FIELDS))


def test_generated_event_has_exact_contract_fields():
    assert set(generate_event()) == set(REQUIRED_FIELDS)
