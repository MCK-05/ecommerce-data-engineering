
import pytest

from streaming.kafka_consumer import validate_order_event


@pytest.fixture
def valid_order_event():
    return {
        "event_type": "ORDER_CREATED",
        "order_id": "ORD_TEST_001",
        "customer_id": 501,
        "product_id": 1,
        "quantity": 2,
        "unit_price": 19.99,
        "total_amount": 39.98,
        "status": "PLACED",
        "event_timestamp": "2026-11-26T20:00:00+00:00"
    }


def test_valid_order_event(valid_order_event):
    result = validate_order_event(valid_order_event)

    assert result is None


def test_missing_order_id(valid_order_event):
    del valid_order_event["order_id"]

    with pytest.raises(ValueError, match="Missing required field"):
        validate_order_event(valid_order_event)


def test_invalid_event_type(valid_order_event):
    valid_order_event["event_type"] = "INVALID_EVENT"

    with pytest.raises(ValueError, match="Unsupported event_type"):
        validate_order_event(valid_order_event)


def test_invalid_quantity(valid_order_event):
    valid_order_event["quantity"] = 0

    with pytest.raises(ValueError, match="Invalid quantity"):
        validate_order_event(valid_order_event)


def test_invalid_customer_id(valid_order_event):
    valid_order_event["customer_id"] = "501"

    with pytest.raises(ValueError, match="Invalid customer_id"):
        validate_order_event(valid_order_event)


def test_incorrect_total_amount(valid_order_event):
    valid_order_event["total_amount"] = 100.00

    with pytest.raises(ValueError, match="Order total does not match"):
        validate_order_event(valid_order_event)


def test_negative_unit_price(valid_order_event):
    valid_order_event["unit_price"] = -10.00

    with pytest.raises(ValueError, match="Invalid unit_price"):
        validate_order_event(valid_order_event)


def test_invalid_timestamp(valid_order_event):
    valid_order_event["event_timestamp"] = "not-a-valid-timestamp"

    with pytest.raises(ValueError):
        validate_order_event(valid_order_event)
