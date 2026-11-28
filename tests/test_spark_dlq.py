from unittest.mock import MagicMock, patch

from streaming.spark_kafka_consumer import (
    write_dlq_partition_to_postgres
)


def test_dlq_writer_inserts_invalid_event():

    mock_connection = MagicMock()
    mock_cursor = MagicMock()

    mock_connection.cursor.return_value = mock_cursor

    invalid_event = MagicMock()
    invalid_event.raw_payload = '{"order_id": null}'
    invalid_event.error_reason = "Missing order_id"
    invalid_event.kafka_partition = 0
    invalid_event.kafka_offset = 25

    with patch(
        "streaming.spark_kafka_consumer.pg8000.connect",
        return_value=mock_connection
    ):
        write_dlq_partition_to_postgres([invalid_event])

    mock_cursor.execute.assert_called_once()
    mock_connection.commit.assert_called_once()
    mock_connection.close.assert_called_once()


def test_dlq_writer_rolls_back_on_database_error():

    mock_connection = MagicMock()
    mock_cursor = MagicMock()

    mock_connection.cursor.return_value = mock_cursor
    mock_cursor.execute.side_effect = Exception("Database error")

    invalid_event = MagicMock()
    invalid_event.raw_payload = '{"order_id": null}'
    invalid_event.error_reason = "Missing order_id"
    invalid_event.kafka_partition = 0
    invalid_event.kafka_offset = 26

    with patch(
        "streaming.spark_kafka_consumer.pg8000.connect",
        return_value=mock_connection
    ):
        try:
            write_dlq_partition_to_postgres([invalid_event])
            assert False, "Expected database error"
        except Exception as error:
            assert str(error) == "Database error"

    mock_connection.rollback.assert_called_once()
    mock_connection.close.assert_called_once()
def test_dlq_writer_ignores_duplicate_kafka_message():

    mock_connection = MagicMock()
    mock_cursor = MagicMock()

    mock_connection.cursor.return_value = mock_cursor

    invalid_event = MagicMock()
    invalid_event.raw_payload = '{"order_id": null}'
    invalid_event.error_reason = "Missing order_id"
    invalid_event.kafka_partition = 0
    invalid_event.kafka_offset = 25

    with patch(
        "streaming.spark_kafka_consumer.pg8000.connect",
        return_value=mock_connection
    ):
        write_dlq_partition_to_postgres([invalid_event])

    executed_sql = mock_cursor.execute.call_args[0][0]

    assert "ON CONFLICT (kafka_partition, kafka_offset) DO NOTHING" in executed_sql
    mock_connection.commit.assert_called_once()