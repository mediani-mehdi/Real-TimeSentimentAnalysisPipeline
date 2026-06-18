import unittest
from unittest.mock import patch, MagicMock
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from producer import create_producer, produce_loop


class TestCreateProducer(unittest.TestCase):
    """Tests for producer.create_producer()."""

    @patch("producer.KafkaProducer")
    def test_create_producer(self, mock_kafka_class):
        mock_instance = MagicMock()
        mock_kafka_class.return_value = mock_instance
        producer = create_producer()
        self.assertIsNotNone(producer)
        mock_kafka_class.assert_called_once()
        # Verify acks and retries
        _, kwargs = mock_kafka_class.call_args
        self.assertEqual(kwargs["acks"], "all")
        self.assertEqual(kwargs["retries"], 3)

    @patch("producer.KafkaProducer")
    def test_create_producer_connection_error(self, mock_kafka_class):
        mock_kafka_class.side_effect = Exception("Connection refused")
        with self.assertRaises(Exception):
            create_producer()


class TestProduceLoop(unittest.TestCase):
    """Tests for producer.produce_loop()."""

    @patch("producer.KafkaProducer")
    def test_send_message_format(self, mock_kafka_class):
        """Verify the loop sends correctly structured messages."""
        mock_producer = MagicMock()
        mock_kafka_class.return_value = mock_producer
        mock_future = MagicMock()
        mock_metadata = MagicMock()
        mock_metadata.topic = "raw-text"
        mock_metadata.partition = 0
        mock_metadata.offset = 1
        mock_future.get.return_value = mock_metadata
        mock_producer.send.return_value = mock_future

        # KeyboardInterrupt is caught inside produce_loop(), so it won't
        # propagate — but it will exit the loop after one send.
        with patch("producer.time.sleep", side_effect=KeyboardInterrupt):
            produce_loop()

        mock_producer.send.assert_called_once()
        _topic, _kwargs = mock_producer.send.call_args
        self.assertEqual(_topic, ("raw-text",))
        value = _kwargs["value"]
        self.assertIn("id", value)
        self.assertIn("text", value)
        self.assertIn("created_at", value)
        self.assertIsInstance(value["text"], str)
        self.assertGreater(len(value["text"]), 5)

    @patch("producer.KafkaProducer")
    def test_producer_cleanup_on_interrupt(self, mock_kafka_class):
        """Verify the producer is closed after KeyboardInterrupt."""
        mock_producer = MagicMock()
        mock_kafka_class.return_value = mock_producer
        mock_future = MagicMock()
        mock_metadata = MagicMock()
        mock_metadata.topic = "raw-text"
        mock_metadata.partition = 0
        mock_metadata.offset = 1
        mock_future.get.return_value = mock_metadata
        mock_producer.send.return_value = mock_future

        with patch("producer.time.sleep", side_effect=KeyboardInterrupt):
            produce_loop()

        mock_producer.close.assert_called_once()


if __name__ == "__main__":
    unittest.main()
