import unittest
import json
import sys
import os
from unittest.mock import patch, MagicMock

import psycopg2

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from processor import clean, get_sentiment, save_result, POP_STATS


class TestClean(unittest.TestCase):
    """Tests for processor.clean()."""

    def test_lowercase_and_strip(self):
        self.assertEqual(clean("  HELLO WORLD  "), "hello world")

    def test_collapse_whitespace(self):
        self.assertEqual(clean("hello    world\n\n!"), "hello world !")

    def test_strip_urls(self):
        result = clean("visit https://example.com now")
        self.assertNotIn("https://", result)
        self.assertIn("visit", result)
        self.assertIn("now", result)

    def test_normalise_repeated_punctuation(self):
        self.assertEqual(clean("amazing!!!!"), "amazing!")

    def test_limit_repeated_chars(self):
        self.assertEqual(clean("yesssssss!!"), "yess!")

    def test_non_string_fallback(self):
        self.assertEqual(clean(42), "42")

    def test_empty_string(self):
        self.assertEqual(clean(""), "")


class TestGetSentiment(unittest.TestCase):
    """Tests for processor.get_sentiment()."""

    STATS = {"mean": 0.05, "std": 0.4}

    def test_zscore_positive(self):
        z = get_sentiment(0.85, self.STATS)
        self.assertAlmostEqual(z, 2.0, places=4)

    def test_zscore_negative(self):
        z = get_sentiment(-0.75, self.STATS)
        self.assertAlmostEqual(z, -2.0, places=4)

    def test_zscore_zero_std(self):
        z = get_sentiment(0.5, {"mean": 0, "std": 0})
        self.assertEqual(z, 0.0)

    def test_zscore_nan(self):
        z = get_sentiment(float("nan"), self.STATS)
        self.assertEqual(z, 0.0)

    def test_zscore_none(self):
        z = get_sentiment(None, self.STATS)
        self.assertEqual(z, 0.0)

    def test_zscore_uses_module_stats_when_none(self):
        # When stats=None, the function falls back to POP_STATS
        z = get_sentiment(POP_STATS["mean"])
        self.assertAlmostEqual(z, 0.0)


class TestSaveResult(unittest.TestCase):
    """Tests for processor.save_result()."""

    SAMPLE_MSG = {
        "id": "test-123",
        "raw_text": "I love this!",
        "polarity_score": 0.8,
        "z_score": 1.5,
        "timestamp": "2026-06-18T15:00:00",
    }

    @patch("processor.redis.Redis")
    @patch("processor.psycopg2.connect")
    def test_both_paths_succeed(self, mock_pg, mock_redis_class):
        mock_redis_instance = MagicMock()
        mock_redis_class.return_value = mock_redis_instance
        mock_conn = MagicMock()
        mock_pg.return_value = mock_conn

        ok, reason = save_result(self.SAMPLE_MSG)

        self.assertTrue(ok)
        self.assertEqual(reason, "")
        mock_redis_instance.lpush.assert_called_once()
        mock_redis_instance.ltrim.assert_called_once()
        mock_conn.commit.assert_called_once()

    @patch("processor.redis.Redis")
    @patch("processor.psycopg2.connect")
    def test_redis_fails(self, mock_pg, mock_redis_class):
        mock_redis_instance = MagicMock()
        mock_redis_class.return_value = mock_redis_instance
        mock_redis_instance.lpush.side_effect = Exception("Redis down")

        ok, reason = save_result(self.SAMPLE_MSG)

        self.assertFalse(ok)
        self.assertIn("redis", reason)

    @patch("processor.redis.Redis")
    @patch("processor.psycopg2.connect")
    def test_postgres_fails(self, mock_pg, mock_redis_class):
        mock_redis_instance = MagicMock()
        mock_redis_class.return_value = mock_redis_instance
        mock_conn = MagicMock()
        mock_pg.return_value = mock_conn
        mock_conn.cursor.return_value.__enter__.return_value.execute.side_effect = \
            psycopg2.Error("PG constraint")

        ok, reason = save_result(self.SAMPLE_MSG)

        self.assertFalse(ok)
        self.assertIn("postgres", reason)
        mock_conn.rollback.assert_called_once()


if __name__ == "__main__":
    unittest.main()
