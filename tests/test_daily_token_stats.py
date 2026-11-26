import hashlib
import time
import unittest

from src.daily_token_stats import (
    DAILY_TOKEN_STATS_PREFIX,
    daily_token_stat_entry,
    enqueue_daily_token_increment,
    normalize_client_api_key,
)


class CapturingPipeline:
    def __init__(self):
        self.commands = []

    def hincrby(self, key, field, amount):
        self.commands.append((key, field, amount))


class DailyTokenStatsTests(unittest.TestCase):
    def test_bearer_and_bare_key_resolve_to_the_same_hash(self):
        timestamp = 1_759_000_000

        bearer_entry = daily_token_stat_entry("Bearer client-secret", "gpt-4o", timestamp=timestamp)
        bare_entry = daily_token_stat_entry("client-secret", "gpt-4o", timestamp=timestamp)

        expected_hash = hashlib.sha256(b"client-secret").hexdigest()
        self.assertEqual(bearer_entry, bare_entry)
        self.assertEqual(bearer_entry[1], f"{expected_hash}:gpt-4o")
        self.assertNotIn("client-secret", bearer_entry[1])

    def test_api_key_model_and_day_are_separate_dimensions(self):
        timestamp = 1_759_000_000
        day = time.strftime("%Y-%m-%d", time.localtime(timestamp))
        key_a = daily_token_stat_entry("key-a", "gpt-4o", timestamp=timestamp)
        key_b = daily_token_stat_entry("key-b", "gpt-4o", timestamp=timestamp)
        model_b = daily_token_stat_entry("key-a", "qwen3.5-plus", timestamp=timestamp)
        next_day = daily_token_stat_entry("key-a", "gpt-4o", timestamp=timestamp + 86_400)

        self.assertEqual(key_a[0], f"{DAILY_TOKEN_STATS_PREFIX}{day}")
        self.assertNotEqual(key_a[1], key_b[1])
        self.assertNotEqual(key_a[1], model_b[1])
        self.assertNotEqual(key_a[0], next_day[0])

    def test_missing_authorization_has_an_unattributed_bucket(self):
        self.assertIsNone(normalize_client_api_key(None))
        self.assertIsNone(normalize_client_api_key("  "))
        self.assertEqual(normalize_client_api_key("bEaReR   client-key "), "client-key")
        _, field = daily_token_stat_entry(None, "gpt-4o", timestamp=1_759_000_000)
        self.assertEqual(field, "unattributed:gpt-4o")

    def test_positive_increment_is_queued_once_and_zero_is_ignored(self):
        pipe = CapturingPipeline()
        timestamp = 1_759_000_000

        self.assertTrue(enqueue_daily_token_increment(pipe, "key-a", "gpt-4o", 23, timestamp=timestamp))
        self.assertFalse(enqueue_daily_token_increment(pipe, "key-a", "gpt-4o", 0, timestamp=timestamp))
        self.assertEqual(len(pipe.commands), 1)
        self.assertEqual(pipe.commands[0][2], 23)


if __name__ == "__main__":
    unittest.main()
