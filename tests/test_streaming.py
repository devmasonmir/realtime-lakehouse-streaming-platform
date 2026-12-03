"""Dependency-free smoke tests for generated CDC events."""
import unittest

from src.data_quality import StreamDataQualityValidator
from src.cdc_producer import generate_cdc_event


class StreamingSmokeTests(unittest.TestCase):
    def test_generated_event_is_valid(self):
        event = generate_cdc_event("synthetic_order_101")

        is_valid, errors = StreamDataQualityValidator.validate_event(event)

        self.assertTrue(is_valid)
        self.assertEqual(errors, [])

    def test_generated_delete_event_normalizes_operation_and_flag(self):
        event = generate_cdc_event("synthetic_order_102", " delete ")

        self.assertEqual(event["payload"]["op"], "DELETE")
        self.assertTrue(event["is_deleted"])
        self.assertEqual(
            StreamDataQualityValidator.validate_event(event),
            (True, []),
        )

    def test_generated_event_rejects_unsupported_string_operations(self):
        for operation in ("", "  ", "UPSERT", "CREATE"):
            with self.subTest(operation=operation), self.assertRaisesRegex(
                ValueError, "op must be one of: DELETE, INSERT, UPDATE"
            ):
                generate_cdc_event("synthetic_order_103", operation)

    def test_generated_event_rejects_non_string_operations(self):
        for operation in (None, 1, False, []):
            with self.subTest(operation=operation), self.assertRaisesRegex(
                TypeError, "op must be a string"
            ):
                generate_cdc_event("synthetic_order_104", operation)

    def test_incomplete_event_is_invalid(self):
        event = {"event_id": "synthetic_incomplete_event"}

        is_valid, errors = StreamDataQualityValidator.validate_event(event)

        self.assertFalse(is_valid)
        self.assertTrue(any(
            "Missing required field" in error for error in errors
        ))


if __name__ == "__main__":
    unittest.main()
