import unittest
from unittest.mock import MagicMock

import lab


class LabTests(unittest.TestCase):
    def test_profile_defaults_and_overrides(self):
        quick = lab.parse_args([])
        self.assertEqual((quick.sizes, quick.repeats, quick.batch_size), ([1_000, 10_000], 1, 1_000))
        full = lab.parse_args(["--profile", "full"])
        self.assertEqual((full.sizes, full.repeats), ([100_000, 500_000], 3))
        custom = lab.parse_args(["--sizes", "3", "5", "--repeats", "2", "--batch-size", "11"])
        self.assertEqual((custom.sizes, custom.repeats, custom.batch_size), ([3, 5], 2, 11))

    def test_write_uses_same_keys_and_records_in_nontransactional_batches(self):
        for storage_format in lab.FORMATS:
            with self.subTest(storage_format=storage_format):
                client = MagicMock()
                batch = client.pipeline.return_value.__enter__.return_value
                acknowledgment = True if storage_format == "string" else 4
                batch.execute.side_effect = [[acknowledgment, acknowledgment], [acknowledgment]]
                lab.verify_writes(storage_format, lab.write_records(client, storage_format, range(3), 2), 3)
                self.assertEqual(client.pipeline.call_count, 2)
                for call in client.pipeline.call_args_list:
                    self.assertEqual(call.kwargs, {"transaction": False})
                if storage_format == "string":
                    batch.set.assert_any_call("telemetry:0", '{"t":1700000000,"d":0,"v":-1000,"q":0}')
                    batch.set.assert_any_call("telemetry:2", '{"t":1700000002,"d":2,"v":-926,"q":2}')
                else:
                    batch.hset.assert_any_call("telemetry:0", mapping={"t": 1_700_000_000, "d": 0, "v": -1_000, "q": 0})
                    batch.hset.assert_any_call("telemetry:2", mapping={"t": 1_700_000_002, "d": 2, "v": -926, "q": 2})

    def test_verification_checks_values_and_counts(self):
        original = lab.compact_json(lab.record(5)).encode("ascii")
        moved = lab.compact_json(lab.record(6)).encode("ascii")
        hash_record = {field.encode("ascii"): str(value).encode("ascii") for field, value in lab.record(5).items()}
        self.assertEqual(lab.verify_reads("string", range(5, 6), [original], 1), 1)
        self.assertEqual(lab.verify_reads("hash", range(5, 6), [hash_record], 1), 1)
        self.assertEqual(lab.verify_reads("string", range(5, 6), [None], 0), 0)
        with self.assertRaisesRegex(lab.LabError, "Unexpected string value for telemetry:5"):
            lab.verify_reads("string", range(5, 6), [moved], 1)
        with self.assertRaisesRegex(lab.LabError, "Found 0/1 records, expected 1"):
            lab.verify_reads("string", range(5, 6), [None], 1)
        with self.assertRaisesRegex(lab.LabError, "Found 1/1 records, expected 0"):
            lab.verify_reads("string", range(5, 6), [original], 0)

    def test_schedule_changes_order_between_repeats_and_sizes(self):
        rows = list(lab.schedule([10, 20], 2))
        first = [(size, repeat, storage_format) for size, repeat, position, storage_format in rows if position == 1]
        self.assertEqual(first, [(10, 1, "string"), (10, 2, "hash"), (20, 1, "hash"), (20, 2, "string")])
        self.assertEqual([position for _, _, position, _ in rows], [1, 2] * 4)


if __name__ == "__main__":
    unittest.main()
