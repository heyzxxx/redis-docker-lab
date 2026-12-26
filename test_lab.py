import unittest
from contextlib import nullcontext
from unittest.mock import MagicMock, call, patch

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

    def test_decoding_normalizes_raw_responses(self):
        hash_record = {field.encode("ascii"): str(value).encode("ascii") for field, value in lab.record(5).items()}
        string_record = lab.compact_json(lab.record(5)).encode("ascii")
        for storage_format, raw in [("string", [string_record, None]), ("hash", [hash_record, {}])]:
            with self.subTest(storage_format=storage_format):
                lab.decode_records(storage_format, raw)
                self.assertEqual(raw, [lab.record(5), None])
        with self.assertRaisesRegex(lab.LabError, "Expected a JSON object"):
            lab.decode_records("string", [b"null"])

    def test_verification_checks_values_and_counts(self):
        original = lab.record(5)
        self.assertEqual(lab.verify_reads("string", range(5, 6), [original], 1), 1)
        self.assertEqual(lab.verify_reads("string", range(5, 6), [None], 0), 0)
        with self.assertRaisesRegex(lab.LabError, "Unexpected string value for telemetry:5"):
            lab.verify_reads("string", range(5, 6), [lab.record(6)], 1)
        with self.assertRaisesRegex(lab.LabError, "Found 0/1 records, expected 1"):
            lab.verify_reads("string", range(5, 6), [None], 1)
        with self.assertRaisesRegex(lab.LabError, "Found 1/1 records, expected 0"):
            lab.verify_reads("string", range(5, 6), [original], 0)

    def test_benchmark_times_raw_and_decoded_reads_before_verification(self):
        client = MagicMock()
        client.dbsize.side_effect = [0, 1]
        client.info.side_effect = [{"redis_version": "7.4.7"}, {"used_memory": 100}, {"used_memory": 101}]
        client.object.return_value = b"embstr"
        batch = client.pipeline.return_value.__enter__.return_value
        batch.execute.side_effect = [[True], [lab.compact_json(lab.record(0)).encode("ascii")]]
        verify = lab.verify_reads
        decode = lab.decode_records

        def decode_before_timer_stops(storage_format, responses):
            self.assertEqual(clock.call_count, 4)
            decode(storage_format, responses)
            self.assertEqual(clock.call_count, 4)

        def verify_after_timing(storage_format, indices, records, count):
            self.assertEqual(clock.call_count, 5)
            self.assertEqual(records, [lab.record(0)])
            return verify(storage_format, indices, records, count)

        with (
            patch("lab.redis_container", return_value=nullcontext("test-redis")),
            patch("lab.connect", return_value=nullcontext(client)),
            patch("lab.time.perf_counter", side_effect=[1, 2, 3, 5, 8]) as clock,
            patch("lab.decode_records", side_effect=decode_before_timer_stops),
            patch("lab.verify_reads", side_effect=verify_after_timing),
        ):
            result = lab.benchmark("string", 1, 1)
        batch.get.assert_called_once_with("telemetry:0")
        self.assertEqual(result["read"], {"elapsed_seconds": 2, "records_per_second": 0.5})
        self.assertEqual(result["read_decoded"], {"elapsed_seconds": 5, "records_per_second": 0.2})

    def test_benchmark_rejects_json_type_changes(self):
        for q in (False, 0.0):
            with self.subTest(q=q):
                client = MagicMock()
                client.dbsize.side_effect = [0, 1]
                client.info.side_effect = [{"redis_version": "7.4.7"}, {"used_memory": 100}, {"used_memory": 101}]
                client.object.return_value = b"embstr"
                batch = client.pipeline.return_value.__enter__.return_value
                raw = lab.compact_json({**lab.record(0), "q": q}).encode("ascii")
                batch.execute.side_effect = [[True], [raw]]
                with (
                    patch("lab.redis_container", return_value=nullcontext("test-redis")),
                    patch("lab.connect", return_value=nullcontext(client)),
                    self.assertRaisesRegex(lab.LabError, "Unexpected string value for telemetry:0"),
                ):
                    lab.benchmark("string", 1, 1)

    def test_recovery_verifies_decoded_records_after_restart(self):
        before = MagicMock()
        before.info.return_value = {"run_id": "before"}
        before.dbsize.side_effect = [0, 2]
        before.save.return_value = True
        before_pipeline = before.pipeline.return_value.__enter__.return_value
        before_pipeline.execute.side_effect = [[True], [True]]
        after = MagicMock()
        after.info.return_value = {"run_id": "after"}
        after.dbsize.return_value = 1
        after_pipeline = after.pipeline.return_value.__enter__.return_value
        after_pipeline.execute.side_effect = [[lab.compact_json(lab.record(0)).encode("ascii")], [None]]
        with (
            patch.dict(lab.COHORTS, baseline=range(1), after_checkpoint=range(1, 2)),
            patch.dict(lab.RECOVERY_EXPECTED, rdb=(1, 0)),
            patch("lab.redis_container", return_value=nullcontext("same-redis")),
            patch("lab.connect", side_effect=[nullcontext(before), nullcontext(after)]),
            patch("lab.docker", side_effect=["", "137", ""]) as docker,
        ):
            result = lab.recovery("rdb", 1)
        before.save.assert_called_once_with()
        self.assertEqual(after_pipeline.get.call_args_list, [call("telemetry:0"), call("telemetry:1")])
        self.assertEqual(docker.call_args_list, [
            call("kill", "--signal=KILL", "same-redis"),
            call("inspect", "--format", "{{.State.ExitCode}}", "same-redis"),
            call("start", "same-redis"),
        ])
        self.assertEqual(result["cohorts"]["baseline"]["verified_after_restart"], 1)
        self.assertEqual(result["cohorts"]["after_checkpoint"]["verified_after_restart"], 0)

    def test_schedule_changes_order_between_repeats_and_sizes(self):
        rows = list(lab.schedule([10, 20], 2))
        first = [(size, repeat, storage_format) for size, repeat, position, storage_format in rows if position == 1]
        self.assertEqual(first, [(10, 1, "string"), (10, 2, "hash"), (20, 1, "hash"), (20, 2, "string")])
        self.assertEqual([position for _, _, position, _ in rows], [1, 2] * 4)


if __name__ == "__main__":
    unittest.main()
