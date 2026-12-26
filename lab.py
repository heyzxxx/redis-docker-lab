"""Run the Redis storage and crash-recovery experiments in isolated containers."""

import argparse
from contextlib import contextmanager
from importlib.metadata import version
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import time
from uuid import uuid4

import redis


IMAGE = "redis:7.4.7-alpine"
PROFILES = {"quick": ((1_000, 10_000), 1), "full": ((100_000, 500_000), 3)}
FORMATS = ("string", "hash")
COHORTS = {"baseline": range(1_000), "after_checkpoint": range(1_000, 1_100)}
RECOVERY_EXPECTED = {"none": (0, 0), "rdb": (1_000, 0), "aof": (1_000, 100)}
RECOVERY_OPTIONS = {
    "none": ("--appendonly", "no"),
    "rdb": ("--appendonly", "no"),
    "aof": ("--appendonly", "yes", "--appendfsync", "always", "--auto-aof-rewrite-percentage", "0"),
}


class LabError(RuntimeError):
    pass


def docker(*arguments, timeout=30):
    completed = subprocess.run(
        ("docker", *arguments), capture_output=True, text=True, timeout=timeout, check=False
    )
    if completed.returncode:
        detail = completed.stderr.strip() or completed.stdout.strip()
        raise LabError(f"docker {arguments[0]} failed ({completed.returncode}): {detail}")
    return completed.stdout.strip()


def cleanup(name, container_attempted):
    resources = [("volume", "rm", name)]
    if container_attempted:
        resources.insert(0, ("rm", "--force", name))
    errors = []
    for arguments in resources:
        try:
            docker(*arguments)
        except LabError as error:
            if "No such container" not in str(error) and "No such volume" not in str(error):
                errors.append(str(error))
        except (OSError, subprocess.TimeoutExpired) as error:
            errors.append(str(error))
    if errors:
        raise LabError("; ".join(errors))


@contextmanager
def redis_container(persistence):
    name = f"redis-storage-lab-{uuid4().hex}"
    container_attempted = False
    try:
        docker("volume", "create", name)
        container_attempted = True
        docker(
            "run", "--detach", "--name", name, "--publish", "127.0.0.1::6379",
            "--mount", f"type=volume,source={name},destination=/data", IMAGE,
            "redis-server", "--dir", "/data", "--save", "", *RECOVERY_OPTIONS[persistence],
            timeout=180,
        )
        yield name
    finally:
        original_error = sys.exc_info()[0]
        try:
            cleanup(name, container_attempted)
        except LabError as error:
            if original_error is None:
                raise
            print(f"Cleanup failed for {name}: {error}", file=sys.stderr)


def connect(name):
    binding = docker("port", name, "6379/tcp")
    host, separator, port = binding.partition(":")
    if host != "127.0.0.1" or not separator or not port.isdecimal():
        raise LabError(f"Unexpected Redis port binding for {name}: {binding!r}")
    client = redis.Redis(host=host, port=int(port), socket_connect_timeout=1, socket_timeout=5)
    deadline = time.monotonic() + 20
    last_error = None
    while time.monotonic() < deadline:
        try:
            if client.ping():
                return client
        except (redis.ConnectionError, redis.TimeoutError) as error:
            last_error = error
        time.sleep(0.1)
    client.close()
    raise LabError(f"Redis did not become ready in {name}") from last_error


def record(index):
    return {"t": 1_700_000_000 + index, "d": index % 1_024, "v": (index * 37) % 2_001 - 1_000, "q": index % 4}


def key(index):
    return f"telemetry:{index}"


def compact_json(value):
    return json.dumps(value, separators=(",", ":"))


def write_records(client, storage_format, indices, batch_size):
    responses = []
    for offset in range(0, len(indices), batch_size):
        with client.pipeline(transaction=False) as batch:
            for index in indices[offset : offset + batch_size]:
                value = record(index)
                if storage_format == "string":
                    batch.set(key(index), compact_json(value))
                else:
                    batch.hset(key(index), mapping=value)
            responses.extend(batch.execute())
    return responses


def verify_writes(storage_format, responses, count):
    expected = True if storage_format == "string" else 4
    if len(responses) != count or any(response != expected for response in responses):
        raise LabError(f"Unexpected {storage_format} write acknowledgments for {count} records")


def read_records(client, storage_format, indices, batch_size):
    responses = []
    for offset in range(0, len(indices), batch_size):
        with client.pipeline(transaction=False) as batch:
            read = batch.get if storage_format == "string" else batch.hgetall
            for index in indices[offset : offset + batch_size]:
                read(key(index))
            responses.extend(batch.execute())
    return responses


def decode_records(storage_format, responses):
    """Replace wire responses with Python dicts in the same list to bound memory use."""
    if storage_format == "string":
        for position, raw in enumerate(responses):
            if raw is None:
                continue
            value = json.loads(raw)
            if not isinstance(value, dict):
                raise LabError("Expected a JSON object in a Redis String")
            responses[position] = value
    else:
        for position, raw in enumerate(responses):
            responses[position] = (
                {field.decode("ascii"): int(field_value) for field, field_value in raw.items()}
                if raw else None
            )


def verify_reads(storage_format, indices, responses, expected_count):
    present = 0
    if len(responses) != len(indices):
        raise LabError(f"Unexpected number of {storage_format} read responses")
    for index, value in zip(indices, responses):
        if value is None:
            continue
        if value != record(index) or any(type(field) is not int for field in value.values()):
            raise LabError(f"Unexpected {storage_format} value for {key(index)}")
        present += 1
    if present != expected_count:
        raise LabError(f"Found {present}/{len(indices)} records, expected {expected_count}")
    return present


def measurements(elapsed, count):
    return {"elapsed_seconds": elapsed, "records_per_second": count / elapsed}


def benchmark(storage_format, count, batch_size):
    indices = range(count)
    with redis_container("none") as name, connect(name) as client:
        if client.dbsize() != 0:
            raise LabError("The benchmark database is not empty")
        redis_version = client.info("server")["redis_version"]
        before = client.info("memory")["used_memory"]
        start = time.perf_counter()
        writes = write_records(client, storage_format, indices, batch_size)
        write_elapsed = time.perf_counter() - start
        after = client.info("memory")["used_memory"]
        verify_writes(storage_format, writes, count)
        if client.dbsize() != count:
            raise LabError(f"Unexpected key count after writing {count} records")
        start = time.perf_counter()
        reads = read_records(client, storage_format, indices, batch_size)
        read_elapsed = time.perf_counter() - start
        # Both timers start before batching and end before verification against the generator.
        decode_records(storage_format, reads)
        read_decoded_elapsed = time.perf_counter() - start
        verify_reads(storage_format, indices, reads, count)
        encodings = {
            key(index): client.object("encoding", key(index)).decode("ascii")
            for index in dict.fromkeys((0, count // 2, count - 1))
        }
        return {
            "format": storage_format,
            "records": count,
            "redis_version": redis_version,
            "write": measurements(write_elapsed, count),
            "read": measurements(read_elapsed, count),
            "read_decoded": measurements(read_decoded_elapsed, count),
            "memory": {
                "empty_bytes": before,
                "after_write_bytes": after,
                "delta_bytes": after - before,
                "delta_bytes_per_record": (after - before) / count,
            },
            "object_encoding_samples": encodings,
            "verified_records": count,
        }


def recovery(persistence, batch_size):
    expected_counts = RECOVERY_EXPECTED[persistence]
    with redis_container(persistence) as name:
        with connect(name) as client:
            old_run_id = client.info("server")["run_id"]
            if client.dbsize() != 0:
                raise LabError("The recovery database is not empty")
            baseline = COHORTS["baseline"]
            late = COHORTS["after_checkpoint"]
            verify_writes("string", write_records(client, "string", baseline, batch_size), len(baseline))
            save_confirmed = persistence == "rdb" and client.save() is True
            if persistence == "rdb" and not save_confirmed:
                raise LabError("Redis did not confirm SAVE")
            verify_writes("string", write_records(client, "string", late, batch_size), len(late))
            if client.dbsize() != len(baseline) + len(late):
                raise LabError("Unexpected key count before crash")
        docker("kill", "--signal=KILL", name)
        exit_code = int(docker("inspect", "--format", "{{.State.ExitCode}}", name))
        if exit_code != 137:
            raise LabError(f"Expected SIGKILL exit code 137, got {exit_code}")
        docker("start", name)
        with connect(name) as client:
            new_run_id = client.info("server")["run_id"]
            if new_run_id == old_run_id:
                raise LabError("Redis kept the same run_id after restart")
            outcomes = {}
            for (cohort, indices), expected in zip(COHORTS.items(), expected_counts):
                reads = read_records(client, "string", indices, batch_size)
                decode_records("string", reads)
                observed = verify_reads("string", indices, reads, expected)
                outcomes[cohort] = {
                    "first_id": indices.start,
                    "last_id": indices.stop - 1,
                    "written": len(indices),
                    "expected_after_restart": expected,
                    "verified_after_restart": observed,
                }
            if client.dbsize() != sum(expected_counts):
                raise LabError("Unexpected key count after crash recovery")
        return {
            "persistence": persistence,
            "save_confirmed": save_confirmed,
            "crash_exit_code": exit_code,
            "run_id_before": old_run_id,
            "run_id_after": new_run_id,
            "cohorts": outcomes,
        }


def positive_int(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("expected a positive integer")
    return number


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=PROFILES, default="quick")
    parser.add_argument("--sizes", type=positive_int, nargs="+", help="override profile record counts")
    parser.add_argument("--repeats", type=positive_int, help="override profile repeat count")
    parser.add_argument("--batch-size", type=positive_int, default=1_000)
    parser.add_argument("--output", type=Path, help="write JSON to this path instead of stdout")
    args = parser.parse_args(argv)
    default_sizes, default_repeats = PROFILES[args.profile]
    if args.sizes is None:
        args.sizes = list(default_sizes)
    if args.repeats is None:
        args.repeats = default_repeats
    return args


def schedule(sizes, repeats):
    for size_position, count in enumerate(sizes):
        for repeat in range(1, repeats + 1):
            order = FORMATS if (size_position + repeat) % 2 else FORMATS[::-1]
            for position, storage_format in enumerate(order, start=1):
                yield count, repeat, position, storage_format


def run(args):
    docker_client, docker_server = docker("version", "--format", "{{.Client.Version}} {{.Server.Version}}").split()
    docker_cores, docker_memory, docker_os, docker_arch = docker(
        "info", "--format", "{{.NCPU}} {{.MemTotal}} {{.OSType}} {{.Architecture}}"
    ).split()
    results = []
    for count, repeat, position, storage_format in schedule(args.sizes, args.repeats):
        print(f"Benchmark: {count} records, repeat {repeat}/{args.repeats}, {storage_format}", file=sys.stderr)
        result = benchmark(storage_format, count, args.batch_size)
        results.append({"repeat": repeat, "position_in_repeat": position, **result})
    recoveries = []
    for persistence in RECOVERY_EXPECTED:
        print(f"Crash recovery: {persistence}", file=sys.stderr)
        recoveries.append(recovery(persistence, args.batch_size))
    return {
        "schema_version": 1,
        "profile": args.profile,
        "sizes": args.sizes,
        "repeats": args.repeats,
        "batch_size": args.batch_size,
        "record_generator": "telemetry-v1",
        "image": IMAGE,
        "image_id": docker("image", "inspect", "--format", "{{.Id}}", IMAGE),
        "environment": {
            "python": platform.python_version(),
            "redis_py": version("redis"),
            "host_os": platform.system(),
            "host_release": platform.release(),
            "host_arch": platform.machine(),
            "host_logical_cpus": os.cpu_count(),
            "docker_client": docker_client,
            "docker_server": docker_server,
            "docker_os": docker_os,
            "docker_arch": docker_arch,
            "docker_logical_cpus": int(docker_cores),
            "docker_memory_bytes": int(docker_memory),
        },
        "benchmark": results,
        "recovery": recoveries,
    }


def main():
    args = parse_args()
    try:
        document = json.dumps(run(args), indent=2) + "\n"
        if args.output is None:
            print(document, end="")
        else:
            args.output.write_text(document, encoding="utf-8")
    except (LabError, OSError, ValueError, subprocess.TimeoutExpired, redis.RedisError) as error:
        print(f"Error: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
