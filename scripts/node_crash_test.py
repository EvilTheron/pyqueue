"""End-to-end crash test for a live PyQueue node over TCP.

Runs `python -m pyqueue` in a child process under concurrent network load:
- idempotent producers writing uniquely tagged batches across multiple partitions,
- consumer groups reading records and committing offsets.

Each round kills the broker abruptly (SIGKILL on POSIX, TerminateProcess on Windows),
restarts it on the same data directory and verifies over TCP that:
1. topic metadata and monotonic producer IDs survive the crash,
2. interrupted in-flight batches retry cleanly without duplicates or sequence gaps,
3. post-crash retries of previously acknowledged batches deduplicate to the same offset,
4. every acknowledged record is intact at its exact offset with zero duplicates,
5. committed consumer group offsets never roll back or overtake the log.
"""

import argparse
import asyncio
import contextlib
import random
import shutil
import socket
import sys
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import IO

from pyqueue.client import Client, IdempotentProducer, RequestFailedError
from pyqueue.messages import ErrorCode, ProduceRecord
from pyqueue.protocol import ProtocolError
from pyqueue.record import Record

HOST = "127.0.0.1"
TOPIC = "crash-test"
GROUPS = ("crash-group-a", "crash-group-b")
_TRANSIENT_START_ERRORS = (
    "DirectoryLockedError",
    "Address already in use",
    "WinError 10048",
    "only one usage of each socket address",
)


@dataclass(frozen=True, slots=True)
class ExpectedRecord:
    key: bytes | None
    value: bytes


@dataclass(frozen=True, slots=True)
class InFlightBatch:
    partition: int
    base_sequence: int
    records: tuple[ProduceRecord, ...]


@dataclass(frozen=True, slots=True)
class ConfirmedBatch:
    base_sequence: int
    records: tuple[ProduceRecord, ...]
    base_offset: int


@dataclass
class NodeTestState:
    partitions: int
    groups: tuple[str, ...]
    acked: dict[int, dict[int, ExpectedRecord]]
    next_seq: dict[tuple[int, int], int]
    last_confirmed: dict[tuple[int, int], ConfirmedBatch]
    committed_acked: dict[tuple[str, int], int | None]
    next_read: dict[tuple[str, int], int]
    max_producer_id: int = -1
    dedup_checks: int = 0
    inflight_retries: int = 0

    @classmethod
    def create(cls, partitions: int, groups: tuple[str, ...]) -> NodeTestState:
        return cls(
            partitions=partitions,
            groups=groups,
            acked={p: {} for p in range(partitions)},
            next_seq={},
            last_confirmed={},
            committed_acked={(g, p): None for g in groups for p in range(partitions)},
            next_read={(g, p): 0 for g in groups for p in range(partitions)},
        )


@dataclass
class RoundControl:
    killing: bool = False
    stop: asyncio.Event = field(default_factory=asyncio.Event)
    acked_in_round: int = 0
    progress: asyncio.Event = field(default_factory=asyncio.Event)


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind((HOST, 0))
        port: int = sock.getsockname()[1]
        return port


def _open_log_file(path: Path) -> IO[bytes]:
    return path.open("wb")


def _read_log_text(path: Path) -> str:
    if not path.exists():
        return ""
    return path.read_text(encoding="utf-8", errors="replace")


async def _kill_process(proc: asyncio.subprocess.Process) -> None:
    if proc.returncode is not None:
        return
    if sys.platform == "win32":
        killer = await asyncio.create_subprocess_exec(
            "taskkill",
            "/F",
            "/T",
            "/PID",
            str(proc.pid),
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
        await killer.wait()
    with contextlib.suppress(ProcessLookupError):
        proc.kill()
    await proc.wait()


async def _probe_broker(port: int) -> bool:
    client = Client(HOST, port, timeout=0.3)
    try:
        await client.connect()
        await client.metadata()
        return True
    except OSError, TimeoutError, ProtocolError:
        return False
    finally:
        await client.close()


async def _start_broker(
    data_dir: Path,
    port: int,
    segment_bytes: int,
    fsync_interval_ms: int,
    log_path: Path,
    startup_limit_s: float = 10.0,
) -> asyncio.subprocess.Process:
    deadline = time.monotonic() + startup_limit_s
    cmd = [
        sys.executable,
        "-m",
        "pyqueue",
        "--data-dir",
        str(data_dir),
        "--host",
        HOST,
        "--port",
        str(port),
        "--segment-bytes",
        str(segment_bytes),
        "--fsync-interval-ms",
        str(fsync_interval_ms),
    ]
    while True:
        log_file = _open_log_file(log_path)
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=log_file,
            )
        finally:
            log_file.close()

        while time.monotonic() < deadline:
            if proc.returncode is not None:
                text = _read_log_text(log_path)
                if any(marker in text for marker in _TRANSIENT_START_ERRORS):
                    await asyncio.sleep(0.1)
                    break
                raise RuntimeError(f"broker exited with code {proc.returncode}:\n{text}")
            if await _probe_broker(port):
                return proc
            await asyncio.sleep(0.05)
        else:
            await _kill_process(proc)
            text = _read_log_text(log_path)
            raise RuntimeError(f"broker failed to become ready in {startup_limit_s}s:\n{text}")


def _make_batch(
    round_num: int, pid: int, partition: int, base_seq: int, rng: random.Random
) -> tuple[ProduceRecord, ...]:
    count = rng.randint(1, 5)
    items: list[ProduceRecord] = []
    for i in range(count):
        seq = base_seq + i
        key = None if seq % 3 == 0 else f"p{pid}-s{seq}".encode()
        pad = b"x" * rng.randint(32, 256)
        value = f"r{round_num}:p{pid}:part{partition}:s{seq}:".encode() + pad
        items.append(ProduceRecord(value=value, key=key))
    return tuple(items)


def _record_acked(state: NodeTestState, pid: int, batch: InFlightBatch, base_offset: int) -> None:
    part_acked = state.acked[batch.partition]
    for i, rec in enumerate(batch.records):
        offset = base_offset + i
        expected = ExpectedRecord(rec.key, rec.value)
        if offset in part_acked:
            raise AssertionError(
                f"duplicate offset {offset} on partition {batch.partition}: "
                f"existing={part_acked[offset]}, new={expected}"
            )
        part_acked[offset] = expected
    state.next_seq[(pid, batch.partition)] = batch.base_sequence + len(batch.records)
    state.last_confirmed[(pid, batch.partition)] = ConfirmedBatch(
        batch.base_sequence, batch.records, base_offset
    )


async def _produce_with_reconnect(
    producer: IdempotentProducer,
    topic: str,
    partition: int,
    records: tuple[ProduceRecord, ...],
) -> int:
    try:
        return await producer.produce(topic, partition, records)
    except OSError:
        # First call after restart may hit a stale socket that IdempotentProducer just dropped.
        return await producer.produce(topic, partition, records)


async def _producer_worker(
    producer: IdempotentProducer,
    round_num: int,
    state: NodeTestState,
    control: RoundControl,
    rng: random.Random,
) -> InFlightBatch | None:
    pid = producer.producer_id
    reconnected = False
    while not control.stop.is_set():
        partition = rng.randrange(state.partitions)
        base_seq = state.next_seq.get((pid, partition), 0)
        batch = _make_batch(round_num, pid, partition, base_seq, rng)
        pending = InFlightBatch(partition, base_seq, batch)
        while True:
            try:
                base_offset = await producer.produce(TOPIC, partition, batch)
                break
            except OSError, TimeoutError, ProtocolError:
                if control.killing or reconnected:
                    return pending
                reconnected = True
            except RequestFailedError as exc:
                if exc.error is ErrorCode.STORAGE_ERROR and control.killing:
                    return pending
                raise
        reconnected = True
        _record_acked(state, pid, pending, base_offset)
        control.acked_in_round += len(batch)
        control.progress.set()
        await asyncio.sleep(0)
    return None


async def _consumer_worker(
    port: int,
    group: str,
    state: NodeTestState,
    control: RoundControl,
    rng: random.Random,
) -> dict[int, int]:
    in_flight_commits: dict[int, int] = {}
    client = Client(HOST, port, timeout=2.0)
    try:
        await client.connect()
        while not control.stop.is_set():
            partition = rng.randrange(state.partitions)
            cursor = state.next_read[(group, partition)]
            try:
                records, _ = await client.fetch(TOPIC, partition, cursor)
            except OSError, TimeoutError, ProtocolError:
                if control.killing:
                    return in_flight_commits
                raise
            if not records:
                await asyncio.sleep(0.005)
                continue
            target = records[-1].offset + 1
            in_flight_commits[partition] = target
            try:
                await client.commit_offset(group, TOPIC, partition, target)
            except OSError, TimeoutError, ProtocolError:
                if control.killing:
                    return in_flight_commits
                raise
            except RequestFailedError as exc:
                if exc.error is ErrorCode.STORAGE_ERROR and control.killing:
                    return in_flight_commits
                raise
            del in_flight_commits[partition]
            state.committed_acked[(group, partition)] = target
            state.next_read[(group, partition)] = target
            await asyncio.sleep(0)
    finally:
        await client.close()
    return in_flight_commits


async def _read_all_records(client: Client, topic: str, partition: int) -> tuple[list[Record], int]:
    all_records: list[Record] = []
    offset = 0
    while True:
        batch, high_watermark = await client.fetch(topic, partition, offset)
        if not batch:
            return all_records, high_watermark
        all_records.extend(batch)
        offset = batch[-1].offset + 1
        if offset >= high_watermark:
            return all_records, high_watermark


def _verify_partition_records(
    partition: int,
    records: list[Record],
    high_watermark: int,
    acked: dict[int, ExpectedRecord],
) -> None:
    if len(records) != high_watermark:
        raise AssertionError(
            f"partition {partition}: read {len(records)} records, "
            f"high_watermark is {high_watermark}"
        )
    if len(acked) != high_watermark:
        raise AssertionError(
            f"partition {partition}: acked {len(acked)} records, log has {high_watermark}"
        )
    seen_values: set[bytes] = set()
    for expected_offset, rec in enumerate(records):
        if rec.offset != expected_offset:
            raise AssertionError(
                f"partition {partition}: offset gap at {expected_offset}, got {rec.offset}"
            )
        if rec.value in seen_values:
            raise AssertionError(f"partition {partition}: duplicate value {rec.value!r}")
        seen_values.add(rec.value)
        expected = acked.get(rec.offset)
        if expected is None:
            raise AssertionError(
                f"partition {partition}: unexpected record at offset {rec.offset}: {rec}"
            )
        actual = ExpectedRecord(rec.key, rec.value)
        if actual != expected:
            raise AssertionError(
                f"partition {partition} offset {rec.offset}: expected {expected}, got {actual}"
            )


async def _verify_after_restart(
    port: int,
    producers: list[IdempotentProducer],
    inflight_batches: list[InFlightBatch | None],
    inflight_commits: dict[str, dict[int, int]],
    state: NodeTestState,
) -> None:
    async with Client(HOST, port, timeout=5.0) as client:
        topics = await client.metadata()
        if topics != {TOPIC: state.partitions}:
            raise AssertionError(
                f"metadata mismatch: expected {{{TOPIC!r}: {state.partitions}}}, got {topics}"
            )

        probe_pid = await client.init_producer_id()
        if probe_pid <= state.max_producer_id:
            raise AssertionError(
                f"producer_id regressed: got {probe_pid}, max seen was {state.max_producer_id}"
            )
        state.max_producer_id = probe_pid

        for producer, pending in zip(producers, inflight_batches, strict=True):
            if pending is None:
                continue
            base_offset = await _produce_with_reconnect(
                producer, TOPIC, pending.partition, pending.records
            )
            _record_acked(state, producer.producer_id, pending, base_offset)
            state.inflight_retries += 1

        for (pid, partition), confirmed in state.last_confirmed.items():
            retry_offset = await client.produce(
                TOPIC,
                partition,
                confirmed.records,
                producer_id=pid,
                base_sequence=confirmed.base_sequence,
            )
            if retry_offset != confirmed.base_offset:
                raise AssertionError(
                    f"dedup mismatch for pid={pid} part={partition} "
                    f"seq={confirmed.base_sequence}: "
                    f"expected offset {confirmed.base_offset}, got {retry_offset}"
                )
            state.dedup_checks += 1

        high_watermarks: dict[int, int] = {}
        for partition in range(state.partitions):
            records, hwm = await _read_all_records(client, TOPIC, partition)
            high_watermarks[partition] = hwm
            _verify_partition_records(partition, records, hwm, state.acked[partition])

        for group in state.groups:
            group_inflight = inflight_commits.get(group, {})
            for partition in range(state.partitions):
                actual = await client.fetch_offset(group, TOPIC, partition)
                acked_off = state.committed_acked[(group, partition)]
                inflight_off = group_inflight.get(partition)
                allowed: set[int | None] = {acked_off}
                if inflight_off is not None:
                    allowed.add(inflight_off)
                if actual not in allowed:
                    raise AssertionError(
                        f"offset mismatch for group={group} part={partition}: "
                        f"got {actual}, allowed {allowed}"
                    )
                if actual is not None and not 0 <= actual <= high_watermarks[partition]:
                    raise AssertionError(
                        f"committed offset {actual} outside [0, {high_watermarks[partition]}] "
                        f"for group={group} part={partition}"
                    )
                state.committed_acked[(group, partition)] = actual
                state.next_read[(group, partition)] = 0 if actual is None else actual


async def _run_test(args: argparse.Namespace, work_dir: Path, seed: int) -> None:
    rng = random.Random(seed)
    data_dir = work_dir / "data"
    port = _free_port()
    state = NodeTestState.create(args.partitions, GROUPS)
    producers = [
        IdempotentProducer(HOST, port, timeout=2.0, max_retries=0) for _ in range(args.producers)
    ]

    proc = await _start_broker(
        data_dir,
        port,
        args.segment_bytes,
        args.fsync_interval_ms,
        work_dir / "broker_round_0.log",
    )
    try:
        async with Client(HOST, port, timeout=5.0) as admin:
            await admin.create_topic(TOPIC, args.partitions)
        for producer in producers:
            await producer.start()
            state.max_producer_id = max(state.max_producer_id, producer.producer_id)

        for round_num in range(1, args.rounds + 1):
            control = RoundControl()
            producer_tasks = [
                asyncio.create_task(
                    _producer_worker(
                        producer,
                        round_num,
                        state,
                        control,
                        random.Random(rng.getrandbits(64)),
                    )
                )
                for producer in producers
            ]
            consumer_tasks = {
                group: asyncio.create_task(
                    _consumer_worker(
                        port,
                        group,
                        state,
                        control,
                        random.Random(rng.getrandbits(64)),
                    )
                )
                for group in GROUPS
            }

            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(control.progress.wait(), 2.0)
            run_s = rng.uniform(args.min_run_ms, args.max_run_ms) / 1000
            await asyncio.sleep(run_s)

            if proc.returncode is not None:
                log_text = _read_log_text(work_dir / f"broker_round_{round_num - 1}.log")
                raise RuntimeError(
                    f"broker died unexpectedly in round {round_num} "
                    f"(exit {proc.returncode}):\n{log_text}"
                )

            control.killing = True
            await _kill_process(proc)
            control.stop.set()

            inflight_batches = await asyncio.gather(*producer_tasks)
            consumer_results = await asyncio.gather(*consumer_tasks.values())
            inflight_commits = dict(zip(consumer_tasks.keys(), consumer_results, strict=True))

            proc = await _start_broker(
                data_dir,
                port,
                args.segment_bytes,
                args.fsync_interval_ms,
                work_dir / f"broker_round_{round_num}.log",
            )
            await _verify_after_restart(port, producers, inflight_batches, inflight_commits, state)

            total_records = sum(len(part) for part in state.acked.values())
            total_segments = sum(
                len(list((data_dir / TOPIC / str(p)).glob("*.log"))) for p in range(args.partitions)
            )
            print(
                f"round {round_num:2d}/{args.rounds}: ok | "
                f"records={total_records} segments={total_segments} "
                f"inflight_retries={state.inflight_retries} dedup_checks={state.dedup_checks}"
            )
    finally:
        for producer in producers:
            with contextlib.suppress(Exception):
                await producer.close()
        await _kill_process(proc)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="End-to-end TCP crash test for a running PyQueue broker."
    )
    parser.add_argument("--rounds", type=int, default=10, help="crash/restart rounds (default: 10)")
    parser.add_argument("--partitions", type=int, default=3, help="partitions (default: 3)")
    parser.add_argument(
        "--producers", type=int, default=2, help="concurrent producers (default: 2)"
    )
    parser.add_argument(
        "--segment-bytes",
        type=int,
        default=4096,
        help="segment rotation size in bytes (default: 4096)",
    )
    parser.add_argument(
        "--fsync-interval-ms",
        type=int,
        default=0,
        help="0 to fsync every batch (default), or N ms for periodic background fsync",
    )
    parser.add_argument(
        "--min-run-ms",
        type=int,
        default=150,
        help="minimum load duration before kill in ms (default: 150)",
    )
    parser.add_argument(
        "--max-run-ms",
        type=int,
        default=450,
        help="maximum load duration before kill in ms (default: 450)",
    )
    parser.add_argument("--seed", type=int, default=None, help="random seed for reproducibility")
    parser.add_argument(
        "--keep-dir",
        type=Path,
        default=None,
        help="directory for broker data and logs (kept after run)",
    )
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("--rounds must be >= 1")
    if args.partitions < 1:
        parser.error("--partitions must be >= 1")
    if args.producers < 1:
        parser.error("--producers must be >= 1")
    if args.segment_bytes < 256:
        parser.error("--segment-bytes must be >= 256")
    if args.fsync_interval_ms < 0:
        parser.error("--fsync-interval-ms must be >= 0")
    if args.min_run_ms < 0 or args.max_run_ms < args.min_run_ms:
        parser.error("require 0 <= --min-run-ms <= --max-run-ms")
    return args


def main() -> None:
    args = parse_args()
    seed = args.seed if args.seed is not None else random.randrange(2**32)
    keep = args.keep_dir is not None
    if args.keep_dir is not None:
        work_dir = args.keep_dir
        work_dir.mkdir(parents=True, exist_ok=True)
    else:
        work_dir = Path(tempfile.mkdtemp(prefix="pyqueue-node-crash-"))

    print(
        f"PyQueue node crash test: rounds={args.rounds}, partitions={args.partitions}, "
        f"producers={args.producers}, segment_bytes={args.segment_bytes}, "
        f"fsync_interval_ms={args.fsync_interval_ms}, seed={seed}"
    )
    try:
        asyncio.run(_run_test(args, work_dir, seed))
    except BaseException:
        print(f"FAILED — data and broker logs kept in: {work_dir}", file=sys.stderr)
        raise
    else:
        print("ALL ROUNDS PASSED")
        if not keep:
            shutil.rmtree(work_dir, ignore_errors=True)


if __name__ == "__main__":
    main()
