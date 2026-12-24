import asyncio
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from pyqueue.broker import (
    CREATING_SUFFIX,
    MAX_GROUP_LENGTH,
    MAX_PARTITIONS,
    OFFSETS_DIR,
    PRODUCERS_DIR,
    Broker,
    BrokerCorruptError,
    BrokerError,
    InvalidRequestError,
    RecordTooLargeError,
    TopicExistsError,
    UnknownTopicOrPartitionError,
    run_periodic_retention,
    run_periodic_sync,
    validate_topic_name,
)
from pyqueue.lock import DirectoryLock, DirectoryLockedError
from pyqueue.log import Log, LogConfig, OffsetOutOfRangeError
from pyqueue.messages import (
    MAX_RECORD_DATA_SIZE,
    ErrorCode,
    FetchResponse,
    ProduceRecord,
)
from pyqueue.producers import (
    DuplicateSequenceError,
    OutOfOrderSequenceError,
    ProducerIdStore,
    UnknownProducerIdError,
)
from pyqueue.protocol import Frame, RequestType, encode_frame


def records(*values: bytes) -> list[ProduceRecord]:
    return [ProduceRecord(value) for value in values]


def test_create_topic_and_list(tmp_path: Path) -> None:
    with Broker(tmp_path) as broker:
        broker.create_topic("orders", 3)
        broker.create_topic("audit", 1)
        assert broker.topics() == {"audit": 1, "orders": 3}
        assert sorted(p.name for p in (tmp_path / "orders").iterdir()) == ["0", "1", "2"]


def test_topics_survive_restart(tmp_path: Path) -> None:
    with Broker(tmp_path) as broker:
        broker.create_topic("orders", 2)
        broker.produce("orders", 1, records(b"a", b"b"))
    with Broker(tmp_path) as broker:
        assert broker.topics() == {"orders": 2}
        fetched, high_watermark = broker.fetch("orders", 1, 0, 1024)
        assert [record.value for record in fetched] == [b"a", b"b"]
        assert high_watermark == 2


def test_existing_topic_is_rejected(tmp_path: Path) -> None:
    with Broker(tmp_path) as broker:
        broker.create_topic("orders", 1)
        with pytest.raises(TopicExistsError):
            broker.create_topic("orders", 2)
    with Broker(tmp_path) as broker, pytest.raises(TopicExistsError):
        broker.create_topic("orders", 1)


@pytest.mark.parametrize(
    "name", ["orders", "a", "a.b_c-d", "_x", "-x", "x" * 249, "console", "com10", "nul-x"]
)
def test_valid_topic_names(name: str) -> None:
    validate_topic_name(name)


@pytest.mark.parametrize(
    "name",
    [
        "",
        ".",
        "..",
        "../escape",
        "a/b",
        "a\\b",
        ".hidden",
        "orders.",
        "Orders",
        "x" * 250,
        "a b",
        "тест",
        f"orders{CREATING_SUFFIX}",
        "con",
        "nul.txt",
        "com1",
        "lpt9.x.y",
    ],
)
def test_invalid_topic_names(tmp_path: Path, name: str) -> None:
    with Broker(tmp_path) as broker:
        with pytest.raises(InvalidRequestError):
            broker.create_topic(name, 1)
        assert broker.topics() == {}
    assert sorted(p.name for p in tmp_path.iterdir()) == [".lock", OFFSETS_DIR, PRODUCERS_DIR]


@pytest.mark.parametrize("partitions", [0, -1, MAX_PARTITIONS + 1])
def test_invalid_partition_count(tmp_path: Path, partitions: int) -> None:
    with Broker(tmp_path) as broker, pytest.raises(InvalidRequestError):
        broker.create_topic("orders", partitions)


def test_produce_and_fetch(tmp_path: Path) -> None:
    with Broker(tmp_path) as broker:
        broker.create_topic("orders", 2)
        assert broker.produce("orders", 0, [ProduceRecord(b"a", b"k"), ProduceRecord(b"b")]) == 0
        assert broker.produce("orders", 0, records(b"c")) == 2
        assert broker.produce("orders", 1, records(b"other")) == 0

        fetched, high_watermark = broker.fetch("orders", 0, 1, 1024)
        assert [(r.offset, r.key, r.value) for r in fetched] == [(1, None, b"b"), (2, None, b"c")]
        assert high_watermark == 3
        first, _ = broker.fetch("orders", 0, 0, 1024)
        assert first[0].key == b"k"
        assert first[0].timestamp_ms == first[1].timestamp_ms  # one timestamp per batch


def test_fetch_at_the_end_is_empty(tmp_path: Path) -> None:
    with Broker(tmp_path) as broker:
        broker.create_topic("orders", 1)
        assert broker.fetch("orders", 0, 0, 1024) == ([], 0)
        broker.produce("orders", 0, records(b"a"))
        assert broker.fetch("orders", 0, 1, 1024) == ([], 1)


@pytest.mark.parametrize("offset", [-1, 2])
def test_fetch_out_of_range(tmp_path: Path, offset: int) -> None:
    with Broker(tmp_path) as broker:
        broker.create_topic("orders", 1)
        broker.produce("orders", 0, records(b"a"))
        with pytest.raises(OffsetOutOfRangeError):
            broker.fetch("orders", 0, offset, 1024)


@pytest.mark.parametrize(("topic", "partition"), [("missing", 0), ("orders", 2), ("orders", -1)])
def test_unknown_topic_or_partition(tmp_path: Path, topic: str, partition: int) -> None:
    with Broker(tmp_path) as broker:
        broker.create_topic("orders", 2)
        with pytest.raises(UnknownTopicOrPartitionError):
            broker.produce(topic, partition, records(b"a"))
        with pytest.raises(UnknownTopicOrPartitionError):
            broker.fetch(topic, partition, 0, 1024)


def test_empty_produce_is_rejected(tmp_path: Path) -> None:
    with Broker(tmp_path) as broker:
        broker.create_topic("orders", 1)
        with pytest.raises(InvalidRequestError):
            broker.produce("orders", 0, [])


@pytest.mark.parametrize("max_bytes", [0, -1])
def test_invalid_max_bytes(tmp_path: Path, max_bytes: int) -> None:
    with Broker(tmp_path) as broker:
        broker.create_topic("orders", 1)
        with pytest.raises(InvalidRequestError):
            broker.fetch("orders", 0, 0, max_bytes)


def test_too_large_record_rejects_whole_batch(tmp_path: Path) -> None:
    with Broker(tmp_path) as broker:
        broker.create_topic("orders", 1)
        batch = [ProduceRecord(b"ok"), ProduceRecord(bytes(MAX_RECORD_DATA_SIZE), b"k")]
        with pytest.raises(RecordTooLargeError):
            broker.produce("orders", 0, batch)
        assert broker.fetch("orders", 0, 0, 1024) == ([], 0)


def fetch_frame(broker: Broker, offset: int, max_bytes: int) -> tuple[int, bytes]:
    fetched, high_watermark = broker.fetch("orders", 0, offset, max_bytes)
    body = FetchResponse(ErrorCode.NONE, high_watermark, tuple(fetched)).encode()
    return len(fetched), encode_frame(Frame(RequestType.FETCH, 0, body))


def test_largest_record_can_be_fetched(tmp_path: Path) -> None:
    with Broker(tmp_path) as broker:
        broker.create_topic("orders", 1)
        broker.produce("orders", 0, [ProduceRecord(bytes(MAX_RECORD_DATA_SIZE - 1), b"k")])
        count, _ = fetch_frame(broker, 0, 1)  # encoding the frame must not fail
        assert count == 1


def test_fetch_response_always_fits_in_a_frame(tmp_path: Path) -> None:
    with Broker(tmp_path) as broker:
        broker.create_topic("orders", 1)
        for _ in range(12):
            broker.produce("orders", 0, records(bytes(100_000)))
        count, _ = fetch_frame(broker, 0, 2**31 - 1)
        assert 0 < count < 12


def test_concurrent_produce_to_one_partition(tmp_path: Path) -> None:
    with Broker(tmp_path) as broker:
        broker.create_topic("orders", 1)

        def produce(number: int) -> int:
            return broker.produce("orders", 0, records(str(number).encode(), b"second"))

        with ThreadPoolExecutor(max_workers=8) as pool:
            base_offsets = list(pool.map(produce, range(100)))

        assert sorted(base_offsets) == list(range(0, 200, 2))
        fetched, high_watermark = broker.fetch("orders", 0, 0, 2**31 - 1)
        assert high_watermark == 200
        assert [record.offset for record in fetched] == list(range(200))
        for record in fetched[1::2]:
            assert record.value == b"second"  # batches were not interleaved


def test_unfinished_creation_is_removed(tmp_path: Path) -> None:
    leftover = tmp_path / f"orders{CREATING_SUFFIX}"
    (leftover / "0").mkdir(parents=True)
    with Broker(tmp_path) as broker:
        assert broker.topics() == {}
        assert not leftover.exists()
        broker.create_topic("orders", 1)


def test_creation_cleans_up_a_stale_temporary_directory(tmp_path: Path) -> None:
    with Broker(tmp_path) as broker:
        (tmp_path / f"orders{CREATING_SUFFIX}" / "7").mkdir(parents=True)
        broker.create_topic("orders", 1)
        assert broker.topics() == {"orders": 1}
        assert not (tmp_path / f"orders{CREATING_SUFFIX}").exists()


def test_files_in_data_directory_are_ignored(tmp_path: Path) -> None:
    (tmp_path / "notes.txt").write_text("hello")
    with Broker(tmp_path) as broker:
        assert broker.topics() == {}


@pytest.mark.parametrize(
    "layout",
    [
        ["Bad Name/0"],  # not a valid topic name
        ["orders/0", "orders/2"],  # gap in partitions
        ["orders/1"],  # does not start at 0
        ["orders/0", "orders/01"],  # not a canonical number
        ["orders/"],  # no partitions
    ],
)
def test_unexpected_layout_refuses_to_start(tmp_path: Path, layout: list[str]) -> None:
    for path in layout:
        (tmp_path / path).mkdir(parents=True, exist_ok=True)
    before = sorted(str(p.relative_to(tmp_path)) for p in tmp_path.rglob("*"))
    with pytest.raises(BrokerCorruptError):
        Broker(tmp_path)
    after = sorted(str(p.relative_to(tmp_path)) for p in tmp_path.rglob("*") if p.name != ".lock")
    assert after == before  # nothing was touched
    with DirectoryLock(tmp_path):  # the failed broker released its lock
        pass


def test_file_instead_of_partition_refuses_to_start(tmp_path: Path) -> None:
    (tmp_path / "orders").mkdir()
    (tmp_path / "orders" / "0").write_text("not a directory")
    with pytest.raises(BrokerCorruptError, match="file"):
        Broker(tmp_path)


def test_failed_partition_closes_opened_ones(tmp_path: Path) -> None:
    with Broker(tmp_path) as broker:
        broker.create_topic("orders", 3)
    with Log(tmp_path / "orders" / "2"), pytest.raises(DirectoryLockedError):
        Broker(tmp_path)
    # Partitions 0 and 1 and the data directory were unlocked again.
    with Broker(tmp_path) as broker:
        assert broker.topics() == {"orders": 3}


def test_second_broker_is_rejected(tmp_path: Path) -> None:
    with Broker(tmp_path), pytest.raises(DirectoryLockedError):
        Broker(tmp_path)


def test_closed_broker_rejects_operations(tmp_path: Path) -> None:
    broker = Broker(tmp_path)
    broker.create_topic("orders", 1)
    broker.close()
    broker.close()  # idempotent
    assert broker.closed
    with pytest.raises(BrokerError, match="closed"):
        broker.topics()
    with pytest.raises(BrokerError, match="closed"):
        broker.create_topic("audit", 1)
    with pytest.raises(BrokerError, match="closed"):
        broker.produce("orders", 0, records(b"a"))


def test_close_closes_every_log_and_raises_the_first_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    broker = Broker(tmp_path)
    broker.create_topic("orders", 2)
    real_close = Log.close
    closed: list[Path] = []

    def failing_close(self: Log) -> None:
        closed.append(self.directory)
        real_close(self)
        raise OSError("disk went away")

    monkeypatch.setattr(Log, "close", failing_close)
    with pytest.raises(OSError, match="disk went away"):
        broker.close()
    # The offset store's log and both partitions.
    assert sorted(path.name for path in closed) == ["0", "1", OFFSETS_DIR]
    monkeypatch.undo()
    Broker(tmp_path).close()  # the directory lock was released anyway


def test_commit_and_fetch_offsets(tmp_path: Path) -> None:
    with Broker(tmp_path) as broker:
        broker.create_topic("orders", 2)
        broker.produce("orders", 0, records(b"a", b"b"))
        assert broker.fetch_offset("billing", "orders", 0) is None
        broker.commit_offset("billing", "orders", 0, 1)
        broker.commit_offset("billing", "orders", 0, 2)  # read everything
        broker.commit_offset("audit", "orders", 0, 0)
        broker.commit_offset("billing", "orders", 1, 0)
    with Broker(tmp_path) as broker:
        assert broker.fetch_offset("billing", "orders", 0) == 2
        assert broker.fetch_offset("audit", "orders", 0) == 0
        assert broker.fetch_offset("billing", "orders", 1) == 0
        assert broker.topics() == {"orders": 2}  # ~offsets is not a topic


@pytest.mark.parametrize("offset", [-1, 3])
def test_commit_outside_the_log_is_rejected(tmp_path: Path, offset: int) -> None:
    with Broker(tmp_path) as broker:
        broker.create_topic("orders", 1)
        broker.produce("orders", 0, records(b"a", b"b"))
        with pytest.raises(OffsetOutOfRangeError):
            broker.commit_offset("billing", "orders", 0, offset)
        assert broker.fetch_offset("billing", "orders", 0) is None


@pytest.mark.parametrize("group", ["", "g" * (MAX_GROUP_LENGTH + 1)])
def test_invalid_group_is_rejected(tmp_path: Path, group: str) -> None:
    with Broker(tmp_path) as broker:
        broker.create_topic("orders", 1)
        with pytest.raises(InvalidRequestError):
            broker.commit_offset(group, "orders", 0, 0)
        with pytest.raises(InvalidRequestError):
            broker.fetch_offset(group, "orders", 0)


def test_offsets_of_unknown_topic_are_rejected(tmp_path: Path) -> None:
    with Broker(tmp_path) as broker:
        broker.create_topic("orders", 1)
        with pytest.raises(UnknownTopicOrPartitionError):
            broker.commit_offset("billing", "missing", 0, 0)
        with pytest.raises(UnknownTopicOrPartitionError):
            broker.fetch_offset("billing", "orders", 1)


def test_closed_broker_rejects_offset_requests(tmp_path: Path) -> None:
    broker = Broker(tmp_path)
    broker.create_topic("orders", 1)
    broker.close()
    with pytest.raises(BrokerError, match="closed"):
        broker.fetch_offset("billing", "orders", 0)


def test_idempotent_produce_deduplicates_and_survives_restart(tmp_path: Path) -> None:
    with Broker(tmp_path) as broker:
        broker.create_topic("orders", 2)
        pid = broker.init_producer_id()
        assert pid == 0
        assert broker.init_producer_id() == 1

        # Partition 0 and partition 1 have independent sequences.
        first = records(b"a", b"b")
        assert broker.produce("orders", 0, first, producer_id=pid, base_sequence=0) == 0
        assert broker.produce("orders", 1, records(b"x"), producer_id=pid, base_sequence=0) == 0
        # Retrying batch 0 returns the same base_offset without writing duplicates.
        assert broker.produce("orders", 0, first, producer_id=pid, base_sequence=0) == 0
        assert broker.produce("orders", 0, records(b"c"), producer_id=pid, base_sequence=2) == 2

        with pytest.raises(OutOfOrderSequenceError):
            broker.produce("orders", 0, records(b"skip"), producer_id=pid, base_sequence=4)
        with pytest.raises(DuplicateSequenceError):
            broker.produce("orders", 0, records(b"bad-size"), producer_id=pid, base_sequence=0)
        with pytest.raises(UnknownProducerIdError):
            broker.produce("orders", 0, records(b"who"), producer_id=99, base_sequence=0)
        with pytest.raises(InvalidRequestError):
            broker.produce("orders", 0, records(b"half"), producer_id=pid, base_sequence=-1)
        with pytest.raises(InvalidRequestError):
            broker.produce("orders", 0, records(b"half"), producer_id=-1, base_sequence=0)

    # After restart, producer IDs continue monotonically and retries still deduplicate.
    with Broker(tmp_path) as broker:
        assert broker.init_producer_id() == 2
        assert broker.produce("orders", 0, records(b"c"), producer_id=pid, base_sequence=2) == 2
        assert broker.produce("orders", 0, records(b"d"), producer_id=pid, base_sequence=3) == 3
        fetched, high_watermark = broker.fetch("orders", 0, 0, 1024)
        assert high_watermark == 4
        assert [r.value for r in fetched] == [b"a", b"b", b"c", b"d"]


def test_close_continues_when_producer_store_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    broker = Broker(tmp_path)
    broker.create_topic("orders", 1)
    real_close = ProducerIdStore.close

    def failing_close(self: ProducerIdStore) -> None:
        real_close(self)
        raise OSError("producer store close failed")

    monkeypatch.setattr(ProducerIdStore, "close", failing_close)
    with pytest.raises(OSError, match="producer store close failed"):
        broker.close()
    monkeypatch.undo()
    with pytest.raises(BrokerError, match="closed"):
        broker.init_producer_id()
    Broker(tmp_path).close()  # all locks were released despite the error


# --- maintenance: sync_all & apply_retention -------------------------------------


def test_sync_all_syncs_every_partition_and_continues_on_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = LogConfig(fsync_interval_ms=1000)
    with Broker(tmp_path, config) as broker:
        broker.create_topic("orders", 2)
        broker.produce("orders", 0, records(b"a"))
        broker.produce("orders", 1, records(b"b"))

        synced: list[str] = []
        real_sync = Log.sync

        def recording_sync(self: Log) -> None:
            synced.append(self.directory.name)
            real_sync(self)

        monkeypatch.setattr(Log, "sync", recording_sync)
        broker.sync_all()
        assert sorted(synced) == ["0", "1"]

        # Failure in one partition still syncs the other and raises the error.
        synced.clear()
        broker.produce("orders", 0, records(b"c"))
        broker.produce("orders", 1, records(b"d"))

        def failing_first(self: Log) -> None:
            synced.append(self.directory.name)
            if self.directory.name == "0":
                raise OSError("disk error")
            real_sync(self)

        monkeypatch.setattr(Log, "sync", failing_first)
        with pytest.raises(OSError, match="disk error"):
            broker.sync_all()
        assert sorted(synced) == ["0", "1"]


def test_apply_retention_across_partitions_and_continues_on_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = LogConfig(segment_bytes=120, retention_bytes=150)
    with Broker(tmp_path, config) as broker:
        broker.create_topic("orders", 2)
        for _ in range(6):
            broker.produce("orders", 0, records(b"x" * 30))
            broker.produce("orders", 1, records(b"y" * 30))
        deleted = broker.apply_retention()
        assert deleted >= 2

        called: list[str] = []
        real_retention = Log.apply_retention

        def failing_first(self: Log, now_ms: int | None = None) -> int:
            called.append(self.directory.name)
            if self.directory.name == "0":
                raise OSError("delete failed")
            return real_retention(self, now_ms)

        monkeypatch.setattr(Log, "apply_retention", failing_first)
        with pytest.raises(OSError, match="delete failed"):
            broker.apply_retention()
        assert sorted(called) == ["0", "1"]


def test_maintenance_skips_closed_partition_and_rejects_closed_broker(tmp_path: Path) -> None:
    broker = Broker(tmp_path)
    broker.create_topic("orders", 1)
    broker._topics["orders"][0].log.close()
    broker.sync_all()
    assert broker.apply_retention() == 0
    broker.close()
    with pytest.raises(BrokerError, match="closed"):
        broker.sync_all()
    with pytest.raises(BrokerError, match="closed"):
        broker.apply_retention()


async def test_periodic_sync_runs_in_worker_thread(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = LogConfig(fsync_interval_ms=10)
    with Broker(tmp_path, config) as broker:
        broker.create_topic("orders", 1)
        broker.produce("orders", 0, records(b"a"))
        threads: list[threading.Thread] = []
        real_sync_all = broker.sync_all

        def recording_sync_all() -> None:
            threads.append(threading.current_thread())
            real_sync_all()

        monkeypatch.setattr(broker, "sync_all", recording_sync_all)
        task = asyncio.create_task(run_periodic_sync(broker))
        for _ in range(100):
            await asyncio.sleep(0.01)
            if threads:
                break
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert threads and threads[0] is not threading.main_thread()


async def test_periodic_sync_requires_interval_policy(tmp_path: Path) -> None:
    with Broker(tmp_path) as broker, pytest.raises(ValueError, match="periodic sync"):
        await run_periodic_sync(broker)


async def test_periodic_sync_propagates_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with Broker(tmp_path, LogConfig(fsync_interval_ms=10)) as broker:

        def failing_sync() -> None:
            raise OSError("fsync failed")

        monkeypatch.setattr(broker, "sync_all", failing_sync)
        with pytest.raises(OSError, match="fsync failed"):
            await asyncio.wait_for(run_periodic_sync(broker), timeout=1)


async def test_periodic_retention_runs_in_worker_thread(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = LogConfig(segment_bytes=120, retention_bytes=150)
    with Broker(tmp_path, config) as broker:
        broker.create_topic("orders", 1)
        for _ in range(6):
            broker.produce("orders", 0, records(b"x" * 30))
        threads: list[threading.Thread] = []
        deleted_counts: list[int] = []
        real_apply = broker.apply_retention

        def recording_apply(now_ms: int | None = None) -> int:
            threads.append(threading.current_thread())
            count = real_apply(now_ms)
            deleted_counts.append(count)
            return count

        monkeypatch.setattr(broker, "apply_retention", recording_apply)
        task = asyncio.create_task(run_periodic_retention(broker, interval_ms=10))
        for _ in range(100):
            await asyncio.sleep(0.01)
            if threads:
                break
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert threads and threads[0] is not threading.main_thread()
        assert sum(deleted_counts) >= 1


async def test_periodic_retention_validation_and_error_propagation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with Broker(tmp_path) as broker, pytest.raises(ValueError, match="no retention"):
        await run_periodic_retention(broker, interval_ms=10)
    with (
        Broker(tmp_path, LogConfig(retention_ms=1000)) as broker,
        pytest.raises(ValueError, match="positive"),
    ):
        await run_periodic_retention(broker, interval_ms=0)
    with Broker(tmp_path, LogConfig(retention_ms=1000)) as broker:

        def failing_retention() -> int:
            raise OSError("retention failed")

        monkeypatch.setattr(broker, "apply_retention", failing_retention)
        with pytest.raises(OSError, match="retention failed"):
            await asyncio.wait_for(run_periodic_retention(broker, interval_ms=10), timeout=1)
