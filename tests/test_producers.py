import os
import struct
import zlib
from pathlib import Path

import pytest

from pyqueue.lock import DirectoryLockedError
from pyqueue.log import Log, LogError, LogFailedError
from pyqueue.producers import (
    _STATE_FILE,
    _TMP_FILE,
    DuplicateSequenceError,
    OutOfOrderSequenceError,
    ProducerIdStore,
    ProducerState,
    ProducerStoreCorruptError,
)
from pyqueue.record import MAX_INT64, Record


def store_dir(tmp_path: Path) -> Path:
    return tmp_path / "~producers"


def test_allocate_is_monotonic_and_survives_restart(tmp_path: Path) -> None:
    store = ProducerIdStore(store_dir(tmp_path))
    assert store.next_id == 0
    assert not store.is_known(0)
    assert [store.allocate(), store.allocate(), store.allocate()] == [0, 1, 2]
    assert store.is_known(0)
    assert store.is_known(2)
    assert not store.is_known(3)
    assert not store.is_known(-1)
    store.close()
    store.close()  # idempotent
    assert store.closed

    reopened = ProducerIdStore(store_dir(tmp_path))
    assert reopened.next_id == 3
    assert reopened.is_known(2)
    assert reopened.allocate() == 3
    reopened.close()


def test_unfinished_temp_file_is_cleaned_up_on_open(tmp_path: Path) -> None:
    directory = store_dir(tmp_path)
    store = ProducerIdStore(directory)
    assert store.allocate() == 0
    store.close()

    (directory / _TMP_FILE).write_bytes(b"half written")
    reopened = ProducerIdStore(directory)
    assert reopened.next_id == 1
    assert not (directory / _TMP_FILE).exists()
    reopened.close()


@pytest.mark.parametrize(
    "corrupt_data",
    [
        b"",
        b"short",
        bytes(12),  # wrong crc32 for payload of zeros
        bytes(13),
    ],
)
def test_corrupt_state_file_refuses_to_open(tmp_path: Path, corrupt_data: bytes) -> None:
    directory = store_dir(tmp_path)
    directory.mkdir()
    (directory / _STATE_FILE).write_bytes(corrupt_data)
    with pytest.raises(ProducerStoreCorruptError):
        ProducerIdStore(directory)
    # Lock was released on failed open.
    (directory / _STATE_FILE).unlink()
    ProducerIdStore(directory).close()


def test_negative_persisted_id_refuses_to_open(tmp_path: Path) -> None:
    directory = store_dir(tmp_path)
    directory.mkdir()
    payload = struct.pack(">q", -5)
    (directory / _STATE_FILE).write_bytes(struct.pack(">I", zlib.crc32(payload)) + payload)
    with pytest.raises(ProducerStoreCorruptError, match="invalid next producer ID"):
        ProducerIdStore(directory)


def test_second_store_on_same_directory_is_rejected(tmp_path: Path) -> None:
    store = ProducerIdStore(store_dir(tmp_path))
    try:
        with pytest.raises(DirectoryLockedError):
            ProducerIdStore(store_dir(tmp_path))
    finally:
        store.close()


def test_failed_fsync_stops_allocations_until_reopen(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = ProducerIdStore(store_dir(tmp_path))
    assert store.allocate() == 0

    def failing_fsync(fd: int) -> None:
        raise OSError("disk error")

    monkeypatch.setattr(os, "fsync", failing_fsync)
    with pytest.raises(OSError):
        store.allocate()
    monkeypatch.undo()
    assert store.next_id == 1  # not incremented on failure
    with pytest.raises(LogFailedError):
        store.allocate()
    store.close()

    reopened = ProducerIdStore(store_dir(tmp_path))
    assert reopened.allocate() == 1
    reopened.close()


def test_exhausted_ids_raises(tmp_path: Path) -> None:
    store = ProducerIdStore(store_dir(tmp_path))
    store._next_id = MAX_INT64 + 1
    with pytest.raises(LogError, match="exhausted"):
        store.allocate()
    store.close()


def test_closed_store_rejects_operations(tmp_path: Path) -> None:
    store = ProducerIdStore(store_dir(tmp_path))
    store.close()
    with pytest.raises(LogError, match="closed"):
        _ = store.next_id
    with pytest.raises(LogError, match="closed"):
        store.is_known(0)
    with pytest.raises(LogError, match="closed"):
        store.allocate()


# --- ProducerState ---------------------------------------------------------------


def test_invalid_max_batches_is_rejected() -> None:
    with pytest.raises(ValueError):
        ProducerState(max_batches=0)


def test_state_accepts_sequential_batches_and_deduplicates_recent_window() -> None:
    state = ProducerState(max_batches=3)
    assert state.next_sequence(1) == 0
    assert state.check(1, 0, 2) is None
    state.record(1, 0, 2, base_offset=10)
    assert state.next_sequence(1) == 2

    # Exact retry returns original base_offset.
    assert state.check(1, 0, 2) == 10

    # Partial or mismatched retry is rejected.
    with pytest.raises(DuplicateSequenceError):
        state.check(1, 0, 1)
    with pytest.raises(DuplicateSequenceError):
        state.check(1, 1, 1)
    with pytest.raises(DuplicateSequenceError):
        state.check(1, 0, 3)

    # Advance through 3 more batches so batch 0 falls out of the window of 3.
    state.record(1, 2, 1, base_offset=12)
    state.record(1, 3, 2, base_offset=13)
    state.record(1, 5, 1, base_offset=15)
    assert state.check(1, 2, 1) == 12
    assert state.check(1, 3, 2) == 13
    assert state.check(1, 5, 1) == 15
    with pytest.raises(DuplicateSequenceError):
        state.check(1, 0, 2)


def test_state_rejects_out_of_order_and_invalid_count() -> None:
    state = ProducerState()
    with pytest.raises(ValueError):
        state.check(1, 0, 0)
    with pytest.raises(OutOfOrderSequenceError):
        state.check(1, 1, 1)  # first batch must start at 0
    state.record(1, 0, 2, base_offset=0)
    with pytest.raises(OutOfOrderSequenceError):
        state.check(1, 3, 1)  # gap: expected 2


def test_state_recovers_from_log_with_interleaved_producers(tmp_path: Path) -> None:
    with Log(tmp_path) as log:
        log.append(b"plain")  # offset 0, non-idempotent
        log.append_batch([(b"a", None), (b"b", None)], producer_id=1, base_sequence=0)  # 1, 2
        log.append(b"p2", producer_id=2, sequence=0)  # offset 3
        log.append_batch([(b"c", None), (b"d", None)], producer_id=1, base_sequence=2)  # 4, 5

        state = ProducerState.from_log(log)
        assert state.next_sequence(1) == 4
        assert state.next_sequence(2) == 1
        # Retries of batches before the restart return their original offsets.
        assert state.check(1, 0, 2) == 1
        assert state.check(1, 2, 2) == 4
        assert state.check(2, 0, 1) == 3
        # Spanning across two non-contiguous offset runs fails.
        with pytest.raises(DuplicateSequenceError):
            state.check(1, 1, 2)
        # Next sequence is accepted.
        assert state.check(1, 4, 1) is None


def test_state_from_records_merges_contiguous_runs() -> None:
    records = [
        Record(10, 1, None, b"a", producer_id=5, sequence=0),
        Record(11, 1, None, b"b", producer_id=5, sequence=1),
        Record(12, 2, None, b"c", producer_id=5, sequence=2),
        Record(13, 2, None, b"d", producer_id=5, sequence=3),
    ]
    state = ProducerState.from_records(records)
    assert state.check(5, 0, 2) == 10
    assert state.check(5, 2, 2) == 12
    assert state.check(5, 0, 4) == 10
    with pytest.raises(DuplicateSequenceError):
        state.check(5, 2, 3)  # extends past next_sequence (4)
