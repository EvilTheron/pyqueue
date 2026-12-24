import os
from pathlib import Path

import pytest

from pyqueue.index import Index, index_path
from pyqueue.record import MAX_RECORD_SIZE, Record, RecordError, encode_record
from pyqueue.segment import Segment, SegmentCorruptError, segment_path


def fill(directory: Path, count: int, base_offset: int = 0) -> Segment:
    segment = Segment(directory, base_offset)
    for i in range(count):
        segment.append(f"value {i}".encode(), key=f"key {i}".encode(), timestamp_ms=i)
    return segment


def test_new_segment_is_empty(tmp_path: Path) -> None:
    with Segment(tmp_path, 0) as segment:
        assert segment.path.name == "00000000000000000000.log"
        assert segment.size == 0
        assert segment.next_offset == 0
        assert list(segment.records()) == []


def test_negative_base_offset_is_rejected(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        Segment(tmp_path, -1)


def test_append_assigns_offsets_from_base(tmp_path: Path) -> None:
    with Segment(tmp_path, 100) as segment:
        assert [segment.append(b"a"), segment.append(b"b"), segment.append(b"c")] == [100, 101, 102]
        assert segment.next_offset == 103


def test_append_fills_timestamp_when_missing(tmp_path: Path) -> None:
    with Segment(tmp_path, 0) as segment:
        segment.append(b"a")
        _, record = next(segment.records())
        assert record.timestamp_ms > 1_600_000_000_000


def test_records_and_read_at(tmp_path: Path) -> None:
    with fill(tmp_path, 3) as segment:
        pairs = list(segment.records())
        assert [r.offset for _, r in pairs] == [0, 1, 2]
        assert pairs[1][1] == Record(1, 1, b"key 1", b"value 1")
        position, record = pairs[2]
        assert segment.read_at(position)[0] == record
        assert list(segment.records(position)) == [pairs[2]]


@pytest.mark.parametrize("position", [-1, 10_000])
def test_read_at_outside_segment_raises(tmp_path: Path, position: int) -> None:
    with fill(tmp_path, 1) as segment, pytest.raises(ValueError):
        segment.read_at(position)


def test_reopen_keeps_records_and_continues_offsets(tmp_path: Path) -> None:
    fill(tmp_path, 3, base_offset=10).close()
    with Segment(tmp_path, 10) as segment:
        assert segment.truncated_bytes == 0
        assert segment.next_offset == 13
        assert segment.append(b"next") == 13
        assert len(list(segment.records())) == 4


def test_records_see_appends_made_during_iteration(tmp_path: Path) -> None:
    with fill(tmp_path, 1) as segment:
        seen = []
        for _, record in segment.records():
            seen.append(record.offset)
            if record.offset == 0:
                segment.append(b"late")
        assert seen == [0, 1]


def corrupt_and_reopen(
    tmp_path: Path, mutate: bytes | None = None, flip: int | None = None
) -> Segment:
    """Write 3 records, damage the file, reopen. Return the reopened segment."""
    segment = fill(tmp_path, 3)
    positions = [p for p, _ in segment.records()]
    segment.close()
    path = segment_path(tmp_path, 0)
    data = bytearray(path.read_bytes())
    if flip is not None:
        data[positions[flip] + 10] ^= 0xFF  # a byte inside that record's offset field
    if mutate is not None:
        data += mutate
    path.write_bytes(bytes(data))
    return Segment(tmp_path, 0)


@pytest.mark.parametrize(
    "tail",
    [
        b"\x00\x00",  # cut inside a length prefix
        encode_record(Record(3, 0, None, b"half written"))[:-3],  # cut inside a record
        b"\xff\xff\xff\xff" + bytes(100),  # garbage length
    ],
)
def test_damaged_tail_is_truncated(tmp_path: Path, tail: bytes) -> None:
    with corrupt_and_reopen(tmp_path, mutate=tail) as segment:
        assert segment.truncated_bytes == len(tail)
        assert segment.next_offset == 3
        assert os.path.getsize(segment.path) == segment.size
        assert segment.append(b"after recovery") == 3
        assert [r.offset for _, r in segment.records()] == [0, 1, 2, 3]


def test_checksum_failure_drops_record_and_everything_after(tmp_path: Path) -> None:
    with corrupt_and_reopen(tmp_path, flip=1) as segment:
        assert [r.offset for _, r in segment.records()] == [0]
        assert segment.next_offset == 1


def test_record_with_unexpected_offset_is_truncated(tmp_path: Path) -> None:
    # A valid record (correct checksum) whose offset breaks the sequence.
    stray = encode_record(Record(7, 0, None, b"wrong offset"))
    with corrupt_and_reopen(tmp_path, mutate=stray) as segment:
        assert segment.truncated_bytes == len(stray)
        assert segment.next_offset == 3


def test_sync_calls_fsync(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[int] = []
    real_fsync = os.fsync

    def counting_fsync(fd: int) -> None:
        calls.append(fd)
        real_fsync(fd)

    with Segment(tmp_path, 0) as segment:
        monkeypatch.setattr(os, "fsync", counting_fsync)
        segment.append(b"a")
        assert calls == []  # append alone does not force data to disk
        segment.sync()
        assert len(calls) == 1


def test_close_is_idempotent(tmp_path: Path) -> None:
    segment = fill(tmp_path, 1)
    segment.close()
    segment.close()


def test_failed_recovery_closes_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fill(tmp_path, 1).close()

    def broken_recover(self: Segment, repair: bool) -> None:
        raise OSError("disk error")

    monkeypatch.setattr(Segment, "_recover", broken_recover)
    with pytest.raises(OSError):
        Segment(tmp_path, 0)
    # On Windows an open handle would block deletion.
    segment_path(tmp_path, 0).unlink()
    index_path(tmp_path, 0).unlink()


def test_failed_index_open_closes_log_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def broken_load(self: Index) -> None:
        raise OSError("disk error")

    monkeypatch.setattr(Index, "_load", broken_load)
    with pytest.raises(OSError):
        Segment(tmp_path, 0)
    segment_path(tmp_path, 0).unlink()


def test_invalid_index_interval_is_rejected(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        Segment(tmp_path, 0, index_interval_bytes=0)


def test_index_gets_an_entry_every_interval(tmp_path: Path) -> None:
    with Segment(tmp_path, 0, index_interval_bytes=100) as segment:
        for i in range(20):
            segment.append(b"x" * 18, timestamp_ms=i)  # 58 bytes per record
        positions = {p: r.offset for p, r in segment.records()}
        entries = segment.index.entries()
        # 58 bytes per record, entry after >= 100 bytes: every second record is indexed.
        assert [offset for offset, _ in entries] == list(range(2, 20, 2))
        assert all(positions[position] == offset for offset, position in entries)


def test_find_every_offset(tmp_path: Path) -> None:
    with Segment(tmp_path, 50, index_interval_bytes=100) as segment:
        for i in range(30):
            segment.append(f"value {i}".encode(), timestamp_ms=i)
        for position, record in segment.records():
            assert segment.find(record.offset) == position


@pytest.mark.parametrize("offset", [49, 53])
def test_find_outside_segment_raises(tmp_path: Path, offset: int) -> None:
    with fill(tmp_path, 3, base_offset=50) as segment, pytest.raises(ValueError):
        segment.find(offset)


def test_reopen_rebuilds_the_same_index(tmp_path: Path) -> None:
    with Segment(tmp_path, 0, index_interval_bytes=100) as segment:
        for i in range(20):
            segment.append(f"value {i}".encode(), timestamp_ms=i)
        before = segment.index.entries()
    index_path(tmp_path, 0).write_bytes(b"garbage")  # a damaged index file is not trusted
    with Segment(tmp_path, 0, index_interval_bytes=100) as segment:
        assert segment.index.entries() == before
        assert len(before) > 0


def test_index_does_not_point_into_truncated_tail(tmp_path: Path) -> None:
    with Segment(tmp_path, 0, index_interval_bytes=50) as segment:
        for i in range(10):
            segment.append(b"x" * 30, timestamp_ms=i)
        cut = segment.find(6)
    path = segment_path(tmp_path, 0)
    path.write_bytes(path.read_bytes()[: cut + 5])  # crash in the middle of record 6
    with Segment(tmp_path, 0, index_interval_bytes=50) as segment:
        assert segment.next_offset == 6
        assert all(position < segment.size for _, position in segment.index.entries())
        assert segment.find(5) < segment.size


def test_without_repair_damage_raises_and_file_is_untouched(tmp_path: Path) -> None:
    fill(tmp_path, 3).close()
    path = segment_path(tmp_path, 0)
    damaged = path.read_bytes() + b"\x00\x00"
    path.write_bytes(damaged)
    with pytest.raises(SegmentCorruptError):
        Segment(tmp_path, 0, repair=False)
    assert path.read_bytes() == damaged
    path.unlink()  # the failed open closed its files (Windows would refuse otherwise)


def test_without_repair_unexpected_offset_raises(tmp_path: Path) -> None:
    fill(tmp_path, 1).close()
    path = segment_path(tmp_path, 0)
    path.write_bytes(path.read_bytes() + encode_record(Record(5, 0, None, b"stray")))
    with pytest.raises(SegmentCorruptError):
        Segment(tmp_path, 0, repair=False)


def test_without_repair_valid_segment_opens(tmp_path: Path) -> None:
    fill(tmp_path, 3).close()
    with Segment(tmp_path, 0, repair=False) as segment:
        assert segment.next_offset == 3


def test_closed_property(tmp_path: Path) -> None:
    segment = Segment(tmp_path, 0)
    assert not segment.closed
    segment.close()
    assert segment.closed


def test_close_releases_files_even_if_sync_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    segment = fill(tmp_path, 1)

    def failing_fsync(fd: int) -> None:
        raise OSError("fsync failed")

    monkeypatch.setattr(os, "fsync", failing_fsync)
    with pytest.raises(OSError):
        segment.close()
    assert segment.closed
    assert segment.index.closed
    monkeypatch.undo()
    segment_path(tmp_path, 0).unlink()
    index_path(tmp_path, 0).unlink()


def test_max_timestamp_is_tracked_and_restored(tmp_path: Path) -> None:
    with Segment(tmp_path, 0) as segment:
        assert segment.max_timestamp_ms is None
        for ts in [5, 9, 7]:
            segment.append(b"a", timestamp_ms=ts)
        assert segment.max_timestamp_ms == 9
    with Segment(tmp_path, 0) as segment:
        assert segment.max_timestamp_ms == 9


def test_append_batch_writes_all_records_and_matches_reopened_index(tmp_path: Path) -> None:
    with Segment(tmp_path, 0, index_interval_bytes=64) as seg:
        base = seg.append_batch(
            [(f"val-{i}".encode() * 10, f"k-{i}".encode()) for i in range(6)],
            timestamp_ms=1000,
            producer_id=7,
            base_sequence=10,
        )
        assert base == 0
        assert seg.next_offset == 6
        index_before = seg.index.path.read_bytes()

    with Segment(tmp_path, 0, index_interval_bytes=64) as reopened:
        records = [rec for _, rec in reopened.records()]
        assert [r.offset for r in records] == list(range(6))
        assert [r.sequence for r in records] == list(range(10, 16))
        assert all(r.producer_id == 7 for r in records)
        assert reopened.index.path.read_bytes() == index_before


def test_append_batch_rejects_empty_and_invalid_record_without_writing(tmp_path: Path) -> None:
    with Segment(tmp_path, 0) as seg:
        with pytest.raises(ValueError, match="empty"):
            seg.append_batch([])
        with pytest.raises(RecordError):
            seg.append_batch([(b"ok", None), (b"x" * (MAX_RECORD_SIZE + 1), None)])
        assert seg.size == 0
        assert seg.next_offset == 0
