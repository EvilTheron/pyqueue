"""A log segment: one append-only file of records.

A segment is named after the offset of its first record, zero-padded to 20 digits
(`00000000000000000000.log`), so a directory listing sorts segments in offset order.

When a segment is opened, every record is checked. The first record that is incomplete,
fails its checksum or has an unexpected offset marks the end of valid data. With
`repair=True` the file is truncated there, which removes a half-written tail left by
a crash. With `repair=False` the segment refuses to open instead: this is used for
segments that were fully synced before the crash, where damage means a disk problem
rather than an interrupted write, and silently dropping data would hide it.

Every `index_interval_bytes` of log data, the position of the next record is added to
the sparse index (see `index.py`), so a record can be found by offset without reading
the segment from the start. The index is rebuilt from the records whenever the segment
is opened, so a stale or damaged index file is never trusted.

The segment does not decide when data reaches the disk: `sync()` is called by the owner
according to its fsync policy. A segment is not thread-safe.
"""

import logging
import os
import time
from collections.abc import Iterator, Sequence
from pathlib import Path
from types import TracebackType
from typing import BinaryIO, Self

from pyqueue.index import Index
from pyqueue.record import (
    LENGTH,
    MAX_RECORD_SIZE,
    MIN_LENGTH,
    NO_PRODUCER_ID,
    NO_SEQUENCE,
    CorruptRecordError,
    IncompleteRecordError,
    Record,
    RecordError,
    decode_record,
    encode_record,
)

logger = logging.getLogger(__name__)

SUFFIX = ".log"
DEFAULT_INDEX_INTERVAL_BYTES = 4096


class SegmentCorruptError(Exception):
    """A segment opened with `repair=False` contains invalid data."""


def segment_path(directory: Path, base_offset: int) -> Path:
    return directory / f"{base_offset:020d}{SUFFIX}"


class Segment:
    def __init__(
        self,
        directory: Path,
        base_offset: int,
        index_interval_bytes: int = DEFAULT_INDEX_INTERVAL_BYTES,
        *,
        repair: bool = True,
    ) -> None:
        if base_offset < 0:
            raise ValueError(f"base offset must not be negative, got {base_offset}")
        if index_interval_bytes <= 0:
            raise ValueError(f"index interval must be positive, got {index_interval_bytes}")
        self.base_offset = base_offset
        self.path = segment_path(directory, base_offset)
        self.next_offset = base_offset
        self.size = 0
        self.truncated_bytes = 0
        # The newest record timestamp, used by time-based retention; None while empty.
        self.max_timestamp_ms: int | None = None
        self._index_interval_bytes = index_interval_bytes
        self._bytes_since_index = 0
        self.path.touch(exist_ok=True)
        self._file: BinaryIO = self.path.open("r+b")
        try:
            self.index = Index(directory, base_offset)
            try:
                self._recover(repair)
            except BaseException:
                self.index.close()
                raise
        except BaseException:
            self._file.close()
            raise

    @property
    def closed(self) -> bool:
        return self._file.closed

    def append(
        self,
        value: bytes,
        key: bytes | None = None,
        timestamp_ms: int | None = None,
        *,
        producer_id: int = NO_PRODUCER_ID,
        sequence: int = NO_SEQUENCE,
    ) -> int:
        """Write a record at the end of the segment and return its offset.

        The record is encoded and validated before anything is written, so a `RecordError`
        leaves the segment unchanged. The data is handed to the operating system but not
        forced to disk; call `sync()` for that.
        """
        return self.append_batch(
            [(value, key)],
            timestamp_ms,
            producer_id=producer_id,
            base_sequence=sequence,
        )

    def append_batch(
        self,
        records: Sequence[tuple[bytes, bytes | None]],
        timestamp_ms: int | None = None,
        *,
        producer_id: int = NO_PRODUCER_ID,
        base_sequence: int = NO_SEQUENCE,
    ) -> int:
        """Write a batch of `(value, key)` records in one file write and return the first offset.

        All records are encoded and validated before writing, so a `RecordError` leaves the
        segment unchanged. Writing the whole batch as one buffer avoids leaving a partial
        batch in the OS cache if the process is killed mid-batch.
        """
        if not records:
            raise ValueError("batch must not be empty")
        if timestamp_ms is None:
            timestamp_ms = time.time_ns() // 1_000_000
        idempotent = producer_id != NO_PRODUCER_ID or base_sequence != NO_SEQUENCE
        base_offset = self.next_offset
        encoded: list[bytes] = []
        for index, (value, key) in enumerate(records):
            seq = base_sequence + index if idempotent and base_sequence >= 0 else base_sequence
            encoded.append(
                encode_record(
                    Record(base_offset + index, timestamp_ms, key, value, producer_id, seq)
                )
            )
        position = self.size
        self._file.seek(position)
        self._file.write(b"".join(encoded))
        self._file.flush()
        for index, data in enumerate(encoded):
            self._track(base_offset + index, position, len(data))
            position += len(data)
        self._note_timestamp(timestamp_ms)
        self.size = position
        self.next_offset = base_offset + len(encoded)
        return base_offset

    def read_at(self, position: int) -> tuple[Record, int]:
        """Read the record that starts at `position`. Return it and its size in bytes."""
        if not 0 <= position < self.size:
            raise ValueError(f"position {position} is outside the segment (size {self.size})")
        return self._read_raw(position)

    def find(self, offset: int) -> int:
        """Return the file position of the record with `offset`."""
        if not self.base_offset <= offset < self.next_offset:
            raise ValueError(
                f"offset {offset} is outside the segment [{self.base_offset}, {self.next_offset})"
            )
        start = self.index.lookup(offset)
        # Offsets in a segment are consecutive, so the record is always found.
        return next(position for position, record in self.records(start) if record.offset == offset)

    def records(self, position: int = 0) -> Iterator[tuple[int, Record]]:
        """Yield (position, record) pairs from `position` to the end of the segment."""
        while position < self.size:
            record, size = self._read_raw(position)
            yield position, record
            position += size

    def sync(self) -> None:
        """Force written data to disk."""
        self._file.flush()
        os.fsync(self._file.fileno())

    def close(self) -> None:
        if not self._file.closed:
            try:
                self.sync()
            finally:
                self._file.close()
                self.index.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def _read_raw(self, position: int) -> tuple[Record, int]:
        self._file.seek(position)
        prefix = self._file.read(LENGTH.size)
        if len(prefix) < LENGTH.size:
            raise IncompleteRecordError(f"no complete length prefix at position {position}")
        length: int = LENGTH.unpack(prefix)[0]
        # Check the length before reading, so a corrupt prefix cannot trigger a huge read.
        if length < MIN_LENGTH or length > MAX_RECORD_SIZE:
            raise CorruptRecordError(f"invalid record length {length} at position {position}")
        return decode_record(prefix + self._file.read(length))

    def _track(self, offset: int, position: int, size: int) -> None:
        """Add an index entry once enough bytes were written since the previous one."""
        if self._bytes_since_index >= self._index_interval_bytes:
            self.index.append(offset, position)
            self._bytes_since_index = 0
        self._bytes_since_index += size

    def _note_timestamp(self, timestamp_ms: int) -> None:
        if self.max_timestamp_ms is None or timestamp_ms > self.max_timestamp_ms:
            self.max_timestamp_ms = timestamp_ms

    def _recover(self, repair: bool) -> None:
        # The same rule as in append() runs again over every record, so the rebuilt
        # index is identical to the one written before the restart.
        self.index.clear()
        file_size = os.fstat(self._file.fileno()).st_size
        position = 0
        while position < file_size:
            try:
                record, size = self._read_raw(position)
            except RecordError as exc:
                self._handle_invalid(position, file_size, str(exc), repair)
                return
            if record.offset != self.next_offset:
                reason = f"expected offset {self.next_offset}, found {record.offset}"
                self._handle_invalid(position, file_size, reason, repair)
                return
            self._track(record.offset, position, size)
            self._note_timestamp(record.timestamp_ms)
            position += size
            self.next_offset += 1
        self.size = position

    def _handle_invalid(self, position: int, file_size: int, reason: str, repair: bool) -> None:
        if not repair:
            raise SegmentCorruptError(
                f"{self.path.name}: invalid data at position {position}: {reason}"
            )
        self._file.truncate(position)
        self.sync()
        self.size = position
        self.truncated_bytes = file_size - position
        logger.warning(
            "%s: truncated %d bytes at position %d (%s)",
            self.path.name,
            self.truncated_bytes,
            position,
            reason,
        )
