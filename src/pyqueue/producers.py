"""Idempotent producer ID allocation and per-partition deduplication state.

Two pieces work together:

* `ProducerIdStore` lives in `data_dir/~producers` and hands out monotonically increasing
  64-bit producer IDs. Before returning an ID, it writes the next ID with a CRC32
  checksum to a temporary file, fsyncs it, atomically replaces `next_id`, and fsyncs the
  directory. A crash can never cause an already-issued ID to be handed out again.
* `ProducerState` lives in memory inside each partition and tracks the last
  `MAX_IN_FLIGHT_BATCHES` batches per producer (5, matching Kafka's default window).
  Because every record in the partition log carries `(producer_id, sequence)`, restarting
  a broker rebuilds `ProducerState` directly from the log with no separate sequence file
  that could fall out of sync after a crash.

During normal operation, retries must match a recent batch's exact `(base_sequence, count)`
to receive its original `base_offset` without writing a duplicate. After a restart, the log
stores individual records rather than batch headers, so consecutive records from the same
producer with consecutive offsets are merged into a run and any retry whose sequence span
lies within that run returns its original `base_offset`.
"""

import contextlib
import logging
import os
import struct
import threading
import zlib
from collections import deque
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Self

from pyqueue.lock import DirectoryLock
from pyqueue.log import Log, LogError, LogFailedError, fsync_directory
from pyqueue.record import MAX_INT64, NO_PRODUCER_ID, Record

logger = logging.getLogger(__name__)

_STATE_FILE = "next_id"
_TMP_FILE = "next_id~tmp"
_CRC = struct.Struct(">I")
_NEXT_ID = struct.Struct(">q")
_STATE_SIZE = _CRC.size + _NEXT_ID.size

MAX_IN_FLIGHT_BATCHES = 5


class ProducerStoreCorruptError(Exception):
    """The producer ID file on disk is damaged or contains invalid data."""


class UnknownProducerIdError(Exception):
    """The request carries a producer ID that this broker has never issued."""


class OutOfOrderSequenceError(Exception):
    """The batch sequence number skips ahead of the next expected sequence."""


class DuplicateSequenceError(Exception):
    """The batch sequence is behind the next expected one and does not match a recent batch."""


class ProducerIdStore:
    def __init__(self, directory: Path) -> None:
        self.directory = directory
        self._path = directory / _STATE_FILE
        self._tmp_path = directory / _TMP_FILE
        self._lock = threading.Lock()
        self._failure: OSError | None = None
        self._closed = False
        self._next_id = 0
        directory.mkdir(parents=True, exist_ok=True)
        self._dir_lock = DirectoryLock(directory)
        self._dir_lock.acquire()
        try:
            self._load()
        except BaseException:
            with contextlib.suppress(Exception):
                self._dir_lock.release()
            raise

    @property
    def next_id(self) -> int:
        with self._lock:
            self._check_open()
            return self._next_id

    @property
    def closed(self) -> bool:
        return self._closed

    def is_known(self, producer_id: int) -> bool:
        """Return True if `producer_id` was previously allocated by this store."""
        with self._lock:
            self._check_open()
            return 0 <= producer_id < self._next_id

    def allocate(self) -> int:
        """Allocate and durably persist the next producer ID."""
        with self._lock:
            self._check_writable()
            if self._next_id > MAX_INT64:
                raise LogError("producer IDs exhausted")
            allocated = self._next_id
            new_next = allocated + 1
            try:
                self._write_next_id(new_next)
            except OSError as exc:
                self._failure = exc
                with contextlib.suppress(OSError):
                    self._tmp_path.unlink(missing_ok=True)
                raise
            self._next_id = new_next
            return allocated

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._dir_lock.release()

    def _load(self) -> None:
        if self._tmp_path.exists():
            logger.warning("removing unfinished producer ID file %s", self._tmp_path)
            self._tmp_path.unlink()
        if not self._path.exists():
            self._next_id = 0
            return
        data = self._path.read_bytes()
        if len(data) != _STATE_SIZE:
            raise ProducerStoreCorruptError(
                f"{self._path} must be {_STATE_SIZE} bytes, got {len(data)}"
            )
        (stored_crc,) = _CRC.unpack_from(data, 0)
        payload = data[_CRC.size :]
        if zlib.crc32(payload) != stored_crc:
            raise ProducerStoreCorruptError(f"{self._path}: checksum mismatch")
        (next_id,) = _NEXT_ID.unpack(payload)
        if not 0 <= next_id <= MAX_INT64:
            raise ProducerStoreCorruptError(f"{self._path}: invalid next producer ID {next_id}")
        self._next_id = next_id

    def _write_next_id(self, value: int) -> None:
        payload = _NEXT_ID.pack(value)
        raw = _CRC.pack(zlib.crc32(payload)) + payload
        with self._tmp_path.open("wb") as file:
            file.write(raw)
            file.flush()
            os.fsync(file.fileno())
        os.replace(self._tmp_path, self._path)
        fsync_directory(self.directory)

    def _check_open(self) -> None:
        if self._closed:
            raise LogError("producer store is closed")

    def _check_writable(self) -> None:
        self._check_open()
        if self._failure is not None:
            raise LogFailedError("an earlier producer ID write failed; restart the broker") from (
                self._failure
            )


@dataclass(frozen=True, slots=True)
class _BatchEntry:
    base_sequence: int
    count: int
    base_offset: int
    exact: bool = True

    @property
    def end_sequence(self) -> int:
        return self.base_sequence + self.count


@dataclass(slots=True)
class _ProducerHistory:
    next_sequence: int
    batches: deque[_BatchEntry]


class ProducerState:
    """Tracks sequence numbers for idempotent producers writing to one partition."""

    def __init__(self, max_batches: int = MAX_IN_FLIGHT_BATCHES) -> None:
        if max_batches <= 0:
            raise ValueError(f"max_batches must be positive, got {max_batches}")
        self._max_batches = max_batches
        self._producers: dict[int, _ProducerHistory] = {}

    @classmethod
    def from_records(
        cls, records: Iterable[Record], max_batches: int = MAX_IN_FLIGHT_BATCHES
    ) -> Self:
        """Rebuild producer state by scanning persisted records from oldest to newest."""
        state = cls(max_batches)
        for record in records:
            if record.producer_id == NO_PRODUCER_ID:
                continue
            state._recover_record(record.producer_id, record.sequence, record.offset)
        return state

    @classmethod
    def from_log(cls, log: Log, max_batches: int = MAX_IN_FLIGHT_BATCHES) -> Self:
        return cls.from_records(log.iter_records(), max_batches)

    def next_sequence(self, producer_id: int) -> int:
        history = self._producers.get(producer_id)
        return 0 if history is None else history.next_sequence

    def check(self, producer_id: int, base_sequence: int, count: int) -> int | None:
        """Validate `(producer_id, base_sequence, count)` before appending.

        Return the original `base_offset` if this batch is a known duplicate (nothing
        should be written), or `None` if it is the next expected batch. Raise
        `OutOfOrderSequenceError` or `DuplicateSequenceError` otherwise.
        """
        if count <= 0:
            raise ValueError(f"batch count must be positive, got {count}")
        history = self._producers.get(producer_id)
        if history is None:
            if base_sequence == 0:
                return None
            raise OutOfOrderSequenceError(
                f"producer {producer_id}: expected sequence 0, got {base_sequence}"
            )
        if base_sequence == history.next_sequence:
            return None
        if base_sequence > history.next_sequence:
            raise OutOfOrderSequenceError(
                f"producer {producer_id}: expected sequence {history.next_sequence}, "
                f"got {base_sequence}"
            )
        for entry in history.batches:
            if entry.exact:
                if entry.base_sequence == base_sequence and entry.count == count:
                    return entry.base_offset
            elif entry.base_sequence <= base_sequence and (
                base_sequence + count <= entry.end_sequence
            ):
                return entry.base_offset + (base_sequence - entry.base_sequence)
        raise DuplicateSequenceError(
            f"producer {producer_id}: sequence {base_sequence} (count {count}) "
            f"does not match any recent batch (expected {history.next_sequence})"
        )

    def record(self, producer_id: int, base_sequence: int, count: int, base_offset: int) -> None:
        """Record a newly committed batch after it has been written to the log."""
        history = self._producers.get(producer_id)
        if history is None:
            history = _ProducerHistory(0, deque(maxlen=self._max_batches))
            self._producers[producer_id] = history
        history.batches.append(_BatchEntry(base_sequence, count, base_offset, exact=True))
        history.next_sequence = base_sequence + count

    def _recover_record(self, producer_id: int, sequence: int, offset: int) -> None:
        history = self._producers.get(producer_id)
        if history is None:
            batches: deque[_BatchEntry] = deque(maxlen=self._max_batches)
            batches.append(_BatchEntry(sequence, 1, offset, exact=False))
            self._producers[producer_id] = _ProducerHistory(sequence + 1, batches)
            return
        last = history.batches[-1]
        if sequence == last.end_sequence and offset == last.base_offset + last.count:
            history.batches[-1] = _BatchEntry(
                last.base_sequence, last.count + 1, last.base_offset, exact=False
            )
        else:
            history.batches.append(_BatchEntry(sequence, 1, offset, exact=False))
        if sequence + 1 > history.next_sequence:
            history.next_sequence = sequence + 1
