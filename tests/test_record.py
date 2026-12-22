import struct
import zlib

import pytest

from pyqueue.record import (
    MAX_INT32,
    MAX_INT64,
    MAX_RECORD_SIZE,
    MIN_LENGTH,
    NO_PRODUCER_ID,
    NO_SEQUENCE,
    CorruptRecordError,
    IncompleteRecordError,
    Record,
    RecordError,
    check_size,
    decode_record,
    encode_record,
    encoded_size,
)

RECORD = Record(offset=7, timestamp_ms=1_700_000_000_000, key=b"user-1", value=b"hello")
IDEMPOTENT_RECORD = Record(
    offset=7,
    timestamp_ms=1_700_000_000_000,
    key=b"user-1",
    value=b"hello",
    producer_id=42,
    sequence=9,
)


def test_encode_layout() -> None:
    data = encode_record(RECORD)
    body = (
        struct.pack(">Qqqii", 7, 1_700_000_000_000, NO_PRODUCER_ID, NO_SEQUENCE, 6)
        + b"user-1"
        + b"hello"
    )
    assert data == struct.pack(">II", 4 + len(body), zlib.crc32(body)) + body


def test_encode_layout_with_producer_metadata() -> None:
    data = encode_record(IDEMPOTENT_RECORD)
    body = struct.pack(">Qqqii", 7, 1_700_000_000_000, 42, 9, 6) + b"user-1" + b"hello"
    assert data == struct.pack(">II", 4 + len(body), zlib.crc32(body)) + body


@pytest.mark.parametrize(
    "record",
    [
        RECORD,
        IDEMPOTENT_RECORD,
        Record(0, 0, None, b"no key"),
        Record(1, 0, b"", b"empty key", producer_id=0, sequence=0),
        Record(2, -1, b"key", b"", producer_id=MAX_INT64, sequence=MAX_INT32),
        Record(2**64 - 1, 2**63 - 1, None, bytes(range(256)) * 100),
    ],
)
def test_roundtrip(record: Record) -> None:
    data = encode_record(record)
    assert decode_record(data) == (record, len(data))
    assert encoded_size(record) == len(data)


def test_decodes_records_one_after_another() -> None:
    records = [Record(i, i, None, f"value {i}".encode()) for i in range(3)]
    data = b"".join(encode_record(r) for r in records)
    position = 0
    decoded = []
    while position < len(data):
        record, size = decode_record(data, position)
        decoded.append(record)
        position += size
    assert decoded == records


@pytest.mark.parametrize("cut", range(len(encode_record(RECORD))))
def test_truncated_record_is_incomplete(cut: int) -> None:
    with pytest.raises(IncompleteRecordError):
        decode_record(encode_record(RECORD)[:cut])


@pytest.mark.parametrize("index", range(4, len(encode_record(RECORD))))
def test_any_flipped_byte_after_length_is_detected(index: int) -> None:
    data = bytearray(encode_record(RECORD))
    data[index] ^= 0xFF
    with pytest.raises(CorruptRecordError):
        decode_record(bytes(data))


@pytest.mark.parametrize("length", [0, MIN_LENGTH - 1, MAX_RECORD_SIZE + 1, 2**32 - 1])
def test_invalid_length_is_corrupt(length: int) -> None:
    data = struct.pack(">I", length) + bytes(64)
    with pytest.raises(CorruptRecordError):
        decode_record(data)


@pytest.mark.parametrize("key_len", [-2, 100])
def test_invalid_key_length_is_corrupt(key_len: int) -> None:
    # A valid checksum over a bad key length: only the key length check can catch it.
    body = struct.pack(">Qqqii", 0, 0, NO_PRODUCER_ID, NO_SEQUENCE, key_len) + b"abc"
    data = struct.pack(">II", 4 + len(body), zlib.crc32(body)) + body
    with pytest.raises(CorruptRecordError):
        decode_record(data)


@pytest.mark.parametrize(
    ("producer_id", "sequence"),
    [(0, -1), (-1, 0), (-2, -1), (-1, -2), (MAX_INT64 + 1, 0), (0, MAX_INT32 + 1)],
)
def test_encode_rejects_invalid_producer_metadata(producer_id: int, sequence: int) -> None:
    with pytest.raises(RecordError):
        encode_record(Record(0, 0, None, b"", producer_id=producer_id, sequence=sequence))


@pytest.mark.parametrize(("producer_id", "sequence"), [(0, -1), (-1, 0), (-2, -2)])
def test_decode_rejects_invalid_producer_metadata(producer_id: int, sequence: int) -> None:
    body = struct.pack(">Qqqii", 0, 0, producer_id, sequence, -1)
    data = struct.pack(">II", 4 + len(body), zlib.crc32(body)) + body
    with pytest.raises(CorruptRecordError, match="producer metadata"):
        decode_record(data)


@pytest.mark.parametrize("offset", [-1, 2**64])
def test_encode_rejects_out_of_range_offset(offset: int) -> None:
    with pytest.raises(RecordError):
        encode_record(Record(offset, 0, None, b""))


def test_encode_rejects_oversized_record() -> None:
    with pytest.raises(RecordError):
        encode_record(Record(0, 0, None, bytes(MAX_RECORD_SIZE)))


def test_check_size_matches_encode() -> None:
    key = b"k"
    largest = bytes(MAX_RECORD_SIZE - encoded_size(Record(0, 0, key, b"")) + 4)
    check_size(key, largest)
    encode_record(Record(0, 0, key, largest))
    with pytest.raises(RecordError):
        check_size(key, largest + b"x")
    with pytest.raises(RecordError):
        encode_record(Record(0, 0, key, largest + b"x"))
