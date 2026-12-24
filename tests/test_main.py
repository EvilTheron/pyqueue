import asyncio
import logging
import os
import signal
import sys
from pathlib import Path

import pytest

import pyqueue.__main__ as main_module
from pyqueue.__main__ import Config, parse_config, serve
from pyqueue.broker import DEFAULT_RETENTION_INTERVAL_MS, Broker
from pyqueue.log import DEFAULT_SEGMENT_BYTES, LogConfig
from pyqueue.server import Server


def test_parse_config_defaults() -> None:
    config = parse_config([], {})
    assert config == Config(
        data_dir=Path("data"),
        host="127.0.0.1",
        port=9092,
        log_config=LogConfig(
            segment_bytes=DEFAULT_SEGMENT_BYTES,
            fsync_interval_ms=0,
            retention_bytes=None,
            retention_ms=None,
        ),
        retention_interval_ms=DEFAULT_RETENTION_INTERVAL_MS,
        log_level=logging.INFO,
    )


def test_parse_config_reads_all_env_vars() -> None:
    env = {
        "PYQUEUE_DATA_DIR": "/var/lib/pyqueue",
        "PYQUEUE_HOST": "0.0.0.0",
        "PYQUEUE_PORT": "19092",
        "PYQUEUE_SEGMENT_BYTES": "1048576",
        "PYQUEUE_FSYNC_INTERVAL_MS": "250",
        "PYQUEUE_RETENTION_BYTES": "10485760",
        "PYQUEUE_RETENTION_MS": "3600000",
        "PYQUEUE_RETENTION_INTERVAL_MS": "15000",
        "PYQUEUE_LOG_LEVEL": "debug",
    }
    config = parse_config([], env)
    assert config == Config(
        data_dir=Path("/var/lib/pyqueue"),
        host="0.0.0.0",
        port=19092,
        log_config=LogConfig(
            segment_bytes=1048576,
            fsync_interval_ms=250,
            retention_bytes=10485760,
            retention_ms=3600000,
        ),
        retention_interval_ms=15000,
        log_level=logging.DEBUG,
    )


def test_cli_flags_override_env_including_zero_values() -> None:
    env = {
        "PYQUEUE_DATA_DIR": "env-data",
        "PYQUEUE_HOST": "0.0.0.0",
        "PYQUEUE_PORT": "19092",
        "PYQUEUE_SEGMENT_BYTES": "8192",
        "PYQUEUE_FSYNC_INTERVAL_MS": "500",
        "PYQUEUE_RETENTION_BYTES": "4096",
        "PYQUEUE_RETENTION_MS": "1000",
        "PYQUEUE_RETENTION_INTERVAL_MS": "5000",
        "PYQUEUE_LOG_LEVEL": "ERROR",
    }
    config = parse_config(
        [
            "--data-dir",
            "cli-data",
            "--host",
            "127.0.0.1",
            "--port",
            "0",
            "--segment-bytes",
            "16384",
            "--fsync-interval-ms",
            "0",
            "--retention-bytes",
            "65536",
            "--retention-ms",
            "2000",
            "--retention-interval-ms",
            "3000",
            "--log-level",
            "warning",
        ],
        env,
    )
    assert config == Config(
        data_dir=Path("cli-data"),
        host="127.0.0.1",
        port=0,
        log_config=LogConfig(
            segment_bytes=16384,
            fsync_interval_ms=0,
            retention_bytes=65536,
            retention_ms=2000,
        ),
        retention_interval_ms=3000,
        log_level=logging.WARNING,
    )


def test_empty_env_vars_fall_back_to_defaults() -> None:
    env = {
        "PYQUEUE_DATA_DIR": "   ",
        "PYQUEUE_HOST": "",
        "PYQUEUE_PORT": "",
        "PYQUEUE_SEGMENT_BYTES": " ",
        "PYQUEUE_FSYNC_INTERVAL_MS": "",
        "PYQUEUE_RETENTION_BYTES": "",
        "PYQUEUE_RETENTION_MS": "  ",
        "PYQUEUE_RETENTION_INTERVAL_MS": "",
        "PYQUEUE_LOG_LEVEL": "",
    }
    assert parse_config([], env) == parse_config([], {})


@pytest.mark.parametrize(
    ("argv", "env", "expected_error"),
    [
        ([], {"PYQUEUE_PORT": "not-an-int"}, "PYQUEUE_PORT"),
        ([], {"PYQUEUE_RETENTION_BYTES": "10MB"}, "PYQUEUE_RETENTION_BYTES"),
        ([], {"PYQUEUE_PORT": "-1"}, "port"),
        ([], {"PYQUEUE_PORT": "65536"}, "port"),
        (["--port", "70000"], {}, "port"),
        ([], {"PYQUEUE_SEGMENT_BYTES": "0"}, "segment_bytes"),
        ([], {"PYQUEUE_FSYNC_INTERVAL_MS": "-5"}, "fsync_interval_ms"),
        ([], {"PYQUEUE_RETENTION_BYTES": "0"}, "retention_bytes"),
        ([], {"PYQUEUE_RETENTION_MS": "0"}, "retention_ms"),
        ([], {"PYQUEUE_RETENTION_INTERVAL_MS": "0"}, "retention_interval_ms"),
        (["--retention-interval-ms", "-1"], {}, "retention_interval_ms"),
        ([], {"PYQUEUE_LOG_LEVEL": "TRACE"}, "log level"),
        (["--log-level", "verbose"], {}, "log level"),
    ],
)
def test_parse_config_rejects_invalid_values(
    argv: list[str],
    env: dict[str, str],
    expected_error: str,
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(SystemExit) as exc_info:
        parse_config(argv, env)
    assert exc_info.value.code == 2
    assert expected_error in capsys.readouterr().err


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX SIGTERM handling")
async def test_serve_stops_cleanly_on_sigterm(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    started = asyncio.Event()
    cancelled = False

    async def fake_serve_forever(self: Server) -> None:
        nonlocal cancelled
        started.set()
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            cancelled = True
            raise

    monkeypatch.setattr(Server, "serve_forever", fake_serve_forever)
    with Broker(tmp_path) as broker:
        task = asyncio.create_task(serve(broker, "127.0.0.1", 0))
        await asyncio.wait_for(started.wait(), timeout=2.0)
        os.kill(os.getpid(), signal.SIGTERM)
        await asyncio.wait_for(task, timeout=2.0)
    assert cancelled


async def test_serve_propagates_background_task_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def fake_serve_forever(self: Server) -> None:
        await asyncio.Future()

    async def failing_sync(broker: Broker) -> None:
        raise OSError("disk full")

    monkeypatch.setattr(Server, "serve_forever", fake_serve_forever)
    monkeypatch.setattr(main_module, "run_periodic_sync", failing_sync)
    with (
        Broker(tmp_path, LogConfig(fsync_interval_ms=50)) as broker,
        pytest.raises(OSError, match="disk full"),
    ):
        await asyncio.wait_for(serve(broker, "127.0.0.1", 0), timeout=2.0)
