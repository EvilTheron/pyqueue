import argparse
import asyncio
import contextlib
import logging
import os
import signal
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

from pyqueue.broker import (
    DEFAULT_RETENTION_INTERVAL_MS,
    Broker,
    run_periodic_retention,
    run_periodic_sync,
)
from pyqueue.handler import RequestHandler
from pyqueue.log import DEFAULT_SEGMENT_BYTES, LogConfig
from pyqueue.server import Server

logger = logging.getLogger("pyqueue")

_LOG_LEVELS: dict[str, int] = {
    "DEBUG": logging.DEBUG,
    "INFO": logging.INFO,
    "WARNING": logging.WARNING,
    "ERROR": logging.ERROR,
    "CRITICAL": logging.CRITICAL,
}


@dataclass(frozen=True, slots=True)
class Config:
    data_dir: Path
    host: str
    port: int
    log_config: LogConfig
    retention_interval_ms: int
    log_level: int


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="pyqueue",
        description="Run a PyQueue broker. CLI flags override PYQUEUE_* environment variables.",
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=None,
        help="data directory (env: PYQUEUE_DATA_DIR, default: ./data)",
    )
    parser.add_argument(
        "--host",
        default=None,
        help="bind host (env: PYQUEUE_HOST, default: 127.0.0.1)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=None,
        help="bind port (env: PYQUEUE_PORT, default: 9092)",
    )
    parser.add_argument(
        "--segment-bytes",
        type=int,
        default=None,
        help=(
            f"segment rotation size in bytes "
            f"(env: PYQUEUE_SEGMENT_BYTES, default: {DEFAULT_SEGMENT_BYTES})"
        ),
    )
    parser.add_argument(
        "--fsync-interval-ms",
        type=int,
        default=None,
        help=(
            "0 to fsync every batch, or N ms for periodic background fsync "
            "(env: PYQUEUE_FSYNC_INTERVAL_MS, default: 0)"
        ),
    )
    parser.add_argument(
        "--retention-bytes",
        type=int,
        default=None,
        help=(
            "keep at least this many bytes per partition, delete older segments "
            "(env: PYQUEUE_RETENTION_BYTES)"
        ),
    )
    parser.add_argument(
        "--retention-ms",
        type=int,
        default=None,
        help=(
            "delete segments whose newest record is older than this many ms "
            "(env: PYQUEUE_RETENTION_MS)"
        ),
    )
    parser.add_argument(
        "--retention-interval-ms",
        type=int,
        default=None,
        help=(
            f"how often to run retention in ms "
            f"(env: PYQUEUE_RETENTION_INTERVAL_MS, default: {DEFAULT_RETENTION_INTERVAL_MS})"
        ),
    )
    parser.add_argument(
        "--log-level",
        default=None,
        help="logging level: DEBUG, INFO, WARNING, ERROR, CRITICAL (env: PYQUEUE_LOG_LEVEL)",
    )
    return parser


def _env_str(environ: Mapping[str, str], name: str) -> str | None:
    raw = environ.get(name)
    if raw is None:
        return None
    value = raw.strip()
    return value if value else None


def _env_int(environ: Mapping[str, str], name: str, parser: argparse.ArgumentParser) -> int | None:
    raw = _env_str(environ, name)
    if raw is None:
        return None
    try:
        return int(raw)
    except ValueError:
        parser.error(f"environment variable {name} must be an integer, got {raw!r}")


def parse_config(
    argv: Sequence[str] | None = None,
    environ: Mapping[str, str] | None = None,
) -> Config:
    """Resolve broker configuration from CLI flags, `PYQUEUE_*` env vars, and defaults.

    CLI flags take precedence over environment variables, which take precedence over
    defaults. Empty or whitespace-only environment variables are treated as unset.
    """
    env = os.environ if environ is None else environ
    parser = _build_parser()
    args = parser.parse_args(argv)

    cli_data_dir: Path | None = args.data_dir
    cli_host: str | None = args.host
    cli_port: int | None = args.port
    cli_segment_bytes: int | None = args.segment_bytes
    cli_fsync_interval_ms: int | None = args.fsync_interval_ms
    cli_retention_bytes: int | None = args.retention_bytes
    cli_retention_ms: int | None = args.retention_ms
    cli_retention_interval_ms: int | None = args.retention_interval_ms
    cli_log_level: str | None = args.log_level

    env_data_dir = _env_str(env, "PYQUEUE_DATA_DIR")
    if cli_data_dir is not None:
        data_dir = cli_data_dir
    elif env_data_dir is not None:
        data_dir = Path(env_data_dir)
    else:
        data_dir = Path("data")

    host = cli_host if cli_host is not None else _env_str(env, "PYQUEUE_HOST") or "127.0.0.1"

    port = cli_port if cli_port is not None else _env_int(env, "PYQUEUE_PORT", parser)
    if port is None:
        port = 9092
    if not 0 <= port <= 65535:
        parser.error(f"port must be in [0, 65535], got {port}")

    segment_bytes = (
        cli_segment_bytes
        if cli_segment_bytes is not None
        else _env_int(env, "PYQUEUE_SEGMENT_BYTES", parser)
    )
    if segment_bytes is None:
        segment_bytes = DEFAULT_SEGMENT_BYTES

    fsync_interval_ms = (
        cli_fsync_interval_ms
        if cli_fsync_interval_ms is not None
        else _env_int(env, "PYQUEUE_FSYNC_INTERVAL_MS", parser)
    )
    if fsync_interval_ms is None:
        fsync_interval_ms = 0

    retention_bytes = (
        cli_retention_bytes
        if cli_retention_bytes is not None
        else _env_int(env, "PYQUEUE_RETENTION_BYTES", parser)
    )
    retention_ms = (
        cli_retention_ms
        if cli_retention_ms is not None
        else _env_int(env, "PYQUEUE_RETENTION_MS", parser)
    )

    retention_interval_ms = (
        cli_retention_interval_ms
        if cli_retention_interval_ms is not None
        else _env_int(env, "PYQUEUE_RETENTION_INTERVAL_MS", parser)
    )
    if retention_interval_ms is None:
        retention_interval_ms = DEFAULT_RETENTION_INTERVAL_MS
    if retention_interval_ms <= 0:
        parser.error(f"retention_interval_ms must be positive, got {retention_interval_ms}")

    raw_level = (
        cli_log_level if cli_log_level is not None else _env_str(env, "PYQUEUE_LOG_LEVEL") or "INFO"
    )
    log_level = _LOG_LEVELS.get(raw_level.upper())
    if log_level is None:
        valid = ", ".join(_LOG_LEVELS)
        parser.error(f"log level must be one of {valid}, got {raw_level!r}")

    try:
        log_config = LogConfig(
            segment_bytes=segment_bytes,
            fsync_interval_ms=fsync_interval_ms,
            retention_bytes=retention_bytes,
            retention_ms=retention_ms,
        )
    except ValueError as exc:
        parser.error(str(exc))

    return Config(
        data_dir=data_dir,
        host=host,
        port=port,
        log_config=log_config,
        retention_interval_ms=retention_interval_ms,
        log_level=log_level,
    )


async def serve(
    broker: Broker,
    host: str,
    port: int,
    retention_interval_ms: int = DEFAULT_RETENTION_INTERVAL_MS,
) -> None:
    """Run the TCP server alongside any configured background maintenance tasks.

    Returns after the server and all background tasks have stopped, so the broker closes
    only after that. On POSIX, SIGTERM triggers a clean shutdown so container stops flush
    and close the broker cleanly. If a background task fails, the server stops and the
    error propagates.
    """
    loop = asyncio.get_running_loop()
    stop_event = asyncio.Event()
    sigterm_installed = False
    if sys.platform != "win32":
        with contextlib.suppress(NotImplementedError, ValueError):
            loop.add_signal_handler(signal.SIGTERM, stop_event.set)
            sigterm_installed = True

    async def wait_for_stop() -> None:
        await stop_event.wait()

    server = Server(RequestHandler(broker), host, port)
    tasks: list[asyncio.Task[None]] = [
        asyncio.create_task(server.serve_forever()),
        asyncio.create_task(wait_for_stop()),
    ]
    if broker.log_config.fsync_interval_ms > 0:
        tasks.append(asyncio.create_task(run_periodic_sync(broker)))
    if broker.log_config.retention_bytes is not None or broker.log_config.retention_ms is not None:
        tasks.append(asyncio.create_task(run_periodic_retention(broker, retention_interval_ms)))
    try:
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    finally:
        if sigterm_installed:
            loop.remove_signal_handler(signal.SIGTERM)
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    for task in done:
        task.result()


def main() -> None:
    config = parse_config()
    logging.basicConfig(
        level=config.log_level, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    # The broker is opened before the event loop starts and closed after it stops.
    with Broker(config.data_dir, config.log_config) as broker:
        logger.info("data directory %s, topics: %s", config.data_dir.resolve(), broker.topics())
        with contextlib.suppress(KeyboardInterrupt):
            asyncio.run(serve(broker, config.host, config.port, config.retention_interval_ms))
    logger.info("stopped")


if __name__ == "__main__":
    main()
