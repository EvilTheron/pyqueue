import argparse
import asyncio
import contextlib
import logging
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


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="pyqueue", description="Run a PyQueue broker.")
    parser.add_argument("--data-dir", type=Path, default=Path("data"), help="default: ./data")
    parser.add_argument("--host", default="127.0.0.1", help="default: 127.0.0.1")
    parser.add_argument("--port", type=int, default=9092, help="default: 9092")
    parser.add_argument(
        "--segment-bytes",
        type=int,
        default=DEFAULT_SEGMENT_BYTES,
        help=f"segment rotation size in bytes (default: {DEFAULT_SEGMENT_BYTES})",
    )
    parser.add_argument(
        "--fsync-interval-ms",
        type=int,
        default=0,
        help="0 to fsync every batch (default), or N ms for periodic background fsync",
    )
    parser.add_argument(
        "--retention-bytes",
        type=int,
        default=None,
        help="keep at least this many bytes per partition, delete older segments",
    )
    parser.add_argument(
        "--retention-ms",
        type=int,
        default=None,
        help="delete segments whose newest record is older than this many ms",
    )
    parser.add_argument(
        "--retention-interval-ms",
        type=int,
        default=DEFAULT_RETENTION_INTERVAL_MS,
        help=f"how often to run retention in ms (default: {DEFAULT_RETENTION_INTERVAL_MS})",
    )
    return parser.parse_args()


async def serve(
    broker: Broker,
    host: str,
    port: int,
    retention_interval_ms: int = DEFAULT_RETENTION_INTERVAL_MS,
) -> None:
    """Run the TCP server alongside any configured background maintenance tasks.

    Returns after the server and all background tasks have stopped, so the broker closes
    only after that. If a background task fails, the server stops and the error propagates.
    """
    server = Server(RequestHandler(broker), host, port)
    tasks: list[asyncio.Task[None]] = [asyncio.create_task(server.serve_forever())]
    if broker.log_config.fsync_interval_ms > 0:
        tasks.append(asyncio.create_task(run_periodic_sync(broker)))
    if broker.log_config.retention_bytes is not None or broker.log_config.retention_ms is not None:
        tasks.append(asyncio.create_task(run_periodic_retention(broker, retention_interval_ms)))
    try:
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    finally:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    for task in done:
        task.result()


def main() -> None:
    args = parse_args()
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    log_config = LogConfig(
        segment_bytes=args.segment_bytes,
        fsync_interval_ms=args.fsync_interval_ms,
        retention_bytes=args.retention_bytes,
        retention_ms=args.retention_ms,
    )
    # The broker is opened before the event loop starts and closed after it stops.
    with Broker(args.data_dir, log_config) as broker:
        logger.info("data directory %s, topics: %s", args.data_dir.resolve(), broker.topics())
        with contextlib.suppress(KeyboardInterrupt):
            asyncio.run(serve(broker, args.host, args.port, args.retention_interval_ms))
    logger.info("stopped")


if __name__ == "__main__":
    main()
