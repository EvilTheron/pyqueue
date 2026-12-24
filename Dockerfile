FROM python:3.14-slim

ENV PYTHONUNBUFFERED=1 \
    PYQUEUE_HOST=0.0.0.0 \
    PYQUEUE_PORT=9092 \
    PYQUEUE_DATA_DIR=/data

WORKDIR /app

COPY pyproject.toml README.md ./
COPY src ./src

RUN pip install --no-cache-dir . \
    && rm -rf /app \
    && useradd --system --create-home --home-dir /home/pyqueue pyqueue \
    && mkdir -p /data \
    && chown pyqueue:pyqueue /data

WORKDIR /data
USER pyqueue

EXPOSE 9092
VOLUME ["/data"]
STOPSIGNAL SIGTERM

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
    CMD ["python", "-c", "import asyncio, os\nfrom pyqueue.client import Client\nasync def probe():\n    port = int(os.environ.get('PYQUEUE_PORT') or '9092')\n    async with Client('127.0.0.1', port, timeout=2.0) as client:\n        await client.metadata()\nasyncio.run(probe())\n"]

ENTRYPOINT ["python", "-m", "pyqueue"]