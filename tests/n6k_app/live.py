"""An app on a real port, and a real DuckDB client of it."""

import asyncio
import socket
import threading
import time
from contextlib import contextmanager
from typing import Any, Iterator

import uvicorn

from n6k_app.selftest import client_connection


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


@contextmanager
def running(app: Any) -> Iterator[str]:
    """``host:port``, once ``app`` has started."""
    port = free_port()
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning"))
    thread = threading.Thread(target=lambda: asyncio.run(server.serve()))
    thread.start()
    try:
        deadline = time.monotonic() + 20
        while not server.started:
            assert thread.is_alive() and time.monotonic() < deadline, "the app did not start"
            time.sleep(0.02)
        yield f"127.0.0.1:{port}"
    finally:
        server.should_exit = True
        thread.join(timeout=20)


def rows(at: str, catalog: str, sql: str) -> list[tuple[Any, ...]]:
    """``sql`` by a client that attached ``n6k://{at}`` as ``catalog``."""
    con = client_connection()
    try:
        con.execute(f"ATTACH 'n6k://{at}' AS {catalog} (TYPE n6k)")
        return con.execute(sql).fetchall()
    finally:
        con.close()
