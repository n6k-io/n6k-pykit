"""Serve a file's databases over a Unix-domain socket the worker listens on
(``run_listen``). Framing: ``stream``.

The dialer authenticates each connection; the worker serves via ``serve.serve_databases``.
"""

import asyncio
from pathlib import Path

from n6k_app.discover import load_database_file
from n6k_app.serve import build_server, serve_databases
from n6k_app.stream import serve_unix


async def _listen(py_file: str, path: str) -> None:
    databases, actions = load_database_file(py_file)
    name = Path(py_file).stem
    server = build_server(databases)
    await server.wait_until_open()
    await serve_unix(path, lambda ws: serve_databases(ws, name, server, databases, actions))


def run_listen(py_file: str, path: str) -> None:
    try:
        asyncio.run(_listen(py_file, path))
    except KeyboardInterrupt:
        pass
