"""Serve a set of databases and actions on one connection, whatever carries it."""

import logging
import os
from typing import Any, Awaitable, Callable

from n6k_fusion import Provider, Server
from starlette.websockets import WebSocket

from n6k_app.actions import Action
from n6k_app.auth import AuthError
from n6k_app.database import catalog_name_error
from n6k_app.text_app import Render, Show, build_text_app, text_handler

_log = logging.getLogger(__name__)

MEMORY_LIMIT_ENV = "N6K_MEMORY_LIMIT"

Check = Callable[[str], Awaitable[dict[str, Any]]]


def build_server(databases: dict[str, Provider]) -> Server:
    """They open on threads meanwhile; ``wait_until_open()`` waits for them, and raises if one cannot."""
    for name in databases:
        if problem := catalog_name_error(name):
            raise ValueError(f"database bound as '{name}' cannot be served: {problem}")
    megabytes = os.environ.get(MEMORY_LIMIT_ENV)
    server = Server() if megabytes is None else Server(memory_limit=int(megabytes) << 20)
    for name, database in databases.items():
        server.add(name, database)
    return server


async def reject(ws: WebSocket, code: int, reason: str) -> None:
    await ws.accept()
    # A close frame holds 123 bytes of it.
    await ws.close(code=code, reason=reason.encode()[:120].decode(errors="ignore"))


def _authenticator(check: Check) -> Check:
    async def authenticate(token: str) -> dict[str, Any]:
        try:
            claims = await check(token)
        except AuthError as exc:
            raise PermissionError(str(exc)) from exc
        return {name: v for name, v in claims.items() if v is None or isinstance(v, (str, int, float))}

    return authenticate


async def serve_databases(
    ws: WebSocket,
    name: str,
    server: Server,
    databases: dict[str, Provider],
    actions: list[Action],
    render: Render | None = None,
    show: Show | None = None,
    check: Check | None = None,
) -> None:
    """Serve until the peer leaves: binary frames reach ``server``; text frames are JSON-RPC/MCP for
    ``actions`` (and ``render``, ``show_page``). ``check`` vets the client's token and returns its
    claims, which grants and callbacks read as the context."""
    try:
        handler = text_handler(build_text_app(name, databases, actions, render, show))
    except Exception as exc:
        _log.exception("could not build the text app for %s", name)
        await reject(ws, 1011, str(exc))
        return
    await server.handle(
        ws,
        authenticate=None if check is None else _authenticator(check),
        text={"jsonrpc": handler, "mcp": handler},
    )
