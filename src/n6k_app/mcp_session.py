"""One MCP session per connection, run by the official SDK."""

import asyncio
import json
import logging
import math
from typing import Any

import anyio
import mcp_types as types
from anyio.streams.memory import MemoryObjectReceiveStream, MemoryObjectSendStream
from mcp.server.mcpserver import MCPServer
from mcp.shared.message import SessionMessage

from n6k_app.jsonrpc import INVALID_REQUEST, SendText, error

_log = logging.getLogger(__name__)


class McpSession:
    def __init__(self, server: MCPServer) -> None:
        self._server = server
        self._inbound: MemoryObjectSendStream[SessionMessage | Exception] | None = None
        self._tasks: list[asyncio.Task[None]] = []

    def feed(self, text: str, send: SendText) -> dict[str, Any] | None:
        """An error to send now, if ``text`` is not a message. MCP sends its own replies."""
        # Synchronous: frames are fed in arrival order, and MCP needs that order.
        inbound = self._inbound or self._start(send)
        try:
            message = types.jsonrpc_message_adapter.validate_json(text, by_name=False)
        except ValueError:
            # The SDK's dispatcher drops an invalid message unanswered.
            raw = json.loads(text)
            return error(raw["id"], INVALID_REQUEST, "invalid request") if "id" in raw else None
        inbound.send_nowait(SessionMessage(message))
        return None

    def _start(self, send: SendText) -> MemoryObjectSendStream[SessionMessage | Exception]:
        inbound, server_read = anyio.create_memory_object_stream[SessionMessage | Exception](math.inf)
        server_write, outbound = anyio.create_memory_object_stream[SessionMessage](math.inf)
        self._inbound = inbound
        low = self._server._lowlevel_server
        run = low.run(server_read, server_write, low.create_initialization_options())
        self._tasks = [asyncio.create_task(run), asyncio.create_task(self._forward(outbound, send))]
        for task in self._tasks:
            task.add_done_callback(_log_failure)
        return inbound

    async def _forward(self, outbound: MemoryObjectReceiveStream[SessionMessage], send: SendText) -> None:
        async with outbound:
            async for session_message in outbound:
                await send(session_message.message.model_dump_json(by_alias=True, exclude_unset=True))

    async def aclose(self) -> None:
        if self._inbound is not None:
            await self._inbound.aclose()
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)


def _log_failure(task: asyncio.Task[None]) -> None:
    if not task.cancelled() and (exc := task.exception()) is not None and not isinstance(exc, ConnectionError):
        _log.error("mcp session task failed", exc_info=exc)
