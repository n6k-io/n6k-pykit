"""n6k stream framing over a Unix socket: ``[4-byte BE payload length][1-byte type][payload]``."""

import asyncio
import contextlib
import logging
import os
import socket
import struct
from pathlib import Path
from typing import Awaitable, Callable

from starlette.types import Message
from starlette.websockets import WebSocket

_log = logging.getLogger(__name__)

STREAM_FRAME_JSONRPC = 0x01
STREAM_FRAME_N6K = 0x02
STREAM_HEADER = struct.Struct(">IB")


async def read_frame(reader: asyncio.StreamReader) -> tuple[int, bytes] | None:
    """The next ``(frame_type, payload)``, or None if the stream ends, including mid-frame."""
    try:
        length, frame_type = STREAM_HEADER.unpack(await reader.readexactly(STREAM_HEADER.size))
        return frame_type, await reader.readexactly(length)
    except asyncio.IncompleteReadError, ConnectionError:
        return None


def write_frame(writer: asyncio.StreamWriter, frame_type: int, payload: bytes) -> None:
    writer.write(STREAM_HEADER.pack(len(payload), frame_type) + payload)


def websocket_over(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> WebSocket:
    """The framed stream as a ``WebSocket``: end of stream is a disconnect."""
    connected = False

    async def receive() -> Message:
        nonlocal connected
        if not connected:
            connected = True
            return {"type": "websocket.connect"}
        frame = await read_frame(reader)
        if frame is None:
            return {"type": "websocket.disconnect", "code": 1000}
        frame_type, payload = frame
        if frame_type == STREAM_FRAME_JSONRPC:
            return {"type": "websocket.receive", "text": payload.decode()}
        if frame_type == STREAM_FRAME_N6K:
            return {"type": "websocket.receive", "bytes": payload}
        raise ValueError(f"unknown stream frame type 0x{frame_type:02x}")

    async def send(message: Message) -> None:
        if message["type"] == "websocket.close":
            writer.close()
        elif message["type"] == "websocket.send":
            if (text := message.get("text")) is not None:
                write_frame(writer, STREAM_FRAME_JSONRPC, text.encode())
            else:
                write_frame(writer, STREAM_FRAME_N6K, message["bytes"])
            await writer.drain()

    return WebSocket({"type": "websocket", "path": "/", "headers": [], "client": None}, receive, send)


def _claim_socket_path(path: str) -> None:
    """Remove a stale socket file at ``path``; raise if a server is live on it."""
    if not os.path.exists(path):
        return
    probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        probe.connect(path)
    except ConnectionRefusedError, FileNotFoundError:
        os.unlink(path)
        return
    finally:
        probe.close()
    raise ValueError(f"{path} is in use by another server")


async def serve_unix(path: str, on_conn: Callable[[WebSocket], Awaitable[None]]) -> None:
    """Listen on ``path`` and run ``on_conn`` per client until cancelled. The socket is chmod 0600 only
    after it is bound, so it briefly has the umask's permissions."""
    _claim_socket_path(path)

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            await on_conn(websocket_over(reader, writer))
        except Exception:
            _log.exception("socket client failed")
        finally:
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()

    server = await asyncio.start_unix_server(handle, path)
    os.chmod(path, 0o600)
    _log.info("listening on %s", path)
    try:
        await server.serve_forever()
    finally:
        server.close()
        Path(path).unlink(missing_ok=True)
