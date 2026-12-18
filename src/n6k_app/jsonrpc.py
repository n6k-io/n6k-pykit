"""JSON-RPC 2.0 and MCP over a socket's text frames.

A text frame is one JSON-RPC message. A message whose method is registered on the ``JsonRpc`` goes
there; everything else, responses included, goes to MCP. Batches are not supported.
"""

import inspect
import json
import logging
from typing import TYPE_CHECKING, Any, Awaitable, Callable, Mapping

if TYPE_CHECKING:
    from mcp.server.mcpserver import MCPServer

_log = logging.getLogger(__name__)

PARSE_ERROR = -32700
INVALID_REQUEST = -32600
METHOD_NOT_FOUND = -32601
INVALID_PARAMS = -32602
INTERNAL_ERROR = -32603

SendText = Callable[[str], Awaitable[None]]


class JsonRpcError(Exception):
    """Raise from a method to answer with this JSON-RPC error instead of INTERNAL_ERROR."""

    def __init__(self, code: int, message: str, data: Any = None) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.data = data


def error(req_id: Any, code: int, message: str, data: Any = None) -> dict[str, Any]:
    body: dict[str, Any] = {"code": code, "message": message}
    if data is not None:
        body["data"] = data
    return {"jsonrpc": "2.0", "id": req_id, "error": body}


def _dumps(response: dict[str, Any]) -> str:
    try:
        return json.dumps(response)
    except TypeError, ValueError:
        _log.exception("jsonrpc result for id %r is not JSON-serializable", response.get("id"))
        return json.dumps(error(response.get("id"), INTERNAL_ERROR, "result is not JSON-serializable"))


class JsonRpc:
    """Methods, sync or async, that take params by name or position. A ``JsonRpcError`` answers with
    that error; any other exception, or a result ``json.dumps`` cannot encode, answers INTERNAL_ERROR
    and is logged. Notifications get no reply."""

    def __init__(self) -> None:
        self._methods: dict[str, Callable[..., Any]] = {}

    def method[F: Callable[..., Any]](self, name: str) -> Callable[[F], F]:
        def decorate(fn: F) -> F:
            if name in self._methods:
                raise ValueError(f"method {name!r} is already registered")
            self._methods[name] = fn
            return fn

        return decorate

    def __contains__(self, method: object) -> bool:
        return isinstance(method, str) and method in self._methods

    async def call(self, message: Mapping[str, Any]) -> dict[str, Any] | None:
        response = await self._call(message)
        return response if "id" in message else None

    async def _call(self, message: Mapping[str, Any]) -> dict[str, Any]:
        req_id, method, params = message.get("id"), message.get("method"), message.get("params", {})
        if message.get("jsonrpc") != "2.0" or not isinstance(method, str) or not isinstance(params, (dict, list)):
            return error(req_id, INVALID_REQUEST, "invalid request")
        fn = self._methods.get(method)
        if fn is None:
            return error(req_id, METHOD_NOT_FOUND, f"method not found: {method}")
        args, kwargs = (params, {}) if isinstance(params, list) else ([], params)
        try:
            inspect.signature(fn).bind(*args, **kwargs)
        except TypeError as exc:
            return error(req_id, INVALID_PARAMS, str(exc))
        try:
            result = fn(*args, **kwargs)
            if inspect.isawaitable(result):
                result = await result
        except JsonRpcError as exc:
            return error(req_id, exc.code, exc.message, exc.data)
        except Exception:
            _log.exception("jsonrpc method %r failed", method)
            return error(req_id, INTERNAL_ERROR, "internal error")
        return {"jsonrpc": "2.0", "id": req_id, "result": result}


class JsonRpcApp:
    """Without ``mcp``, a request for a method ``rpc`` lacks is answered METHOD_NOT_FOUND."""

    def __init__(self, rpc: JsonRpc, mcp: "MCPServer | None" = None) -> None:
        self._rpc = rpc
        self._mcp = mcp

    def open(self) -> "JsonRpcSession":
        return JsonRpcSession(self._rpc, self._mcp)


class JsonRpcSession:
    """One connection's."""

    def __init__(self, rpc: JsonRpc, mcp: "MCPServer | None") -> None:
        from n6k_app.mcp_session import McpSession

        self._rpc = rpc
        self._mcp = None if mcp is None else McpSession(mcp)

    async def handle(self, text: str, send: SendText) -> None:
        """Run on its own task per message: MCP needs them fed in arrival order, which holds up to
        the first await."""
        try:
            message = json.loads(text)
        except ValueError:
            return await send(_dumps(error(None, PARSE_ERROR, "parse error")))
        if not isinstance(message, dict):
            return await send(_dumps(error(None, INVALID_REQUEST, "batches are not supported")))
        method = message.get("method")
        if method in self._rpc:
            response = await self._rpc.call(message)
        elif self._mcp is not None:
            response = self._mcp.feed(text, send)
        elif method is not None and "id" in message:
            response = error(message["id"], METHOD_NOT_FOUND, f"method not found: {method}")
        else:
            response = None
        if response is not None:
            await send(_dumps(response))

    async def aclose(self) -> None:
        if self._mcp is not None:
            await self._mcp.aclose()
