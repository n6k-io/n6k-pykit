"""A page socket's text frames: JSON-RPC ``render`` plus every ``@action``, the
actions also served as MCP tools, plus the MCP-only ``show_page``."""

import asyncio
import logging
from typing import Any, Awaitable, Callable

from mcp.server.mcpserver import MCPServer
from n6k_fusion import Provider, TextSession

from n6k_app.actions import Action, action_handler
from n6k_app.jsonrpc import JsonRpc, JsonRpcApp, JsonRpcSession

_log = logging.getLogger(__name__)

Render = Callable[[dict[str, Any]], dict[str, Any]]
Show = Callable[[dict[str, Any]], dict[str, Any]]


def build_text_app(
    name: str,
    databases: dict[str, Provider],
    actions: list[Action],
    render: Render | None,
    show: Show | None = None,
) -> JsonRpcApp:
    owners: dict[str, list[str]] = {}
    for act in actions:
        owners.setdefault(act.name, []).append(act.fn.__qualname__)
    if clashes := {action: fns for action, fns in owners.items() if len(fns) > 1}:
        detail = "; ".join(f"'{action}' by {fns}" for action, fns in sorted(clashes.items()))
        raise ValueError(f"These actions are served over one socket and share a name ({detail}). Rename one.")
    if render is not None and "render" in owners:
        raise ValueError("an action named 'render' clashes with this page's render method; rename it.")
    if show is not None and "show_page" in owners:
        raise ValueError("an action named 'show_page' clashes with this page's show_page tool; rename it.")
    handlers = {act.name: action_handler(act, databases) for act in actions}

    rpc = JsonRpc()
    mcp = MCPServer(name)
    for action, fn in handlers.items():
        rpc.method(action)(fn)
        mcp.add_tool(fn, name=action)
    if render is not None:
        page_render = render

        async def render_method(state: dict[str, Any]) -> dict[str, Any]:
            return await asyncio.to_thread(page_render, state)

        rpc.method("render")(render_method)
    if show is not None:
        page_show = show

        async def show_page(state: dict[str, Any] | None = None) -> dict[str, Any]:
            """What this page shows. For a page.py: {"type": "py", "tree": ...}, the component
            tree rendered against `state` (default {}). For page.mdx / page.tsx, which render in
            the browser: {"type": "mdx"|"tsx", "source": ...}, the page's source; `state` is ignored."""
            return await asyncio.to_thread(page_show, state or {})

        mcp.add_tool(show_page, name="show_page")
    return JsonRpcApp(rpc, mcp)


def text_handler(app: JsonRpcApp) -> Callable[[TextSession], Awaitable[None]]:
    """For ``n6k_fusion.Server.handle``. A task per message, so that a slow one holds up no other."""

    async def handler(client: TextSession) -> None:
        session = app.open()
        tasks: set[asyncio.Task[None]] = set()
        try:
            async for message in client:
                task = asyncio.create_task(_answer(session, message, client))
                tasks.add(task)
                task.add_done_callback(tasks.discard)
        finally:
            for task in tasks:
                task.cancel()
            await session.aclose()

    return handler


async def _answer(session: JsonRpcSession, message: str, client: TextSession) -> None:
    try:
        await session.handle(message, client.send)
    except ConnectionError:
        _log.debug("dropping a reply: the client has left")
    except Exception:
        _log.exception("text handler failed")
