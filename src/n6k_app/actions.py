"""``@action``: a JSON-RPC method on a page's socket, also served as an MCP tool.

An action belongs to no database. It is served by the pages whose data module binds it
(defined or imported), and ``ref()`` in it resolves against the databases that page
serves. ``n6k_fusion.session()`` and ``context()`` are those of the client that calls.
"""

import asyncio
import functools
import inspect
from dataclasses import dataclass
from types import ModuleType
from typing import Any, Awaitable, Callable, overload

from n6k_fusion import Provider, catalogs


@dataclass(frozen=True)
class Action:
    name: str
    fn: Callable[..., Any]

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        return self.fn(*args, **kwargs)


@overload
def action(name: Callable[..., Any], /) -> Action: ...


@overload
def action(name: str | None = None, /) -> Callable[[Callable[..., Any]], Action]: ...


def action(name: Any = None, /) -> Any:
    """Register ``fn`` as an action named ``name`` (default ``fn.__name__``).

    Its docstring and type hints are the MCP tool's description and input schema. A
    sync action runs off the event loop."""
    if callable(name):
        return Action(name.__name__, name)

    def decorator(fn: Callable[..., Any]) -> Action:
        return Action(name if name is not None else fn.__name__, fn)

    return decorator


def page_actions(module: ModuleType) -> list[Action]:
    """The ``Action``s a data module binds at top level (defined or imported)."""
    seen: set[int] = set()
    out: list[Action] = []
    for obj in vars(module).values():
        if isinstance(obj, Action) and id(obj) not in seen:
            seen.add(id(obj))
            out.append(obj)
    return out


def action_handler(act: Action, databases: dict[str, Provider]) -> Callable[..., Awaitable[Any]]:
    """``act`` as an async callable, in which ``ref()`` knows ``databases``."""
    is_async = inspect.iscoroutinefunction(act.fn)

    @functools.wraps(act.fn)
    async def fn(*args: Any, **kwargs: Any) -> Any:
        with catalogs(databases):
            if is_async:
                return await act.fn(*args, **kwargs)
            return await asyncio.to_thread(act.fn, *args, **kwargs)

    return fn
