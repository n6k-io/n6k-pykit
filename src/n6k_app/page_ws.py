"""Page websocket at ``/<slug>/ws``; its JSON-RPC ``render(state)`` returns the tree:

    {"component", "props", "children"}

``render_tree`` imports ``<slug>/page.py`` and runs its ``page()`` against the
state; the client reconciles the returned tree into React. The MCP tool
``show_page`` returns that tree too, or the source of a ``page.mdx``/``page.tsx``.
"""

import functools
import importlib
import logging
import os
import sys
from pathlib import Path
from types import ModuleType
from typing import Any

from fastapi import FastAPI, WebSocket
from n6k_fusion import Provider, Server
from nextpy_server.discover import PAGE_EXTENSIONS

from n6k_app.actions import page_actions
from n6k_app.auth import Auth
from n6k_app.database import catalogs_by_slug, databases_in
from n6k_app.frontend import Page
from n6k_app.serve import build_server, reject, serve_databases

_log = logging.getLogger(__name__)


def _text(value: str) -> dict[str, Any]:
    return {"component": "p", "props": {}, "children": [value]}


def _page_file(app_dir: str, slug: str) -> str:
    return os.path.join(app_dir, "page.py") if slug == "index" else os.path.join(app_dir, slug, "page.py")


def _page_source(app_dir: str, slug: str) -> Path | None:
    base = Path(app_dir) if slug == "index" else Path(app_dir, slug)
    for ext in PAGE_EXTENSIONS:
        if (file := base / f"page{ext}").exists():
            return file
    return None


def _load_page(slug: str) -> Page:
    """Import the page as a namespace-package member (``app.<slug>.page``).

    Loading by dotted name sets ``__package__`` so ``from .data import simulate``
    resolves to the same cached data module (keeping its open connection pools).
    The page module itself is reloaded fresh so dev edits take effect.
    """
    app_dir = os.environ.get("N6K_APP_DIR") or os.getcwd()
    src_dir = os.environ.get("N6K_SRC_DIR") or os.path.dirname(app_dir)
    app_pkg = os.path.basename(app_dir)  # e.g. "app"

    rel = "page" if slug == "index" else f"{slug.replace('/', '.')}.page"
    mod_name = f"{app_pkg}.{rel}"

    file = _page_file(app_dir, slug)
    if not os.path.exists(file):
        raise FileNotFoundError(file)

    sys.modules.pop(mod_name, None)

    added = src_dir not in sys.path
    if added:
        sys.path.insert(0, src_dir)
    try:
        module = importlib.import_module(mod_name)
    finally:
        if added:
            sys.path.remove(src_dir)

    for value in vars(module).values():
        if isinstance(value, Page):
            return value
    raise LookupError(f"no @page-decorated function found in {file}")


def _page_data_module(slug: str) -> ModuleType | None:
    """This page's ``data.py`` module, or None if it has none.

    Lazy + cached — the data module is imported once and shared, so all
    connections and cross-page imports resolve to one provider (one upstream pool).
    """
    app_dir = os.environ.get("N6K_APP_DIR") or os.getcwd()
    src_dir = os.environ.get("N6K_SRC_DIR") or os.path.dirname(app_dir)
    app_pkg = os.path.basename(app_dir)

    rel = "data" if slug == "index" else f"{slug.replace('/', '.')}.data"
    mod_name = f"{app_pkg}.{rel}"

    added = src_dir not in sys.path
    if added:
        sys.path.insert(0, src_dir)
    try:
        return importlib.import_module(mod_name)
    except ModuleNotFoundError as exc:
        if exc.name is None or not f"{mod_name}.".startswith(f"{exc.name}."):
            raise
        return None
    finally:
        if added:
            sys.path.remove(src_dir)


def _page_databases(slug: str) -> dict[str, Provider]:
    """Also what a render names databases by, so ``ref()`` of one this page doesn't name is a loud error."""
    module = _page_data_module(slug)
    return {} if module is None else databases_in(module)


def server_for(app: FastAPI, slug: str) -> Server:
    """The page's own, for all its clients. Pages may each have a ``db``."""
    servers: dict[str, Server] = app.state.n6k_servers
    if slug not in servers:
        servers[slug] = build_server(_page_databases(slug))
    return servers[slug]


async def open_all(app: FastAPI) -> None:
    """Opens every database, or raises with the reason for each that cannot be."""
    app_dir = Path(os.environ.get("N6K_APP_DIR") or os.getcwd())
    servers = {slug: server_for(app, slug) for slug in catalogs_by_slug(app_dir, app_dir.name)}
    failed = []
    for slug, server in servers.items():
        try:
            await server.wait_until_open()
        except ValueError as exc:
            failed.append(f"page {slug}: {exc}")
    if failed:
        raise ValueError("\n".join(failed))


def render_tree(slug: str, state: dict[str, Any], databases: dict[str, Provider] | None = None) -> dict[str, Any]:
    """Run ``<slug>/page.py``'s page() against state and return its tree.

    ``databases`` is this page's ``{name: database}``; read fresh from
    ``_page_databases`` when omitted, so ``ref()`` always resolves its name against
    the data module as it stands now rather than a map captured at connect time.
    """
    try:
        if databases is None:
            databases = _page_databases(slug)
        return _load_page(slug).render(state, databases)
    except Exception as exc:  # surface author/runtime errors into the tree
        _log.exception("render_tree failed for slug=%s", slug)
        return {
            "component": "fragment",
            "props": {},
            "children": [_text(f"{type(exc).__name__}: {exc}")],
        }


def show_page(slug: str, source: Path, state: dict[str, Any]) -> dict[str, Any]:
    if source.suffix == ".py":
        return {"type": "py", "tree": render_tree(slug, state)}
    return {"type": source.suffix[1:], "source": source.read_text()}


def register_page_mux_ws(app: FastAPI) -> None:
    """One websocket per page at ``/<slug>/ws`` (bare ``/ws`` for the index page),
    the path the duckdb extension builds from ``ATTACH 'n6k://host/<slug>'``:

    - binary frames → the page's databases, by the name each client asks for in its
      ``FT_OPEN``.
    - text frames → JSON-RPC: ``render(state)`` when the page has a ``page.py``, and
      every ``@action`` its ``data.py`` binds, those also as MCP tools; plus the MCP
      tool ``show_page`` when the page has any page file.
    """

    app.state.n6k_servers = {}

    async def serve_page(ws: WebSocket, slug: str) -> None:
        try:
            # Dev: import this page's data.py on first connect. Absent in serve, where
            # discovery already imported everything.
            ensure = getattr(app.state, "_n6k_ensure_loaded", None)
            if ensure is not None:
                await ensure(app, slug)
            module = _page_data_module(slug)
            databases = {} if module is None else databases_in(module)
            server = server_for(app, slug)
        except Exception as exc:
            _log.exception("could not load the data.py of page %s", slug)
            await reject(ws, 1011, f"{type(exc).__name__}: {exc}")
            return

        actions = [] if module is None else page_actions(module)
        app_dir = os.environ.get("N6K_APP_DIR") or os.getcwd()
        source = _page_source(app_dir, slug)
        has_page = source is not None and source.suffix == ".py"
        _log.debug("serve_page: slug=%s page=%s catalogs=%s", slug, source, list(databases))

        if not databases and not actions and source is None:
            await reject(ws, 4404, f"page {slug!r} serves nothing")
            return

        render = functools.partial(render_tree, slug) if has_page else None
        show = functools.partial(show_page, slug, source) if source is not None else None
        auth: Auth | None = getattr(app.state, "n6k_auth", None)
        check = None if auth is None else auth.hello_check(ws)
        await serve_databases(ws, slug, server, databases, actions, render, show, check=check)

    @app.websocket("/{slug:path}/ws")
    async def page_ws(ws: WebSocket, slug: str) -> None:
        await serve_page(ws, slug)

    # `n6k://host` with no path trims to a bare `/ws`, which `{slug:path}/ws`
    # cannot match (it needs a leading segment). Root page = the "index" slug,
    # matching what the browser mounts for `/`.
    @app.websocket("/ws")
    async def root_ws(ws: WebSocket) -> None:
        await serve_page(ws, "index")
