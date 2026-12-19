"""Smoke tests for create_app's native-protocol wiring; the framed WS protocol itself is
covered by fusion's suite.
"""

import pytest
from fastapi.testclient import TestClient
from starlette.routing import WebSocketRoute

from n6k_fusion import PythonDatabase

from n6k_app import create_app
from n6k_app.serve import MEMORY_LIMIT_ENV, build_server


def test_websocket_routes_are_page_scoped() -> None:
    # A database has no URL of its own: every catalog is served over a per-page
    # socket, addressed by the variable name in the FT_OPEN frame. Bare `/ws` is the
    # root page, which `{slug:path}/ws` cannot match.
    app = create_app()
    ws_paths = [r.path for r in app.routes if isinstance(r, WebSocketRoute)]
    assert ws_paths == ["/{slug:path}/ws", "/ws"], f"unexpected websocket routes; got {ws_paths}"
    assert not hasattr(app.state, "databases")


@pytest.mark.parametrize("path", ["/dashboard/ws", "/ws"])
def test_data_ws_completes_the_handshake(path: str) -> None:
    # The regression this guards: with no `/ws` route Starlette rejects the upgrade
    # with 403, which the duckdb extension surfaces as "Expecting status 101".
    with TestClient(create_app()).websocket_connect(path):
        pass


@pytest.mark.parametrize("name", ["main", "memory", "temp", "system"])
def test_reserved_catalog_names_are_rejected(name: str) -> None:
    # DuckDB refuses to ATTACH under these aliases.
    with pytest.raises(ValueError, match="reserved by DuckDB"):
        build_server({name: PythonDatabase()})


async def test_memory_limit_is_read_in_megabytes(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(MEMORY_LIMIT_ENV, "0")
    with pytest.raises(ValueError, match="memory limit"):
        build_server({})
    monkeypatch.setenv(MEMORY_LIMIT_ENV, "64")
    await build_server({"db": PythonDatabase()}).wait_until_open()
