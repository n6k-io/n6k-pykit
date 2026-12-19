import logging
import os
import sys
import time
from contextlib import contextmanager
from typing import Any, Iterator

import duckdb
import pandas as pd
import pytest
from n6k_fusion import Server
from starlette.applications import Starlette
from starlette.routing import WebSocketRoute
from starlette.websockets import WebSocket

from n6k_app.kernel.catalog import KernelCatalog, Namespaces, _to_arrow, kernel_table, vars_table
from n6k_app.selftest import client_connection
from tests.n6k_app.live import running


def test_to_arrow_preserves_named_column() -> None:
    # pd.DataFrame(range(10), columns=['a']) must surface as column
    # 'a' over the data API, not the positional "0" pyarrow assigns when a
    # DataFrame carries integer column labels.
    df = pd.DataFrame(range(10), columns=["a"])
    assert _to_arrow(df).schema.names == ["a"]


def test_locals_shadow_globals() -> None:
    assert Namespaces({"df": pd.DataFrame({"a": [1]})}, {"df": pd.DataFrame({"a": [2]})}).frame("df")["a"][0] == 2


def test_kernel_table_row() -> None:
    table = kernel_table()
    assert table.schema.names == [
        "language",
        "python_version",
        "python_version_short",
        "implementation",
        "executable",
        "platform",
        "system",
        "machine",
        "pid",
        "cwd",
    ]
    [row] = table.to_pylist()
    assert row["language"] == "python"
    assert row["python_version"] == sys.version
    assert row["executable"] == sys.executable
    assert row["pid"] == os.getpid()


def test_vars_basic() -> None:
    g_df = pd.DataFrame(range(4), columns=["a"])
    by_name = {r["name"]: r for r in vars_table(Namespaces({"g_df": g_df}, {"x": 5})).to_pylist()}

    assert by_name["g_df"]["is_dataframe"] is True
    assert by_name["g_df"]["scope"] == "global"
    assert by_name["g_df"]["summary"].startswith("DataFrame(")

    assert by_name["x"]["type"] == "int"
    assert by_name["x"]["is_dataframe"] is False
    assert by_name["x"]["scope"] == "local"


def test_vars_excludes_only_dunders() -> None:
    ns = Namespaces({"__name__": "__main__", "display": lambda *a, **k: None, "mod": os, "_tmp": 1})
    names = {r["name"] for r in vars_table(ns).to_pylist()}
    assert "__name__" not in names
    assert {"display", "mod", "_tmp"} <= names


def test_vars_shadowing() -> None:
    v_rows = [r for r in vars_table(Namespaces({"v": 1}, {"v": "local"})).to_pylist() if r["name"] == "v"]
    assert len(v_rows) == 1
    assert v_rows[0]["scope"] == "local"
    assert v_rows[0]["type"] == "str"


def test_vars_empty_namespace() -> None:
    table = vars_table(Namespaces({}))
    assert table.num_rows == 0
    assert table.schema.names == ["name", "type", "scope", "is_dataframe", "summary"]


def test_vars_safe_summary_does_not_throw() -> None:
    class Hostile:
        def __repr__(self) -> str:
            raise RuntimeError("boom")

    by_name = {r["name"]: r for r in vars_table(Namespaces({"bad": Hostile()})).to_pylist()}
    assert by_name["bad"]["summary"] == "<unrepresentable>"


@contextmanager
def served(catalog: KernelCatalog) -> Iterator[duckdb.DuckDBPyConnection]:
    server = Server()
    server.add("kernel", catalog.db)

    async def ws(websocket: WebSocket) -> None:
        await server.handle(websocket)

    with running(Starlette(routes=[WebSocketRoute("/ws", ws)])) as at:
        con = client_connection()
        try:
            con.execute(f"ATTACH 'n6k://{at}' AS kernel (TYPE n6k)")
            yield con
        finally:
            con.close()


def rows(con: duckdb.DuckDBPyConnection, sql: str) -> list[tuple[Any, ...]]:
    return con.execute(sql).fetchall()


TABLES = "SELECT schema_name || '.' || table_name FROM duckdb_tables() WHERE database_name = 'kernel' ORDER BY 1"


def wait_for(con: duckdb.DuckDBPyConnection, sql: str, expected: list[tuple[Any, ...]]) -> None:
    """Attached clients are told of a change just after it returns; until then they query what they knew."""
    deadline = time.monotonic() + 5
    while True:
        try:
            if (found := rows(con, sql)) == expected:
                return
        except duckdb.Error as exc:
            found = [(str(exc),)]
        assert time.monotonic() < deadline, found
        time.sleep(0.02)


def test_serves_frames_and_metadata() -> None:
    g: dict[str, Any] = {"df": pd.DataFrame({"a": [1, 2, 3]}), "x": 1}
    catalog = KernelCatalog(Namespaces(g, {}))
    catalog.refresh()
    with served(catalog) as con:
        assert rows(con, TABLES) == [("main.df",), ("metadata.kernel",), ("metadata.vars",)]
        assert rows(con, "SELECT a FROM kernel.main.df WHERE a > 1 ORDER BY a") == [(2,), (3,)]
        assert rows(con, "SELECT language FROM kernel.metadata.kernel") == [("python",)]
        assert ("x", "int") in rows(con, "SELECT name, type FROM kernel.metadata.vars")


def test_rpcs() -> None:
    g: dict[str, Any] = {}
    catalog = KernelCatalog(Namespaces(g, {}))
    with served(catalog) as con:
        assert rows(con, "SELECT * FROM kernel.main.python('x = 41 + 1')") == [(True,)]
        assert g["x"] == 42
        assert rows(con, "SELECT * FROM kernel.main.sh('echo hi; echo err >&2; exit 3')") == [(3, "hi\n", "err\n")]
        with pytest.raises(duckdb.Error, match="ZeroDivisionError|division by zero"):
            rows(con, "SELECT * FROM kernel.main.python('1 / 0')")


def test_python_rpc_serves_what_it_binds() -> None:
    catalog = KernelCatalog(Namespaces({}, {}))
    with served(catalog) as con:
        rows(con, "SELECT * FROM kernel.main.python('import pandas as pd; df = pd.DataFrame({\"a\": [7]})')")
        wait_for(con, "SELECT * FROM kernel.main.df", [(7,)])


def test_update_adds_replaces_and_removes() -> None:
    loc: dict[str, Any] = {"df": pd.DataFrame({"a": [1]})}
    catalog = KernelCatalog(Namespaces({}, loc))
    catalog.refresh()
    with served(catalog) as con:
        loc["n"] = pd.DataFrame({"x": [5]})
        catalog.update({"n"})
        wait_for(con, TABLES, [("main.df",), ("main.n",), ("metadata.kernel",), ("metadata.vars",)])

        loc["df"] = pd.DataFrame({"b": ["z"], "c": [2]})
        catalog.update({"df"})
        wait_for(con, "SELECT * FROM kernel.main.df", [("z", 2)])

        loc["n"] = 3
        del loc["df"]
        catalog.update({"n", "df"})
        wait_for(con, TABLES, [("metadata.kernel",), ("metadata.vars",)])


def test_refused_frame_is_not_served_and_the_rest_are(caplog: pytest.LogCaptureFixture) -> None:
    loc: dict[str, Any] = {"good": pd.DataFrame({"a": [1]}), "bad": pd.DataFrame({"a": [1]})}
    catalog = KernelCatalog(Namespaces({}, loc))
    catalog.refresh()
    with served(catalog) as con:
        loc["bad"] = pd.DataFrame([[1, 2]], columns=["a", "a"])
        with caplog.at_level(logging.WARNING, "n6k_app.kernel.catalog"):
            catalog.update({"bad"})
        assert "bad" in caplog.text
        wait_for(con, TABLES, [("main.good",), ("metadata.kernel",), ("metadata.vars",)])
        assert rows(con, "SELECT * FROM kernel.main.good") == [(1,)]


def test_a_frame_named_as_an_rpc_is_not_served(caplog: pytest.LogCaptureFixture) -> None:
    catalog = KernelCatalog(Namespaces({"python": pd.DataFrame({"a": [1]})}, {}))
    with caplog.at_level(logging.WARNING, "n6k_app.kernel.catalog"):
        catalog.refresh()
    assert "python" in caplog.text
    with served(catalog) as con:
        assert rows(con, "SELECT * FROM kernel.main.python('y = 1')") == [(True,)]
