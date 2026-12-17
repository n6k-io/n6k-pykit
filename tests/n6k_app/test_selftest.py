"""End-to-end ``n6k selftest``: spawn a server, ATTACH over a websocket, sweep members.

This is the only test that drives the real client path — `n6k_client` loaded into a
DuckDB connection that dials a live server — so it is what catches a renamed extension
function or a changed ATTACH type, neither of which mypy or the in-process tests see.
"""

import sys
from pathlib import Path
from typing import Iterator

import pytest

from n6k_app.selftest import attach_url, run_selftest
from tests.n6k_app.live import free_port

_DATA_PY = """
from n6k_fusion import PythonDatabase

db = PythonDatabase()


@db.table("items", primary_keys=("id",))
def items():
    return {"id": [1, 2], "title": ["milk", "bread"]}


@db.view("open_items")
def open_items():
    return "SELECT * FROM items WHERE id > 1"


@db.rpc("search", returns={"id": int, "title": str})
def search(needle: str):
    found = [(i, t) for i, t in zip(items()["id"], items()["title"]) if needle in t]
    return {"id": [i for i, _ in found], "title": [t for _, t in found]}
"""

_PAGE_PY = """
from n6k_app.frontend import Components, page

title = "Home"


@page
def home(c: Components):
    pass
"""


@pytest.fixture
def app_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest) -> Iterator[Path]:
    """A unique-per-test app package (dotted imports persist in ``sys.modules``) under
    tmp_path, cwd'd into its parent: the base ``discover_app`` resolves the app dir
    relative to cwd."""
    pkg = "sfapp" + "".join(ch for ch in request.node.name if ch.isalnum())
    path = tmp_path / pkg
    (path / "reports").mkdir(parents=True)
    (path / "data.py").write_text(_DATA_PY)
    (path / "page.py").write_text(_PAGE_PY)
    (path / "reports" / "data.py").write_text(_DATA_PY)
    (path / "reports" / "page.py").write_text(_PAGE_PY)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("N6K_SRC_DIR", str(tmp_path))
    monkeypatch.setenv("N6K_APP_DIR", str(path))
    yield path
    for mod in [m for m in sys.modules if m == pkg or m.startswith(pkg + ".")]:
        del sys.modules[mod]


def _run(app_dir: Path, **kwargs: object) -> int:
    return run_selftest(
        app_dir,
        app_dir.parent,
        "127.0.0.1",
        free_port(),
        kwargs.pop("only", ()),  # type: ignore[arg-type]
        bool(kwargs.pop("verbose", False)),
    )


def test_attach_url_puts_the_slug_in_the_path_and_not_the_alias() -> None:
    # The alias rides in the ATTACH `AS` name, which the driver sends as FT_OPEN `catalog`.
    assert attach_url("127.0.0.1", 7823, "index") == "n6k://127.0.0.1:7823"
    assert attach_url("127.0.0.1", 7823, "reports") == "n6k://127.0.0.1:7823/reports"


def test_sweeps_every_page_and_passes(app_dir: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert _run(app_dir) == 0
    out = capsys.readouterr().out
    assert "📄 index" in out and "📄 reports" in out
    assert "1 table, 1 view" in out
    assert "❌" not in out


def test_rpcs_warn_when_no_test_file_covers_them(app_dir: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert _run(app_dir) == 0  # a warning does not fail the run
    assert "db.search  rpc untested" in capsys.readouterr().out


def test_page_test_runs_against_the_attached_catalog(app_dir: Path, capsys: pytest.CaptureFixture[str]) -> None:
    (app_dir / "reports" / "page.test").write_text(
        "query II\nSELECT id, title FROM db.items ORDER BY id;\n----\n1\tmilk\n2\tbread\n\n"
        "query II\nSELECT * FROM db.search('milk');\n----\n1\tmilk\n"
    )
    assert _run(app_dir, only=("reports",)) == 0
    out = capsys.readouterr().out
    assert "page.test  2 checks" in out
    assert "rpc untested" not in out  # a test file covers the page's rpcs


def test_a_failing_page_test_fails_the_run(app_dir: Path, capsys: pytest.CaptureFixture[str]) -> None:
    (app_dir / "reports" / "page.test").write_text(
        "query II\nSELECT id, title FROM db.items ORDER BY id;\n----\n1\tcheese\n2\tbread\n"
    )
    assert _run(app_dir, only=("reports",)) == 1
    out = capsys.readouterr().out
    assert "expected" in out and "cheese" in out and "milk" in out


def test_a_malformed_page_test_fails_the_run(app_dir: Path, capsys: pytest.CaptureFixture[str]) -> None:
    (app_dir / "reports" / "page.test").write_text("require n6k_client\n")
    assert _run(app_dir, only=("reports",)) == 1
    assert "unknown directive 'require'" in capsys.readouterr().out


def test_unknown_page_is_rejected(app_dir: Path) -> None:
    import click

    with pytest.raises(click.ClickException, match="no database on page"):
        _run(app_dir, only=("nope",))


def test_rpc_signature_and_named_args_reach_the_client(app_dir: Path, capsys: pytest.CaptureFixture[str]) -> None:
    (app_dir / "reports" / "data.py").write_text(_DATA_PY + """

@db.rpc("f", returns={"a": str, "b": int})
def f(a: str, b: int = 1):
    return {"a": [a], "b": [b]}
""")
    (app_dir / "reports" / "page.test").write_text(
        "query II\nSELECT parameters, parameter_types FROM duckdb_functions() "
        "WHERE database_name = 'db' AND function_name = 'f';\n----\n['a', 'b']\t['VARCHAR', 'ANY']\n\n"
        "query II\nSELECT * FROM db.f(b => 2, a => 'x');\n----\nx\t2\n\n"
        "query II\nSELECT * FROM db.f('y');\n----\ny\t1\n"
    )
    assert _run(app_dir, only=("reports",)) == 0, capsys.readouterr().out
