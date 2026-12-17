"""What each command does with a database that cannot be opened, and what it opens at all."""

import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Iterator

import duckdb
import pytest
from fastapi import FastAPI
from starlette.testclient import TestClient

from n6k_app.build.run import _config_fn
from n6k_app.build.typegen import generate_types
from n6k_app.discover import discover_app
from nextpy_server.build.run import write_config
from tests.n6k_app.live import free_port, rows, running

_GOOD = """
from datetime import date

from n6k_fusion import PythonDatabase

db = PythonDatabase()


@db.table("items")
def items():
    return {"id": [1, 2], "price": [1.5, None], "name": ["a", "b"], "on": [date(2024, 1, 2)] * 2, "tags": [["x"]] * 2}


@db.table("other.flags", returns={"a b": bool})
def flags():
    return {"a b": [True]}


@db.view("cheap")
def cheap():
    return "SELECT id FROM items"
"""

_BAD = """

bad = PythonDatabase()


@bad.table("gone")
def gone():
    raise RuntimeError("upstream is down")
"""

_WHY = "bad: main.gone: RuntimeError: upstream is down"


@pytest.fixture
def app_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest) -> Iterator[Path]:
    """The index page has a good database and a bad one; ``shared`` is a ``data.py`` without a page."""
    pkg = "openapp" + "".join(ch for ch in request.node.name if ch.isalnum())
    path = tmp_path / "src" / pkg
    (path / "shared").mkdir(parents=True)
    (path / "data.py").write_text(_GOOD + _BAD)
    (path / "page.mdx").write_text("# Hi\n")
    (path / "shared" / "data.py").write_text(_GOOD)
    (tmp_path / "n6k.config.json").write_text(json.dumps({"appDir": f"src/{pkg}"}))
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("N6K_SRC_DIR", str(path.parent))
    monkeypatch.setenv("N6K_APP_DIR", str(path))
    yield path
    for mod in [m for m in sys.modules if m == pkg or m.startswith(pkg + ".")]:
        del sys.modules[mod]


def _n6k(*args: str) -> subprocess.CompletedProcess[str]:
    env = {k: v for k, v in os.environ.items() if k != "N6K_DEV"}
    command = [sys.executable, "-c", "from n6k_app.cli import cli; cli()", *args]
    return subprocess.run(command, env=env, capture_output=True, text=True, timeout=60)


def test_serve_does_not_start(app_dir: Path) -> None:
    ran = _n6k("serve", "--host", "127.0.0.1", "--port", str(free_port()))
    assert ran.returncode != 0
    assert f"page index: {_WHY}" in ran.stderr


@pytest.mark.parametrize("listen", [False, True], ids=["http", "listen"])
def test_database_does_not_start(app_dir: Path, listen: bool) -> None:
    where = ["--listen", "/tmp/n6k-never.sock"] if listen else ["--port", str(free_port())]
    ran = _n6k("database", str(app_dir / "data.py"), *where)
    assert ran.returncode != 0
    assert _WHY in ran.stderr


def test_dev_serves_the_others_and_says_why(app_dir: Path) -> None:
    with running(discover_app(app_dir, eager=False)) as at:
        assert rows(at, "db", "SELECT sum(id) FROM db.items") == [(3,)]
        with pytest.raises(duckdb.Error, match="upstream is down"):
            rows(at, "bad", "SELECT * FROM bad.gone")


def test_a_data_py_without_a_page_is_served(app_dir: Path) -> None:
    (app_dir / "data.py").write_text(_GOOD)
    with running(discover_app(app_dir, eager=True)) as at:
        assert rows(f"{at}/shared", "db", "SELECT id FROM db.cheap ORDER BY id") == [(1,), (2,)]


def test_a_data_py_that_cannot_be_imported_closes_with_the_reason(app_dir: Path) -> None:
    (app_dir / "data.py").write_text("raise RuntimeError('boom at import')\n")
    with TestClient(discover_app(app_dir, eager=False)).websocket_connect("/ws") as ws:
        closed = ws.receive()
    assert closed["code"] == 1011 and "boom at import" in closed["reason"]


def _entry(app: FastAPI, app_dir: Path) -> str:
    return str(app_dir.relative_to(Path.cwd()))


def test_build_opens_nothing(app_dir: Path) -> None:
    for data in (app_dir / "data.py", app_dir / "shared" / "data.py"):
        data.write_text(data.read_text().replace('    return {"id"', '    raise SystemExit\n    return {"id"'))
    app = discover_app(app_dir, eager=True)
    write_config(
        Path("."),
        app_dir=_entry(app, app_dir),
        entry_points=app.state._n6k_entry_points,
        config_fn=_config_fn,
        app=app,
    )
    config = json.loads(Path("build/n6k.build.json").read_text())
    assert config["databases"] == {"index": ["db", "bad"], "shared": ["db"]}
    assert not (app_dir / "n6k.gen.ts").exists()


def test_types_are_of_those_that_open(app_dir: Path, caplog: pytest.LogCaptureFixture) -> None:
    app = discover_app(app_dir, eager=True)
    written = generate_types(Path("."), app, _entry(app, app_dir))
    assert written is not None
    lines = [line.strip() for line in written.read_text().splitlines() if line.strip().startswith('"')]
    assert lines == [
        '"db.cheap": { id: number };',
        '"db.items": { id: number; price: number; name: string; on: string; tags: unknown };',
        '"db.other.flags": { "a b": boolean };',
    ]
    assert "no types for bad on page index" in caplog.text and "upstream is down" in caplog.text


_WITHOUT = """
import sys

class Blocked:
    def find_spec(self, name, path=None, target=None):
        if name.split(".")[0] in {"n6k_server", "n6k_protocol", "virtual_catalog", "duckdb", "pyarrow", "pandas"}:
            raise ModuleNotFoundError(f"No module named {name!r}", name=name)

sys.meta_path.insert(0, Blocked())
"""


def test_without_the_extras(app_dir: Path) -> None:
    (app_dir / "data.py").write_text(_GOOD)
    script = _WITHOUT + f"""
import n6k_app.cli, n6k_app.stream, n6k_app.ws_relay, n6k_app.socket_app, n6k_app.database_app
from starlette.testclient import TestClient
from n6k_app.discover import discover_app

with TestClient(discover_app({str(app_dir)!r}, eager=True)) as client:
    print(client.get("/_info").json()["databases"])
"""
    ran = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=60)
    assert ran.returncode == 0, ran.stderr
    assert "{'index': ['db']}" in ran.stdout


@pytest.mark.parametrize("args, extra", [(["selftest"], "selftest"), (["kernel", "--listen", "/tmp/x"], "kernel")])
def test_a_command_names_the_extra_it_needs(app_dir: Path, args: list[str], extra: str) -> None:
    script = _WITHOUT.replace('raise ModuleNotFoundError(f"No module named {name!r}", name=name)', "pass")
    script += "import importlib.util as u\nfound = u.find_spec\n"
    script += "u.find_spec = lambda n, *a: None if n in ('duckdb', 'n6k_server') else found(n, *a)\n"
    script += "from n6k_app.cli import cli; cli()"
    ran = subprocess.run([sys.executable, "-c", script, *args], capture_output=True, text=True, timeout=60)
    assert ran.returncode == 1
    assert f"n6k[{extra}]" in ran.stderr
