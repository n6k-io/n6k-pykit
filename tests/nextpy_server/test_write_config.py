import json
from pathlib import Path

from nextpy_server.build.run import write_config


def _written(project_dir: Path) -> dict[str, object]:
    result: dict[str, object] = json.loads(
        (project_dir / "build" / "n6k.build.json").read_text()
    )
    return result


def test_allow_imports_passes_through(tmp_path: Path) -> None:
    (tmp_path / "n6k.config.json").write_text(json.dumps({"allowImports": True}))
    write_config(tmp_path)
    assert _written(tmp_path)["allowImports"] is True


def test_allow_imports_absent_by_default(tmp_path: Path) -> None:
    write_config(tmp_path)
    assert "allowImports" not in _written(tmp_path)
