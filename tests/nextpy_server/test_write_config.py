import json
from pathlib import Path

import pytest

from nextpy_server.build.run import write_config


def _written(project_dir: Path) -> dict[str, object]:
    result: dict[str, object] = json.loads((project_dir / "build" / "n6k.build.json").read_text())
    return result


def _project_config(project_dir: Path, config: dict[str, object]) -> None:
    (project_dir / "n6k.config.json").write_text(json.dumps(config))


def test_build_section_passes_through(tmp_path: Path) -> None:
    _project_config(
        tmp_path,
        {"port": 1, "build": {"allowImports": True, "allowFunctions": True, "dedup": ["react"]}},
    )
    write_config(tmp_path, src_dir="src")
    assert _written(tmp_path) == {
        "srcDir": "src",
        "allowImports": True,
        "allowFunctions": True,
        "dedup": ["react"],
    }


def test_no_build_section_writes_only_generated(tmp_path: Path) -> None:
    _project_config(tmp_path, {"port": 1})
    write_config(tmp_path, src_dir="src")
    assert _written(tmp_path) == {"srcDir": "src"}


@pytest.mark.parametrize("key", ["dedup", "allowImports"])
def test_top_level_build_key_is_rejected(tmp_path: Path, key: str) -> None:
    _project_config(tmp_path, {key: True})
    with pytest.raises(ValueError, match=rf'{key}.*"build"'):
        write_config(tmp_path)


def test_build_section_cannot_set_generated_key(tmp_path: Path) -> None:
    _project_config(tmp_path, {"build": {"srcDir": "other"}})
    with pytest.raises(ValueError, match="srcDir"):
        write_config(tmp_path, src_dir="src")
