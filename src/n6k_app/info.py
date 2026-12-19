"""``GET /_info`` — versions and what is served. It opens no database."""

import json
import os
import platform
import sys
from importlib.metadata import PackageNotFoundError
from importlib.metadata import version as pkg_version
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Request
from starlette.responses import JSONResponse

from n6k_app.database import page_databases_by_slug


def _version(package: str) -> str:
    try:
        return pkg_version(package)
    except PackageNotFoundError:
        return "unknown"  # source tree, never installed (no dist metadata)


def _database_info(app: FastAPI) -> dict[str, Any]:
    """Per-page ``{slug: [name, …]}`` from the already-imported data modules."""
    try:
        app_dir = os.environ.get("N6K_APP_DIR") or os.getcwd()
        by_slug = page_databases_by_slug(app, os.path.basename(app_dir))
        return {slug: list(databases) for slug, databases in by_slug.items()}
    except Exception as exc:
        return {"error": f"{type(exc).__name__}: {exc}"}


def _worker_info() -> Any:
    cfg = Path("build/n6k.build.json")
    if not cfg.is_file():
        return None
    try:
        return json.loads(cfg.read_text()).get("workers")
    except Exception as exc:
        return {"error": f"{type(exc).__name__}: {exc}"}


def register_info(app: FastAPI) -> None:
    @app.get("/_info")
    async def info(request: Request) -> JSONResponse:
        payload = {
            "server": {
                "n6k": _version("n6k"),
                "n6k_fusion": _version("n6k-fusion"),
                "python": sys.version.split()[0],
                "platform": platform.platform(),
            },
            "databases": _database_info(request.app),
            "workers": _worker_info(),
        }
        return JSONResponse(payload)
