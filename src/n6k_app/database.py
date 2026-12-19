"""The databases a ``data.py`` binds: any ``n6k_fusion.Provider``, under the variable name it has there."""

import sys
from pathlib import Path
from types import ModuleType

from fastapi import FastAPI
from n6k_fusion import Provider

# DuckDB rejects these as ATTACH aliases.
_RESERVED_CATALOGS = frozenset({"memory", "temp", "system", "main"})


def catalog_name_error(name: str) -> str | None:
    """Error message if *name* can't be a DuckDB ATTACH catalog, else None."""
    if name in _RESERVED_CATALOGS:
        return f"catalog {name!r} is reserved by DuckDB (main/memory/temp/system)"
    return None


def databases_in(module: ModuleType) -> dict[str, Provider]:
    """One bound to two names is there under both."""
    return {name: obj for name, obj in vars(module).items() if isinstance(obj, Provider)}


def page_databases_by_slug(app: FastAPI, app_pkg: str) -> dict[str, dict[str, Provider]]:
    """``{slug: {name: database}}`` for every discovered page, read from each page's
    already-imported data module (``<app_pkg>.<slug>.data``)."""
    out: dict[str, dict[str, Provider]] = {}
    for ep_key in app.state._n6k_entry_points:
        slug = ep_key.split("/", 1)[1] if "/" in ep_key else ep_key
        module = _data_module(app_pkg, slug)
        if module is not None and (dbs := databases_in(module)):
            out[slug] = dbs
    return out


def catalogs_by_slug(app_dir: Path, app_pkg: str) -> dict[str, list[str]]:
    """``{slug: [name, ...]}`` — every endpoint serving catalogs, and which.

    The build's capability table: the names each ``/<slug>/ws`` socket serves, so the
    build can resolve a page's ``attach:`` and fail on a typo rather than a runtime 4404
    close from ``page_ws``.

    Keyed by *data* directory (a ``data.py`` with no ``page.*`` still has a socket).

    TODO(review): the app root is keyed by ``"index"``, which collides with a
    literal ``index/`` dir and is ``/`` over HTTP but ``/index/ws`` over WS.
    Worth unpicking separately.
    """
    from nextpy_server.discover import _find_data_files, _slug_for_data_file

    slugs = (_slug_for_data_file(data_file, app_dir) for data_file in _find_data_files(app_dir))
    modules = {slug: _data_module(app_pkg, slug) for slug in slugs}
    return {slug: list(databases_in(module)) for slug, module in modules.items() if module is not None}


def _data_module(app_pkg: str, slug: str) -> ModuleType | None:
    leaf = "data" if slug == "index" else f"{slug.replace('/', '.')}.data"
    return sys.modules.get(f"{app_pkg}.{leaf}")
