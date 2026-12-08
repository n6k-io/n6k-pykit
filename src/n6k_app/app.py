from typing import Any

from fastapi import FastAPI

from nextpy_server.app import create_app as _base_create_app

import logging

from n6k_app.auth import Auth
from n6k_app.duckdb import register_duckdb
from n6k_app.info import register_info
from n6k_app.page_ws import register_page_mux_ws

_log = logging.getLogger(__name__)


def create_app(**kwargs: Any) -> FastAPI:
    app = _base_create_app(**kwargs)

    auth = Auth.from_env()
    app.state.n6k_auth = auth
    if auth is None:
        _log.warning("N6K_AUTH_ISSUER is not set: serving without sign-in")
    else:
        auth.register(app)

    register_duckdb(app)
    register_info(app)
    register_page_mux_ws(app)

    from n6k_app.build.run import _config_fn

    app.state._config_fn = _config_fn

    return app
