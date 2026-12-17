"""OIDC sign-in for the site and its page sockets, against an in-process fake issuer."""

import json
import sys
import time
from pathlib import Path
from typing import Any, Iterator
from urllib.parse import parse_qs, urlsplit

import httpx
import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi import FastAPI, Form
from n6k_protocol.engine import pack_frame, unpack_frame
from n6k_protocol.protocol import FT_HELLO, FT_HELLO_ACK, FT_HELLO_ERR, N6K_PROTOCOL_VERSION
from starlette.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from n6k_app import auth as auth_mod
from n6k_app.auth import SESSION_COOKIE, Auth
from n6k_app.discover import discover_app

ISSUER = "http://issuer.test/realms/r"
CLIENT_ID = "pykit-test"


class FakeIssuer:
    def __init__(self) -> None:
        self.key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        self.nonce: str | None = None
        self.aud = CLIENT_ID
        self.token_requests: list[dict[str, str]] = []
        self.app = FastAPI()
        jwk = jwt.algorithms.RSAAlgorithm.to_jwk(self.key.public_key(), as_dict=True)

        @self.app.get("/realms/r/.well-known/openid-configuration")
        def discovery() -> dict[str, Any]:
            return {
                "issuer": ISSUER,
                "authorization_endpoint": f"{ISSUER}/auth",
                "token_endpoint": f"{ISSUER}/token",
                "jwks_uri": f"{ISSUER}/certs",
                "end_session_endpoint": f"{ISSUER}/logout",
            }

        @self.app.get("/realms/r/certs")
        def certs() -> dict[str, Any]:
            return {"keys": [{**jwk, "kid": "k1", "use": "sig", "alg": "RS256"}]}

        @self.app.post("/realms/r/token")
        def token(code: str = Form(), code_verifier: str = Form(), client_id: str = Form()) -> dict[str, Any]:
            self.token_requests.append({"code": code, "code_verifier": code_verifier, "client_id": client_id})
            return {"id_token": self.mint(nonce=self.nonce, aud=self.aud)}

    def mint(self, *, ttl: int = 300, **claims: Any) -> str:
        now = int(time.time())
        body = {"iss": ISSUER, "aud": CLIENT_ID, "sub": "u1", "email": "u1@test", "iat": now, "exp": now + ttl}
        body.update(claims)
        return jwt.encode(body, self.key, algorithm="RS256", headers={"kid": "k1"})


@pytest.fixture
def issuer(monkeypatch: pytest.MonkeyPatch) -> FakeIssuer:
    fake = FakeIssuer()
    monkeypatch.setattr(auth_mod, "_new_http", lambda: httpx.AsyncClient(transport=httpx.ASGITransport(app=fake.app)))
    return fake


@pytest.fixture
def app_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest) -> Iterator[Path]:
    pkg = "authapp" + "".join(ch for ch in request.node.name if ch.isalnum())
    path = tmp_path / pkg
    path.mkdir()
    (path / "data.py").write_text(
        "from n6k_app import action\nfrom n6k_fusion import PythonDatabase, context\n\n"
        "db = PythonDatabase()\n\n\n@action\ndef whoami():\n    return context()\n"
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("N6K_SRC_DIR", str(tmp_path))
    monkeypatch.setenv("N6K_APP_DIR", str(path))
    yield path
    for mod in [m for m in sys.modules if m == pkg or m.startswith(pkg + ".")]:
        del sys.modules[mod]


@pytest.fixture
def secured(app_dir: Path, issuer: FakeIssuer, monkeypatch: pytest.MonkeyPatch) -> FastAPI:
    monkeypatch.setenv("N6K_AUTH_ISSUER", ISSUER)
    monkeypatch.setenv("N6K_AUTH_CLIENT_ID", CLIENT_ID)
    monkeypatch.setenv("N6K_SESSION_SECRET", "0" * 64)
    return discover_app(app_dir, eager=True)


def _auth(app: FastAPI) -> Auth:
    found: Auth = app.state.n6k_auth
    return found


def _client(app: FastAPI) -> TestClient:
    return TestClient(app, follow_redirects=False)


def test_unconfigured_serves_without_sign_in(app_dir: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("N6K_AUTH_ISSUER", raising=False)
    monkeypatch.delenv("N6K_AUTH_CLIENT_ID", raising=False)
    app = discover_app(app_dir, eager=True)
    assert app.state.n6k_auth is None
    client = _client(app)
    assert client.get("/_info").status_code == 200
    assert client.get("/login").status_code == 404


@pytest.mark.parametrize(
    "env",
    [
        {"N6K_AUTH_ISSUER": ISSUER},
        {"N6K_AUTH_CLIENT_ID": CLIENT_ID},
        {"N6K_AUTH_ISSUER": ISSUER, "N6K_AUTH_CLIENT_ID": CLIENT_ID},
    ],
)
def test_partial_config_fails(monkeypatch: pytest.MonkeyPatch, env: dict[str, str]) -> None:
    for name in ("N6K_AUTH_ISSUER", "N6K_AUTH_CLIENT_ID", "N6K_SESSION_SECRET"):
        monkeypatch.delenv(name, raising=False)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    with pytest.raises(RuntimeError, match="partly configured"):
        Auth.from_env()


def test_pages_render_login_button(secured: FastAPI) -> None:
    res = _client(secured).get("/_info?x=1")
    assert res.status_code == 401
    assert res.headers["content-type"].startswith("text/html")
    assert 'href="/login?next=%2F_info%3Fx%3D1"' in res.text


def test_non_get_without_session_is_401(secured: FastAPI) -> None:
    assert _client(secured).post("/_info").status_code == 401


def test_login_round_trip(secured: FastAPI, issuer: FakeIssuer) -> None:
    client = _client(secured)
    res = client.get("/login", params={"next": "/_info"})
    assert res.status_code == 302
    url = urlsplit(res.headers["location"])
    assert f"{url.scheme}://{url.netloc}{url.path}" == f"{ISSUER}/auth"
    query = {k: v[0] for k, v in parse_qs(url.query).items()}
    assert query["client_id"] == CLIENT_ID
    assert query["code_challenge_method"] == "S256"
    assert query["redirect_uri"] == "http://testserver/callback"
    issuer.nonce = query["nonce"]

    res = client.get("/callback", params={"code": "c1", "state": query["state"]})
    assert res.status_code == 302, res.text
    assert res.headers["location"] == "/_info"
    assert issuer.token_requests[0]["code"] == "c1"
    assert issuer.token_requests[0]["client_id"] == CLIENT_ID
    assert client.get("/_info").status_code == 200

    res = client.get("/logout")
    assert res.status_code == 302
    assert res.headers["location"].startswith(f"{ISSUER}/logout?")
    assert client.get("/_info").status_code == 401


def test_login_next_must_be_local(secured: FastAPI, issuer: FakeIssuer) -> None:
    client = _client(secured)
    query = parse_qs(urlsplit(client.get("/login", params={"next": "//evil.test/"}).headers["location"]).query)
    issuer.nonce = query["nonce"][0]
    res = client.get("/callback", params={"code": "c", "state": query["state"][0]})
    assert res.headers["location"] == "/"


def test_callback_state_mismatch(secured: FastAPI) -> None:
    client = _client(secured)
    client.get("/login")
    res = client.get("/callback", params={"code": "c", "state": "wrong"})
    assert res.status_code == 400
    assert SESSION_COOKIE not in res.cookies


@pytest.mark.parametrize("bad", ["aud", "nonce"])
def test_callback_rejects_bad_id_token(secured: FastAPI, issuer: FakeIssuer, bad: str) -> None:
    client = _client(secured)
    query = parse_qs(urlsplit(client.get("/login").headers["location"]).query)
    issuer.nonce = "other" if bad == "nonce" else query["nonce"][0]
    if bad == "aud":
        issuer.aud = "someone-else"
    res = client.get("/callback", params={"code": "c", "state": query["state"][0]})
    assert res.status_code == 400
    assert SESSION_COOKIE not in res.cookies


def test_protected_resource_metadata(secured: FastAPI) -> None:
    res = _client(secured).get("/.well-known/oauth-protected-resource")
    assert res.status_code == 200
    assert res.json() == {"resource": "http://testserver", "authorization_servers": [ISSUER], "client_id": CLIENT_ID}


def _hello_frame(token: str) -> bytes:
    return pack_frame(
        {
            "t": FT_HELLO,
            "token": token,
            "protocol_version": N6K_PROTOCOL_VERSION,
            "capabilities": ["crossing", "jsonrpc", "mcp"],
        }
    )


def _hello(app: FastAPI, token: str, headers: dict[str, str] | None = None) -> dict[str, Any]:
    """The reply to a HELLO, with the code the socket then closed with, if it was refused, and who
    the server says we are, if not."""
    with TestClient(app).websocket_connect("/ws", headers=headers or {}) as ws:
        ws.send_bytes(_hello_frame(token))
        header = dict(unpack_frame(ws.receive_bytes())[0])
        if header["t"] == FT_HELLO_ACK:
            ws.send_text(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "whoami"}))
            return {**header, "whoami": json.loads(ws.receive_text())["result"]}
        with pytest.raises(WebSocketDisconnect) as closed:
            ws.receive_bytes()
        return {**header, "code": closed.value.code}


def test_ws_admits_session_cookie(secured: FastAPI) -> None:
    cookie = _auth(secured)._sign({"sub": "u1"}, 60)
    assert _hello(secured, "", {"cookie": f"{SESSION_COOKIE}={cookie}"})["whoami"]["sub"] == "u1"


def test_ws_cookie_from_another_origin_is_ignored(secured: FastAPI) -> None:
    cookie = _auth(secured)._sign({"sub": "u1"}, 60)
    headers = {"cookie": f"{SESSION_COOKIE}={cookie}", "origin": "http://evil.test"}
    assert _hello(secured, "", headers)["t"] == FT_HELLO_ERR


def test_ws_admits_access_token(secured: FastAPI, issuer: FakeIssuer) -> None:
    claims = {"aud": [CLIENT_ID], "realm_access": {"roles": ["x"]}, "admin": True, "nickname": None}
    who = _hello(secured, issuer.mint(**claims))["whoami"]
    assert {"sub": "u1", "admin": True, "nickname": None}.items() <= who.items()
    assert not {"aud", "realm_access"} & who.keys()


@pytest.mark.parametrize("claims", [{"aud": "someone-else"}, {"iss": "http://other"}, {"ttl": -60}])
def test_ws_rejects_bad_access_token(secured: FastAPI, issuer: FakeIssuer, claims: dict[str, Any]) -> None:
    refused = _hello(secured, issuer.mint(**claims))
    assert (refused["t"], refused["code"]) == (FT_HELLO_ERR, 1008)
    assert "invalid token" in refused["exception_message"]


def test_ws_rejects_no_credentials(secured: FastAPI) -> None:
    assert "sign-in required" in _hello(secured, "")["exception_message"]
