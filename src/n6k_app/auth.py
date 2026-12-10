"""OIDC login for the site and its page websockets, configured from the environment:

    N6K_AUTH_ISSUER     issuer URL (``<issuer>/.well-known/openid-configuration``)
    N6K_AUTH_CLIENT_ID  public client (PKCE); also the audience every token must carry
    N6K_SESSION_SECRET  signs the ``n6k_session`` cookie

Browsers log in through ``/login`` → issuer → ``/callback`` and carry the session
cookie, which also admits their ``/<slug>/ws`` sockets. Other clients (``n6kd auth
login``, DuckDB ``n6k://``) find the issuer at ``/.well-known/oauth-protected-resource``
and present an access token in HELLO.
"""

import base64
import hashlib
import html
import logging
import os
import secrets
import time
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable
from urllib.parse import urlencode, urlsplit

import httpx
import jwt
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse, RedirectResponse, Response
from starlette.requests import HTTPConnection
from starlette.types import ASGIApp, Receive, Scope, Send

_log = logging.getLogger(__name__)

SESSION_COOKIE = "n6k_session"
_LOGIN_COOKIE = "n6k_login"
_SESSION_TTL = 12 * 3600
_LOGIN_TTL = 600
_SCOPES = "openid email profile"
PROTECTED_RESOURCE_PATH = "/.well-known/oauth-protected-resource"
_OPEN_PATHS = frozenset({"/login", "/callback", "/logout", PROTECTED_RESOURCE_PATH})
_LOGIN_PAGE = """\
<!DOCTYPE html>
<html>
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Sign in</title>
</head>
<body>
<a href="{href}">Log in</a>
</body>
</html>"""

Claims = dict[str, Any]


class AuthError(Exception):
    pass


def _new_http() -> httpx.AsyncClient:
    return httpx.AsyncClient(timeout=10)


def _b64url(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()


def _local_path(target: str | None) -> str:
    if not target or not target.startswith("/") or target.startswith("//") or "\\" in target:
        return "/"
    return target


@dataclass
class Auth:
    issuer: str
    client_id: str
    session_secret: str
    _discovery: dict[str, Any] | None = field(default=None, repr=False)
    _keys: dict[str, jwt.PyJWK] = field(default_factory=dict, repr=False)

    @classmethod
    def from_env(cls) -> "Auth | None":
        issuer = os.environ.get("N6K_AUTH_ISSUER", "")
        client_id = os.environ.get("N6K_AUTH_CLIENT_ID", "")
        secret = os.environ.get("N6K_SESSION_SECRET", "")
        if not issuer and not client_id:
            return None
        missing = [
            name
            for name, value in (
                ("N6K_AUTH_ISSUER", issuer),
                ("N6K_AUTH_CLIENT_ID", client_id),
                ("N6K_SESSION_SECRET", secret),
            )
            if not value
        ]
        if missing:
            raise RuntimeError(f"auth is partly configured: set {', '.join(missing)}")
        return cls(issuer.rstrip("/"), client_id, secret)

    async def _get_json(self, url: str) -> dict[str, Any]:
        try:
            async with _new_http() as http:
                res = await http.get(url)
        except httpx.HTTPError as exc:
            raise AuthError(f"{url}: {exc}") from exc
        if res.status_code != 200:
            raise AuthError(f"{url}: HTTP {res.status_code}")
        doc = res.json()
        if not isinstance(doc, dict):
            raise AuthError(f"{url}: not a JSON object")
        return doc

    async def discovery(self) -> dict[str, Any]:
        if self._discovery is None:
            doc = await self._get_json(f"{self.issuer}/.well-known/openid-configuration")
            for key in ("authorization_endpoint", "token_endpoint", "jwks_uri"):
                if not isinstance(doc.get(key), str):
                    raise AuthError(f"{self.issuer} discovery: missing {key}")
            self._discovery = doc
        return self._discovery

    async def _key(self, kid: str | None) -> jwt.PyJWK:
        if kid is not None and kid in self._keys:
            return self._keys[kid]
        doc = await self._get_json((await self.discovery())["jwks_uri"])
        keys = [k for k in jwt.PyJWKSet.from_dict(doc).keys if k.public_key_use in (None, "sig")]
        self._keys = {str(k.key_id): k for k in keys}
        if kid is None and len(keys) == 1:
            return keys[0]
        if kid is None or kid not in self._keys:
            raise AuthError(f"no signing key {kid!r} at {self.issuer}")
        return self._keys[kid]

    async def verify_token(self, token: str) -> Claims:
        """An issuer-signed JWT for this client: signature, ``exp``, ``iss``, ``aud``."""
        if not token:
            raise AuthError("sign-in required")
        try:
            kid = jwt.get_unverified_header(token).get("kid")
            key = await self._key(kid)
            claims: Claims = jwt.decode(
                token,
                key=key,
                algorithms=[key.algorithm_name],
                audience=self.client_id,
                issuer=self.issuer,
                options={"require": ["exp", "iss", "aud", "sub"]},
            )
        except jwt.PyJWTError as exc:
            raise AuthError(f"invalid token: {exc}") from exc
        return claims

    def _sign(self, claims: Claims, ttl: int) -> str:
        return jwt.encode({**claims, "exp": int(time.time()) + ttl}, self.session_secret, algorithm="HS256")

    def _unsign(self, value: str | None) -> Claims | None:
        if not value:
            return None
        try:
            claims: Claims = jwt.decode(value, self.session_secret, algorithms=["HS256"], options={"require": ["exp"]})
        except jwt.PyJWTError:
            return None
        return claims

    def session(self, conn: HTTPConnection) -> Claims | None:
        return self._unsign(conn.cookies.get(SESSION_COOKIE))

    def hello_check(self, conn: HTTPConnection) -> Callable[[str], Awaitable[Claims]]:
        """What a page socket's HELLO must pass: a same-origin session cookie, else the
        HELLO token verified as an access token."""
        identity = self.session(conn)
        origin = conn.headers.get("origin")
        if identity is not None and origin is not None and urlsplit(origin).netloc != conn.headers.get("host"):
            identity = None

        async def check(token: str) -> Claims:
            if identity is not None:
                return identity
            return await self.verify_token(token)

        return check

    def register(self, app: FastAPI) -> None:
        app.add_middleware(_RequireSession, auth=self)

        @app.get("/login", include_in_schema=False)
        async def login(request: Request, next: str = "/") -> Response:
            disc = await self.discovery()
            verifier = _b64url(secrets.token_bytes(32))
            state = secrets.token_urlsafe(16)
            nonce = secrets.token_urlsafe(16)
            query = urlencode(
                {
                    "response_type": "code",
                    "client_id": self.client_id,
                    "redirect_uri": str(request.url_for("callback")),
                    "scope": _SCOPES,
                    "state": state,
                    "nonce": nonce,
                    "code_challenge": _b64url(hashlib.sha256(verifier.encode()).digest()),
                    "code_challenge_method": "S256",
                }
            )
            res = RedirectResponse(f"{disc['authorization_endpoint']}?{query}", status_code=302)
            pending = {"state": state, "nonce": nonce, "verifier": verifier, "next": _local_path(next)}
            res.set_cookie(
                _LOGIN_COOKIE,
                self._sign(pending, _LOGIN_TTL),
                max_age=_LOGIN_TTL,
                path="/callback",
                httponly=True,
                samesite="lax",
                secure=request.url.scheme == "https",
            )
            return res

        @app.get("/callback", include_in_schema=False, name="callback")
        async def callback(request: Request) -> Response:
            pending = self._unsign(request.cookies.get(_LOGIN_COOKIE))
            if request.query_params.get("error"):
                return PlainTextResponse(f"sign-in failed: {request.query_params['error']}", status_code=400)
            code = request.query_params.get("code")
            if pending is None or not code or request.query_params.get("state") != pending["state"]:
                return PlainTextResponse("sign-in failed: login expired or state mismatch", status_code=400)
            disc = await self.discovery()
            try:
                async with _new_http() as http:
                    tok = await http.post(
                        disc["token_endpoint"],
                        data={
                            "grant_type": "authorization_code",
                            "code": code,
                            "redirect_uri": str(request.url_for("callback")),
                            "client_id": self.client_id,
                            "code_verifier": pending["verifier"],
                        },
                        headers={"Accept": "application/json"},
                    )
            except httpx.HTTPError as exc:
                return PlainTextResponse(f"sign-in failed: {exc}", status_code=502)
            if tok.status_code != 200:
                return PlainTextResponse(f"sign-in failed: token endpoint HTTP {tok.status_code}", status_code=400)
            try:
                claims = await self.verify_token(str(tok.json().get("id_token", "")))
            except AuthError as exc:
                return PlainTextResponse(f"sign-in failed: {exc}", status_code=400)
            if claims.get("nonce") != pending["nonce"]:
                return PlainTextResponse("sign-in failed: nonce mismatch", status_code=400)
            res = RedirectResponse(pending["next"], status_code=302)
            res.delete_cookie(_LOGIN_COOKIE, path="/callback")
            res.set_cookie(
                SESSION_COOKIE,
                self._sign({"sub": claims["sub"], "email": claims.get("email")}, _SESSION_TTL),
                max_age=_SESSION_TTL,
                httponly=True,
                samesite="lax",
                secure=request.url.scheme == "https",
            )
            return res

        @app.get("/logout", include_in_schema=False)
        async def logout(request: Request) -> Response:
            target = "/"
            end = (await self.discovery()).get("end_session_endpoint")
            if isinstance(end, str):
                query = urlencode({"client_id": self.client_id, "post_logout_redirect_uri": str(request.base_url)})
                target = f"{end}?{query}"
            res = RedirectResponse(target, status_code=302)
            res.delete_cookie(SESSION_COOKIE)
            return res

        @app.get(PROTECTED_RESOURCE_PATH, include_in_schema=False)
        async def protected_resource(request: Request) -> Response:
            return JSONResponse(
                {
                    "resource": str(request.base_url).rstrip("/"),
                    "authorization_servers": [self.issuer],
                    "client_id": self.client_id,
                }
            )


class _RequireSession:
    """HTTP requests need a session; page sockets are checked at HELLO instead."""

    def __init__(self, app: ASGIApp, auth: Auth) -> None:
        self.app = app
        self.auth = auth

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope["path"] in _OPEN_PATHS or scope["method"] == "OPTIONS":
            await self.app(scope, receive, send)
            return
        request = Request(scope)
        if self.auth.session(request) is not None:
            await self.app(scope, receive, send)
            return
        res: Response
        if scope["method"] in ("GET", "HEAD"):
            target = request.url.path + (f"?{request.url.query}" if request.url.query else "")
            href = html.escape(f"/login?{urlencode({'next': target})}")
            res = HTMLResponse(_LOGIN_PAGE.format(href=href), status_code=401)
        else:
            res = PlainTextResponse("sign-in required", status_code=401)
        await res(scope, receive, send)
