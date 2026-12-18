"""
GitHub sign-in for the reviewer-only parts of the API.

Flow (GitHub OAuth web flow, no extra dependencies):

1. The frontend sends the browser to ``GET /api/auth/github/login?return_to=/path``.
   We set a short-lived nonce cookie and redirect to GitHub with a signed
   ``state`` that carries the nonce and the return path.
2. GitHub sends the browser back to ``GET /api/auth/github/callback``. We check
   the state's signature, age and nonce, swap the code for a GitHub token, ask
   GitHub who the user is, and check the login against the allowlist.
3. We redirect to the frontend with our own signed session token in the URL
   fragment (``#auth_token=...``), which never reaches a server log. The
   frontend keeps it and sends ``Authorization: Bearer <token>``.

The API and the frontend are on different origins on Cloud Run, so a bearer
token is used instead of a cross-site cookie. Every request re-checks the
login against the current allowlist, so removing someone takes effect at once.

Settings (environment):
  GITHUB_CLIENT_ID, GITHUB_CLIENT_SECRET   the GitHub OAuth app
  AUTH_SECRET                              signs states and session tokens;
                                           sign-in is off while it is unset
  REVIEW_ALLOWED_GITHUB_USERS              comma-separated GitHub logins
  API_PUBLIC_URL                           this API's public base URL (callback)
  FRONTEND_URL                             where to send the browser afterwards
  AUTH_DEV_LOGIN_USER                      local only: sign in as this login
                                           without GitHub (never set it in a
                                           deployed environment)
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import http.client
import json
import logging
import os
import secrets
import time
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Any, Dict, Optional

from fastapi import APIRouter, Header, HTTPException, Query, Request
from fastapi.responses import RedirectResponse

logger = logging.getLogger(__name__)

GITHUB_AUTHORIZE_URL = "https://github.com/login/oauth/authorize"
GITHUB_TOKEN_URL = "https://github.com/login/oauth/access_token"
GITHUB_USER_URL = "https://api.github.com/user"

SESSION_SECONDS = 12 * 60 * 60
STATE_SECONDS = 10 * 60
NONCE_COOKIE = "d3_oauth_nonce"
HTTP_TIMEOUT = 15


@dataclass(frozen=True)
class AuthSettings:
    client_id: str
    client_secret: str
    secret: str
    allowed: frozenset
    api_public_url: str
    frontend_url: str
    dev_login_user: str

    @property
    def github_enabled(self) -> bool:
        return bool(self.client_id and self.client_secret and self.secret)

    @property
    def dev_login_enabled(self) -> bool:
        return bool(self.dev_login_user and self.secret)

    @property
    def callback_url(self) -> str:
        return f"{self.api_public_url}/api/auth/github/callback"


def parse_allowlist(raw: Optional[str]) -> frozenset:
    """Comma or space separated GitHub logins, compared case-insensitively."""
    return frozenset(p.strip().lstrip("@").lower() for p in (raw or "").replace(",", " ").split() if p.strip())


def load_settings(env: Optional[Dict[str, str]] = None) -> AuthSettings:
    env = os.environ if env is None else env
    return AuthSettings(
        client_id=(env.get("GITHUB_CLIENT_ID") or "").strip(),
        client_secret=(env.get("GITHUB_CLIENT_SECRET") or "").strip(),
        secret=(env.get("AUTH_SECRET") or "").strip(),
        allowed=parse_allowlist(env.get("REVIEW_ALLOWED_GITHUB_USERS")),
        api_public_url=(env.get("API_PUBLIC_URL") or "http://localhost:8000").strip().rstrip("/"),
        frontend_url=(env.get("FRONTEND_URL") or "http://localhost:3000").strip().rstrip("/"),
        dev_login_user=(env.get("AUTH_DEV_LOGIN_USER") or "").strip().lstrip("@"),
    )


# ───────────────────────── Signed values ─────────────────────────


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _unb64(text: str) -> bytes:
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


def sign(payload: Dict[str, Any], secret: str) -> str:
    body = _b64(json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8"))
    mac = hmac.new(secret.encode("utf-8"), body.encode("ascii"), hashlib.sha256).digest()
    return f"{body}.{_b64(mac)}"


def verify(token: str, secret: str, *, kind: str, now: Optional[float] = None) -> Optional[Dict[str, Any]]:
    """The payload if the token is ours, of this kind and not expired; else None."""
    if not token or not secret or token.count(".") != 1:
        return None
    body, mac = token.split(".")
    try:
        # Inside the try: a token with a non-ASCII character is not ours, not a server error.
        expected = hmac.new(secret.encode("utf-8"), body.encode("ascii"), hashlib.sha256).digest()
        if not hmac.compare_digest(_unb64(mac), expected):
            return None
        payload = json.loads(_unb64(body))
    except (ValueError, json.JSONDecodeError):
        return None
    if not isinstance(payload, dict) or payload.get("k") != kind:
        return None
    if float(payload.get("exp", 0)) < (time.time() if now is None else now):
        return None
    return payload


def make_session_token(login: str, secret: str, now: Optional[float] = None) -> str:
    now = time.time() if now is None else now
    return sign({"k": "session", "u": login, "exp": int(now + SESSION_SECONDS)}, secret)


def safe_return_path(path: Optional[str]) -> str:
    """Only a path on the frontend: no scheme, no host, no protocol-relative URL."""
    if not path or not path.startswith("/") or path.startswith("//") or "\\" in path:
        return "/paper-mapping?tab=review"
    return path


# ───────────────────────── Request checks ─────────────────────────


@dataclass(frozen=True)
class Reviewer:
    login: str


def reviewer_from_header(authorization: Optional[str], settings: AuthSettings) -> Reviewer:
    """The signed-in, allowlisted reviewer, or a 401/403."""
    if not (settings.github_enabled or settings.dev_login_enabled):
        raise HTTPException(status_code=503, detail="Reviewer sign-in is not configured on this server")
    token = ""
    if authorization and authorization.lower().startswith("bearer "):
        token = authorization[7:].strip()
    payload = verify(token, settings.secret, kind="session")
    if not payload or not payload.get("u"):
        raise HTTPException(status_code=401, detail="Sign in with GitHub to review primary papers")
    login = str(payload["u"])
    if login.lower() not in settings.allowed:
        raise HTTPException(status_code=403, detail=f"GitHub user {login} is not on the reviewer list")
    return Reviewer(login=login)


def require_reviewer(authorization: Optional[str] = Header(default=None)) -> Reviewer:
    """FastAPI dependency for reviewer-only endpoints."""
    return reviewer_from_header(authorization, load_settings())


# ───────────────────────── GitHub calls ─────────────────────────


def _http_json(url: str, *, data: Optional[Dict[str, str]] = None, token: Optional[str] = None) -> Dict[str, Any]:
    headers = {"Accept": "application/json", "User-Agent": "NeuroD3-review"}
    body = None
    if data is not None:
        body = urllib.parse.urlencode(data).encode("utf-8")
        headers["Content-Type"] = "application/x-www-form-urlencoded"
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(url, data=body, headers=headers, method="POST" if body else "GET")
    with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT) as resp:  # noqa: S310 (fixed GitHub URLs)
        return json.loads(resp.read().decode("utf-8"))


def github_login_for_code(code: str, settings: AuthSettings) -> str:
    """Swap the OAuth code for a GitHub token and return the user's login."""
    token_resp = _http_json(GITHUB_TOKEN_URL, data={
        "client_id": settings.client_id,
        "client_secret": settings.client_secret,
        "code": code,
        "redirect_uri": settings.callback_url,
    })
    access_token = token_resp.get("access_token")
    if not access_token:
        raise ValueError(f"GitHub gave no token ({token_resp.get('error') or 'unknown error'})")
    user = _http_json(GITHUB_USER_URL, token=access_token)
    login = user.get("login")
    if not login:
        raise ValueError("GitHub did not return a login")
    return str(login)


# ───────────────────────── Routes ─────────────────────────

router = APIRouter(prefix="/api/auth", tags=["auth"])


def _to_frontend(settings: AuthSettings, path: str, fragment: Dict[str, str]) -> RedirectResponse:
    url = f"{settings.frontend_url}{safe_return_path(path)}#{urllib.parse.urlencode(fragment)}"
    resp = RedirectResponse(url, status_code=302)
    resp.delete_cookie(NONCE_COOKIE, path="/api/auth")
    return resp


@router.get("/config")
def auth_config() -> Dict[str, Any]:
    """What sign-in this server offers; the frontend shows the matching button."""
    s = load_settings()
    return {"github": s.github_enabled, "dev_login": s.dev_login_enabled}


@router.get("/me")
def auth_me(authorization: Optional[str] = Header(default=None)) -> Dict[str, Any]:
    reviewer = reviewer_from_header(authorization, load_settings())
    return {"login": reviewer.login, "reviewer": True}


@router.get("/github/login")
def github_login(request: Request, return_to: Optional[str] = Query(default=None)):
    s = load_settings()
    if not s.github_enabled:
        raise HTTPException(status_code=503, detail="GitHub sign-in is not configured on this server")
    nonce = secrets.token_urlsafe(24)
    state = sign({"k": "state", "n": nonce, "r": safe_return_path(return_to),
                  "exp": int(time.time() + STATE_SECONDS)}, s.secret)
    query = urllib.parse.urlencode({
        "client_id": s.client_id,
        "redirect_uri": s.callback_url,
        "scope": "read:user",
        "state": state,
        "allow_signup": "false",
    })
    resp = RedirectResponse(f"{GITHUB_AUTHORIZE_URL}?{query}", status_code=302)
    resp.set_cookie(NONCE_COOKIE, nonce, max_age=STATE_SECONDS, path="/api/auth", httponly=True,
                    secure=s.api_public_url.startswith("https://"), samesite="lax")
    return resp


@router.get("/github/callback")
def github_callback(request: Request, code: Optional[str] = None, state: Optional[str] = None,
                    error: Optional[str] = None):
    s = load_settings()
    if not s.github_enabled:
        raise HTTPException(status_code=503, detail="GitHub sign-in is not configured on this server")
    payload = verify(state or "", s.secret, kind="state")
    return_to = payload.get("r") if payload else None
    if error:
        return _to_frontend(s, return_to, {"auth_error": error})
    cookie_nonce = request.cookies.get(NONCE_COOKIE) or ""
    if not payload or not code or not hmac.compare_digest(str(payload.get("n", "")), cookie_nonce):
        return _to_frontend(s, return_to, {"auth_error": "invalid_state"})
    try:
        login = github_login_for_code(code, s)
    except (OSError, http.client.HTTPException, ValueError) as e:
        # OSError covers urllib's URLError and a timeout or reset while the
        # answer is being read; ValueError covers a body that is not JSON.
        logger.warning("GitHub sign-in failed: %s", e)
        return _to_frontend(s, return_to, {"auth_error": "github_failed"})
    if login.lower() not in s.allowed:
        logger.info("GitHub sign-in refused for %s (not on the reviewer list)", login)
        return _to_frontend(s, return_to, {"auth_error": "not_allowed", "login": login})
    logger.info("GitHub sign-in for reviewer %s", login)
    return _to_frontend(s, return_to, {"auth_token": make_session_token(login, s.secret)})


@router.post("/dev-login")
def dev_login() -> Dict[str, Any]:
    """Local development only: a session for AUTH_DEV_LOGIN_USER, no GitHub."""
    s = load_settings()
    if not s.dev_login_enabled:
        raise HTTPException(status_code=404, detail="Not found")
    return {"auth_token": make_session_token(s.dev_login_user, s.secret), "login": s.dev_login_user}
