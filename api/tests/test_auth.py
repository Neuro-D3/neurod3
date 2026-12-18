"""
GitHub sign-in (api/auth.py): signed tokens, the allowlist, the OAuth state
and nonce checks, and the redirect back to the frontend. GitHub itself is
never called: github_login_for_code is replaced.
"""

import http.client
import urllib.error
import urllib.parse

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

import auth as A
import main as M

SECRET = "test-secret"
ENV = {
    "GITHUB_CLIENT_ID": "cid",
    "GITHUB_CLIENT_SECRET": "csecret",
    "AUTH_SECRET": SECRET,
    "REVIEW_ALLOWED_GITHUB_USERS": "NateRose, @ben-dichter",
    "API_PUBLIC_URL": "https://api.example.org/",
    "FRONTEND_URL": "https://app.example.org",
}


@pytest.fixture
def env(monkeypatch):
    for k in ("GITHUB_CLIENT_ID", "GITHUB_CLIENT_SECRET", "AUTH_SECRET", "REVIEW_ALLOWED_GITHUB_USERS",
              "API_PUBLIC_URL", "FRONTEND_URL", "AUTH_DEV_LOGIN_USER"):
        monkeypatch.delenv(k, raising=False)
    for k, v in ENV.items():
        monkeypatch.setenv(k, v)
    return monkeypatch


@pytest.fixture
def client(env):
    return TestClient(M.app)


def test_allowlist_parsing():
    assert A.parse_allowlist(" NateRose, @ben-dichter  x ") == frozenset({"naterose", "ben-dichter", "x"})
    assert A.parse_allowlist(None) == frozenset()


def test_sign_verify_round_trip_and_tampering():
    tok = A.make_session_token("NateRose", SECRET, now=1000)
    assert A.verify(tok, SECRET, kind="session", now=1001)["u"] == "NateRose"
    assert A.verify(tok, "other", kind="session", now=1001) is None
    assert A.verify(tok, SECRET, kind="state", now=1001) is None
    assert A.verify(tok, SECRET, kind="session", now=1000 + A.SESSION_SECONDS + 1) is None
    body, mac = tok.split(".")
    forged = A._b64(b'{"exp":99999999999,"k":"session","u":"mallory"}')
    assert A.verify(f"{forged}.{mac}", SECRET, kind="session") is None
    assert A.verify("garbage", SECRET, kind="session") is None


@pytest.mark.parametrize("token", [
    "t\u00e9st.c2ln",          # a non-ASCII character in the body
    "dGVzdA.s\u00efg",         # or in the signature
    "\u65e5\u672c.\u8a9e",     # nothing ASCII at all
    "dGVzdA.!!!!",             # not base64
])
def test_a_token_that_is_not_ours_is_refused_not_an_error(token):
    assert A.verify(token, SECRET, kind="session") is None


def test_a_non_ascii_bearer_token_is_401(client):
    r = client.get("/api/auth/me", headers={"Authorization": "Bearer t\u00e9st.c2ln".encode("latin-1")})
    assert r.status_code == 401


@pytest.mark.parametrize("path,expected", [
    ("/paper-mapping?tab=review", "/paper-mapping?tab=review"),
    ("//evil.example", "/paper-mapping?tab=review"),
    ("https://evil.example", "/paper-mapping?tab=review"),
    ("/\\evil.example", "/paper-mapping?tab=review"),
    (None, "/paper-mapping?tab=review"),
])
def test_safe_return_path(path, expected):
    assert A.safe_return_path(path) == expected


def test_reviewer_from_header(env):
    s = A.load_settings()
    ok = A.make_session_token("naterose", SECRET)
    assert A.reviewer_from_header(f"Bearer {ok}", s).login == "naterose"
    with pytest.raises(HTTPException) as e:
        A.reviewer_from_header(None, s)
    assert e.value.status_code == 401
    with pytest.raises(HTTPException) as e:
        A.reviewer_from_header(f"Bearer {A.make_session_token('stranger', SECRET)}", s)
    assert e.value.status_code == 403
    off = A.load_settings({})
    with pytest.raises(HTTPException) as e:
        A.reviewer_from_header(f"Bearer {ok}", off)
    assert e.value.status_code == 503


def test_removed_from_allowlist_is_refused_at_once(env, client):
    tok = A.make_session_token("ben-dichter", SECRET)
    assert client.get("/api/auth/me", headers={"Authorization": f"Bearer {tok}"}).status_code == 200
    env.setenv("REVIEW_ALLOWED_GITHUB_USERS", "naterose")
    assert client.get("/api/auth/me", headers={"Authorization": f"Bearer {tok}"}).status_code == 403


def _login(client):
    r = client.get("/api/auth/github/login", params={"return_to": "/paper-mapping?tab=review"},
                   follow_redirects=False)
    assert r.status_code == 302
    q = urllib.parse.parse_qs(urllib.parse.urlparse(r.headers["location"]).query)
    assert q["client_id"] == ["cid"]
    assert q["redirect_uri"] == ["https://api.example.org/api/auth/github/callback"]
    assert q["scope"] == ["read:user"]
    nonce = r.cookies.get(A.NONCE_COOKIE)
    assert nonce
    return q["state"][0], nonce


def _fragment(location):
    url = urllib.parse.urlparse(location)
    return f"{url.scheme}://{url.netloc}{url.path}?{url.query}", dict(urllib.parse.parse_qsl(url.fragment))


def test_callback_issues_token_for_allowed_user(client, monkeypatch):
    state, nonce = _login(client)
    monkeypatch.setattr(A, "github_login_for_code", lambda code, s: "NateRose")
    client.cookies.set(A.NONCE_COOKIE, nonce, path="/api/auth")
    r = client.get("/api/auth/github/callback", params={"code": "c", "state": state}, follow_redirects=False)
    where, frag = _fragment(r.headers["location"])
    assert where == "https://app.example.org/paper-mapping?tab=review"
    payload = A.verify(frag["auth_token"], SECRET, kind="session")
    assert payload["u"] == "NateRose"


def test_callback_refuses_user_not_on_list(client, monkeypatch):
    state, nonce = _login(client)
    monkeypatch.setattr(A, "github_login_for_code", lambda code, s: "stranger")
    client.cookies.set(A.NONCE_COOKIE, nonce, path="/api/auth")
    r = client.get("/api/auth/github/callback", params={"code": "c", "state": state}, follow_redirects=False)
    _, frag = _fragment(r.headers["location"])
    assert frag == {"auth_error": "not_allowed", "login": "stranger"}


@pytest.mark.parametrize("failure", [
    TimeoutError("The read operation timed out"),       # GitHub stalls while we read its answer
    ConnectionResetError(104, "Connection reset by peer"),
    http.client.IncompleteRead(b"{"),
    http.client.RemoteDisconnected("Remote end closed connection without response"),
    urllib.error.URLError("no route"),
    ValueError("GitHub gave no token (bad_verification_code)"),
])
def test_callback_sends_the_browser_back_when_github_fails(client, monkeypatch, failure):
    state, nonce = _login(client)

    def fail(code, s):
        raise failure

    monkeypatch.setattr(A, "github_login_for_code", fail)
    client.cookies.set(A.NONCE_COOKIE, nonce, path="/api/auth")
    r = client.get("/api/auth/github/callback", params={"code": "c", "state": state}, follow_redirects=False)
    assert r.status_code == 302
    where, frag = _fragment(r.headers["location"])
    assert where == "https://app.example.org/paper-mapping?tab=review"
    assert frag == {"auth_error": "github_failed"}


def test_sign_in_is_off_without_a_secret(client, env):
    """No built-in secret: with AUTH_SECRET unset nothing is signed, whatever else is set."""
    env.delenv("AUTH_SECRET")
    env.setenv("AUTH_DEV_LOGIN_USER", "naterose")
    assert client.get("/api/auth/config").json() == {"github": False, "dev_login": False}
    assert client.post("/api/auth/dev-login").status_code == 404
    assert client.get("/api/auth/github/login", follow_redirects=False).status_code == 503
    forged = A.make_session_token("naterose", "local-development-only")
    assert client.get("/api/auth/me", headers={"Authorization": f"Bearer {forged}"}).status_code == 503


def test_callback_needs_matching_nonce(client, monkeypatch):
    state, _ = _login(client)
    monkeypatch.setattr(A, "github_login_for_code", lambda code, s: pytest.fail("must not call GitHub"))
    client.cookies.clear()
    client.cookies.set(A.NONCE_COOKIE, "someone-elses", path="/api/auth")
    r = client.get("/api/auth/github/callback", params={"code": "c", "state": state}, follow_redirects=False)
    assert _fragment(r.headers["location"])[1] == {"auth_error": "invalid_state"}
    forged = A.sign({"k": "state", "n": "x", "r": "/", "exp": 9999999999}, "wrong-secret")
    client.cookies.set(A.NONCE_COOKIE, "x", path="/api/auth")
    r = client.get("/api/auth/github/callback", params={"code": "c", "state": forged}, follow_redirects=False)
    assert _fragment(r.headers["location"])[1] == {"auth_error": "invalid_state"}


def test_dev_login_only_when_configured(client, env):
    assert client.post("/api/auth/dev-login").status_code == 404
    env.setenv("AUTH_DEV_LOGIN_USER", "naterose")
    r = client.post("/api/auth/dev-login")
    assert r.status_code == 200
    me = client.get("/api/auth/me", headers={"Authorization": f"Bearer {r.json()['auth_token']}"})
    assert me.json() == {"login": "naterose", "reviewer": True}
    assert client.get("/api/auth/config").json() == {"github": True, "dev_login": True}


def test_review_endpoints_need_sign_in(client):
    assert client.get("/api/reviews/primary-papers").status_code == 401
    assert client.post("/api/reviews/primary-papers/DANDI/000001/calls",
                       json={"doi": "10.1000/x", "call": "primary"}).status_code == 401
