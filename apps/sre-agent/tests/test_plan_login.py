"""Sign in with ChatGPT, the credential file and `auth import` (spec L2-M3-S04 T1-T5; AC2, AC3, AC8).

Every login runs the real CLI and a real 127.0.0.1 listener against the in-process fake authorization server; the
browser is the fake's raw-socket opener. Keys and tokens are minted at runtime (D22).
"""

import base64
import hashlib
import io
import json
import os
import re
import secrets
import socket
import time
from collections.abc import Callable
from pathlib import Path
from urllib.parse import parse_qsl, urlsplit

import anyio
import pytest
from authfake import AuthReply, FakeAuth, Visit, credential_file
from cryptography.hazmat.primitives.asymmetric import rsa

from sre_agent import cli
from sre_agent.llm.plan import oauth
from sre_agent.llm.plan.credential import (
    PlanCredential,
    ensure_host_id,
    host_id_path,
    read_credential,
    write_credential,
)
from sre_agent.llm.plan.endpoints import AUTH_ISSUER, AUTHORIZE_URL, REGISTRATION_CLIENT_ID, RESOURCE, SCOPES
from sre_agent.llm.plan.login import LoginError, run_login
from sre_agent.llm.plan.session import load_plan

NO_PLAN_SCOPE = "openid profile email offline_access resource.invoke"
REAL_HTTP_CLIENT = oauth.http_client


class Opener:
    """A browser opener that records the URL and visits nothing."""

    def __init__(self) -> None:
        self.urls: list[str] = []

    async def __call__(self, url: str) -> None:
        self.urls.append(url)


def login(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    fake: FakeAuth,
    path: Path,
    *visits: Visit,
    new: bool = False,
    opener: Callable[[str], object] | None = None,
    patch_http: bool = True,
) -> tuple[int, str, str]:
    monkeypatch.setattr("sre_agent.llm.plan.oauth.http_client", fake.client if patch_http else REAL_HTTP_CLIENT)
    monkeypatch.setattr("sre_agent.llm.plan.login.open_in_browser", opener or fake.browser(*visits))
    code = cli.main(["auth", "login", "--port", "0", "--credentials", str(path), *(["--new"] if new else [])])
    out, err = capsys.readouterr()
    return code, out, err


def record(path: Path) -> PlanCredential:
    got = read_credential(path)
    assert isinstance(got, PlanCredential), got
    return got


def private(path: Path) -> bool:
    return os.name != "posix" or path.stat().st_mode & 0o777 == 0o600  # the mode is POSIX-only (G11)


def test_first_registration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """T1 (AC2, AC3): listener first, D4's exact parameters, the exchange, the validated record written 0600."""
    fake = FakeAuth()
    path = tmp_path / "home" / ".config" / "sre-agent" / "chatgpt-credentials.json"
    code, out, _ = login(
        monkeypatch, capsys, fake, path, Visit(path="/callback"), Visit(state="wrong"), Visit(client_id="issued")
    )
    assert code == 0 and path.as_posix() in out
    assert fake.statuses == [404, 400, 200]

    url, a = fake.authorize_url, fake.authorize
    host_id = host_id_path(path).read_text(encoding="ascii")
    parts = urlsplit(url)
    assert f"{parts.scheme}://{parts.netloc}{parts.path}" == AUTHORIZE_URL
    assert (a["response_type"], a["client_id"], a["agent_name_hint"]) == ("code", REGISTRATION_CLIENT_ID, "frondro")
    assert re.fullmatch(r"http://127\.0\.0\.1:\d+/auth/callback", a["redirect_uri"]), a["redirect_uri"]
    assert "redirect_uri=http%3A%2F%2F127.0.0.1%3A" in url and "scope=openid%20profile%20email%20" in url
    assert a["scope"].split() == list(SCOPES) and a["resource"] == RESOURCE and a["code_challenge_method"] == "S256"
    assert len(a["state"]) >= 43 and len(a["nonce"]) >= 43
    assert a["ext_agent_host_id"] == host_id and host_id.startswith("urn:uuid:")
    assert not a.keys() & {"id_token_hint", "login_hint", "prompt"}

    assert [(r.method, r.path) for r in fake.requests] == [
        ("GET", "/.well-known/openid-configuration"),
        ("GET", "/.well-known/jwks.json"),
        ("POST", "/api/accounts/oauth/token"),
    ]
    (form,) = fake.token_posts()
    verifier = form["code_verifier"]
    assert form == {
        "grant_type": "authorization_code",
        "client_id": fake.client_id,
        "code": fake.codes[-1],
        "code_verifier": verifier,
        "redirect_uri": a["redirect_uri"],
        "resource": RESOURCE,
    }
    digest = hashlib.sha256(verifier.encode("ascii")).digest()
    assert base64.urlsafe_b64encode(digest).rstrip(b"=").decode() == a["code_challenge"]

    cred = record(path)
    tokens = cred.tokens
    assert tokens is not None
    assert (cred.client_id, cred.subject, cred.email, cred.ext_agent_host_id) == (
        fake.client_id,
        fake.subject,
        fake.email,
        host_id,
    )
    assert (tokens.access_token, tokens.refresh_token) == fake.issued[0] and tokens.scopes == list(SCOPES)
    assert (tokens.expires_at - tokens.issued_at, tokens.refresh_expires_at - tokens.issued_at) == (3600, 2_592_000)
    assert private(path) and private(host_id_path(path))
    assert [p.name for p in path.parent.iterdir() if p.name.endswith(".tmp")] == []


def test_reauthorization_and_identity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """T2 (AC2): reauthorization reuses the issued id with no hint; another account is refused unless --new."""
    fake = FakeAuth()
    path = tmp_path / "pc" / "chatgpt-credentials.json"
    assert login(monkeypatch, capsys, fake, path, Visit())[0] == 0
    host_id = host_id_path(path).read_text(encoding="ascii")

    code, _, _ = login(monkeypatch, capsys, fake, path, Visit(client_id=None))
    a = fake.authorize
    assert code == 0 and a["client_id"] == fake.client_id and "agent_name_hint" not in a
    assert a["ext_agent_host_id"] == host_id and fake.token_posts()[-1]["client_id"] == fake.client_id
    tokens = record(path).tokens
    assert tokens is not None and (tokens.access_token, tokens.refresh_token) == fake.issued[-1]

    before = path.read_bytes()
    fake.script(fake.tokens(sub="user-other"))
    code, _, err = login(monkeypatch, capsys, fake, path, Visit(client_id=None))
    assert code == 1 and "identity_mismatch" in err and path.read_bytes() == before

    fake.client_id, fake.subject = "oaiapp_" + secrets.token_hex(8), "user-" + secrets.token_hex(6)
    code, _, _ = login(monkeypatch, capsys, fake, path, Visit(), new=True)
    assert code == 0 and (fake.authorize["client_id"], fake.authorize["agent_name_hint"]) == (
        REGISTRATION_CLIENT_ID,
        "frondro",
    )
    cred = record(path)
    assert (cred.client_id, cred.subject, cred.ext_agent_host_id) == (fake.client_id, fake.subject, host_id)

    other = tmp_path / "registered" / "chatgpt-credentials.json"
    host = ensure_host_id(host_id_path(other))
    write_credential(
        other,
        PlanCredential(
            version=1, issuer=AUTH_ISSUER, client_id=fake.client_id, ext_agent_host_id=host, tokens=None, saved_at=0
        ),
    )
    code, _, _ = login(monkeypatch, capsys, fake, other, Visit(client_id=None))
    assert code == 0 and fake.authorize["client_id"] == fake.client_id and "agent_name_hint" not in fake.authorize


def test_callback_refusals(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], blocked_requests: list[str]
) -> None:
    """T3 (AC2, AC8): a refused or incomplete callback exchanges and writes nothing; the wait is bounded; a path in a
    repository is refused first; the unpatched auth client is refused by the network guard."""
    rows = [
        (Visit(error="access_denied", code=False), "access_denied"),
        (Visit(client_id=None), "registration_incomplete"),
        (Visit(client_id="dynamic"), "registration_incomplete"),
    ]
    for i, (visit, reason) in enumerate(rows):
        fake = FakeAuth()
        path = tmp_path / f"row{i}" / "chatgpt-credentials.json"
        code, _, err = login(monkeypatch, capsys, fake, path, visit)
        assert (code, f": {reason}:" in err, fake.token_posts(), path.exists()) == (1, True, [], False), err

    fake, opener = FakeAuth(), Opener()
    path = tmp_path / "waiting" / "chatgpt-credentials.json"

    async def wait() -> float:
        started = time.monotonic()
        with pytest.raises(LoginError) as err:
            await run_login(
                path, new=False, port=0, timeout_s=0.3, open_browser=opener, out=lambda _: None, http=fake.client()
            )
        assert err.value.reason == "timeout"
        return time.monotonic() - started

    assert anyio.run(wait) < 2 and not path.exists()
    port = urlsplit(dict(parse_qsl(urlsplit(opener.urls[0]).query))["redirect_uri"]).port
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", port or 0))  # the listener is closed: its port is free again

    repo = tmp_path / "repo"
    (repo / ".git").mkdir(parents=True)
    fake, opener = FakeAuth(), Opener()
    path = repo / "nested" / "chatgpt-credentials.json"
    code, _, err = login(monkeypatch, capsys, fake, path, opener=opener)
    assert (code, "path_in_repository" in err, fake.requests, opener.urls) == (2, True, [], [])
    assert not host_id_path(path).exists()

    fake, opener = FakeAuth(), Opener()
    code, _, err = login(monkeypatch, capsys, fake, tmp_path / "guarded" / "c.json", opener=opener, patch_http=False)
    assert (code, ": unreachable:" in err, opener.urls) == (1, True, [])
    assert blocked_requests == ["GET auth.openai.com/.well-known/openid-configuration"]


def test_token_and_id_token_refusals(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """T4 (AC2, AC3): a refused exchange keeps only a first registration's issued id; every ID-token defect writes
    nothing; a missing plan scope writes the record but fails; --new never overwrites a good record on failure."""
    other_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)  # runtime (D22)
    rows: list[tuple[str, Callable[[FakeAuth], AuthReply], str]] = [
        ("refused", lambda f: f.error(400, "invalid_grant"), "code_rejected"),
        ("other_key", lambda f: f.tokens(key=other_key), "id_token_invalid"),
        ("nonce", lambda f: f.tokens(nonce="not-the-attempts-nonce"), "id_token_invalid"),
        ("audience", lambda f: f.tokens(aud="oaiapp_someone_else"), "id_token_invalid"),
        ("expired", lambda f: f.tokens(exp_in=-600), "id_token_invalid"),
        ("issuer", lambda f: f.tokens(iss="https://auth.example.test"), "id_token_invalid"),
        ("no_plan_scope", lambda f: f.tokens(scope=NO_PLAN_SCOPE), "scope_missing"),
    ]
    for name, reply, reason in rows:
        fake = FakeAuth()
        fake.script(reply(fake))
        path = tmp_path / name / "chatgpt-credentials.json"
        code, _, err = login(monkeypatch, capsys, fake, path, Visit())
        assert code == 1 and f": {reason}:" in err, (name, err)
        if name == "refused":
            cred = record(path)
            assert (cred.client_id, cred.tokens, cred.subject) == (fake.client_id, None, None)
            assert cred.ext_agent_host_id == host_id_path(path).read_text(encoding="ascii")
            assert load_plan(path) == "signed_out"
        elif name == "no_plan_scope":
            tokens = record(path).tokens
            assert tokens is not None and tokens.scopes == NO_PLAN_SCOPE.split()
            assert load_plan(path) == "scope_missing"
        else:
            assert not path.exists(), name

    fake = FakeAuth()
    path = tmp_path / "good" / "chatgpt-credentials.json"
    assert login(monkeypatch, capsys, fake, path, Visit())[0] == 0
    before = path.read_bytes()
    fake.script(fake.error(400, "invalid_grant"))
    code, _, _ = login(monkeypatch, capsys, fake, path, Visit(), new=True)
    assert code == 1 and path.read_bytes() == before


def test_import_keeps_this_hosts_id(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """T5 (AC3): import writes this host's own id over the PC's, keeps it across imports, refuses malformed input
    unchanged and unechoed, and needs the path key."""
    fake = FakeAuth()
    pc_path = tmp_path / "pc" / "chatgpt-credentials.json"
    pc = credential_file(pc_path, fake)
    pc_bytes = pc_path.read_bytes()
    target = tmp_path / "volume" / "chatgpt-credentials.json"
    monkeypatch.setenv("SRE_AGENT_CHATGPT_CREDENTIALS_FILE", str(target))

    def imported(data: bytes) -> tuple[int, str]:
        monkeypatch.setattr("sys.stdin", io.TextIOWrapper(io.BytesIO(data)))
        code = cli.main(["auth", "import"])
        out, err = capsys.readouterr()
        return code, out + err

    assert imported(pc_bytes)[0] == 0
    host = host_id_path(target).read_text(encoding="ascii")
    got = record(target)
    assert host.startswith("urn:uuid:") and host != pc.ext_agent_host_id
    assert got == pc.model_copy(update={"ext_agent_host_id": host, "saved_at": got.saved_at}) and private(target)
    assert imported(pc_bytes)[0] == 0 and host_id_path(target).read_text(encoding="ascii") == host
    assert record(target).ext_agent_host_id == host

    before = target.read_bytes()
    doc = json.loads(pc_bytes)
    refused = [
        (b"x" * 70_000, "too_large"),
        (b"{", "not_json"),
        (json.dumps({**doc, "client_id": REGISTRATION_CLIENT_ID}).encode(), "not_a_credential"),
        (json.dumps({**doc, "tokens": None}).encode(), "no_tokens"),
        (json.dumps({**doc, "tokens": {**doc["tokens"], "scopes": ["openid", "email"]}}).encode(), "scope_missing"),
    ]
    access, refresh = fake.issued[0]
    for data, reason in refused:
        code, shown = imported(data)
        assert (code, f"({reason})" in shown, target.read_bytes() == before) == (1, True, True), (reason, shown)
        assert access not in shown and refresh not in shown

    monkeypatch.delenv("SRE_AGENT_CHATGPT_CREDENTIALS_FILE")
    assert imported(pc_bytes)[0] == 2
