"""The `sre-agent` console script (spec L2-M3-I02 D26; L2-M3-S01 §6.9; L2-M3-S02 §6.10; L2-M3-S03 §6.8;
L2-M3-S04 §6.11; L2-M3-S08 §6.13): `serve`, `health`, `config`, `mcp`, `llm` and `auth`.

Module-level imports are the standard library only, so the `health` probe stays far under its timeout (D-238); the
configuration, LangGraph, the registries, the MCP gateway, the LLM client and the gRPC server are imported inside the
commands that use them. `serve` hosts the gRPC server, the gateway, the client and the heartbeat on one asyncio loop
(L2-M3-S08). The environment variables read are `SRE_LLM_PROVIDER`, `OPENAI_API_KEY` and `OPENAI_API_KEY_FILE` (in
`sre_agent.llm`, L2-M3-S03 D8, D9), `SRE_AGENT_CHATGPT_CREDENTIALS_FILE` (in `sre_agent.llm.plan.credential`,
L2-M3-S04 D8), `SRE_AGENT_MCP_TOKEN_FILE` (in `sre_agent.gateway.token`, L2-M3-S02 D2) and
`SRE_AGENT_SHARED_SECRET_FILE` (in `sre_agent.server.secret`, L2-M3-S08 D3); the configuration directory is a flag
whose default is the image's /app/config (L2-M3-S01 D5), and the listen address is `serve --listen` (L2-M3-S08 D28).
"""

import argparse
import asyncio
import logging
import sys
import time
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Final, Literal

from sre_agent import heartbeat

if TYPE_CHECKING:
    from sre_agent.config import ConfigInvalid
    from sre_agent.llm import ApiKey, PlanSession
    from sre_agent.llm.key import KeyProblem
    from sre_agent.llm.provider import PlanProblem, ProviderName

DEFAULT_STATE_DIR: Final = Path("/var/lib/sre-agent")
DAY_S: Final = 86_400
# One fixed line per sign-in refusal (spec L2-M3-S04 §6.11); never provider or input text.
LOGIN_EXPLAINED: Final = {
    "path_in_repository": "the credentials path is inside a git repository; choose one outside it with --credentials",
    "credential_malformed": "the existing credential file is not usable; run again with --new",
    "host_id_malformed": "the chatgpt-host-id file beside the credentials is not a host id; fix or remove it",
    "discovery_invalid": "auth.openai.com's OpenID configuration or keys were not usable; try again later",
    "unreachable": "auth.openai.com could not be reached",
    "timeout": "no sign-in reached the callback in time; run again",
    "access_denied": "the sign-in was not completed; nothing was saved",
    "registration_incomplete": "the sign-in returned no issued client id; nothing was saved, run again",
    "registration_mismatch": "the sign-in returned another client id than the saved one; run again with --new",
    "code_rejected": "the authorization code was refused; run again",
    "client_invalid": "OpenAI refused this registration (invalid_client); run again with --new",
    "exchange_failed": "the code exchange did not return usable tokens; run again",
    "id_token_invalid": "the ID token did not validate; nothing was saved",
    "identity_mismatch": "this is another account than the saved one; use --new for another account",
    "scope_missing": "the record was written; sign in again and grant ChatGPT plan use",
}

DEFAULT_CONFIG_DIR: Final = Path("/app/config")
LISTEN: Final = "0.0.0.0:50051"  # the gRPC listen default, inside the compose network (L2-M3-S08 D28)

log = logging.getLogger("sre_agent")


def _serve(state_dir: Path, config_dir: Path, listen: str) -> int:
    # The startup checks run before the first heartbeat (L2-M3-S01 D28): an invalid configuration never runs.
    from sre_agent.config import ConfigInvalid, load_and_compile
    from sre_agent.registry import production_registries

    registries = production_registries()
    try:
        loaded, _ = load_and_compile(config_dir, registries)
    except ConfigInvalid as exc:
        return _config_refused(exc, config_dir)
    nodes = len(loaded.graph.nodes) + sum(len(body.nodes) for body in loaded.graph.subgraphs.values())
    log.info("config %s loaded: %d nodes", loaded.digest, nodes)
    # An unknown SRE_LLM_PROVIDER is a configuration error (L2-M3-S03 D7); a missing key is readiness, never fatal.
    from sre_agent.llm.provider import ProviderConfigError, configured_provider

    try:
        provider = configured_provider()
    except ProviderConfigError as exc:
        print(f"sre-agent serve: {exc}", file=sys.stderr)
        return 1
    # Without its shared secret the server can authenticate no one (L2-M3-S08 D19); the value is never printed.
    from sre_agent.server.secret import SecretError, read_secret, secret_path

    try:
        secret = read_secret(secret_path())
    except SecretError as exc:
        print(f"sre-agent serve: SRE_AGENT_SHARED_SECRET_FILE: {exc.reason}", file=sys.stderr)
        return 1

    # The MCP gateway, the LLM client and the gRPC server share one event loop (L2-M3-S08 §6.13; D-260 executed).
    # Neither readiness gates serve or health (D-238): each probes and logs, and the heartbeat runs on that loop.
    from sre_agent.gateway import Gateway
    from sre_agent.gateway.token import token_path
    from sre_agent.llm import ApiKey, PlanSession, build_llm
    from sre_agent.server.runtime import BindError, serve
    from sre_agent.server.store import StoreError

    gateway = Gateway(loaded.agent.mcp, token_file=token_path())
    credentials = _credentials(provider)
    llm = build_llm(loaded.agent, provider, credentials)
    if llm.readiness.reason != "checking":
        log.warning("llm provider %s: not ready: %s", provider, llm.readiness.reason)
    elif isinstance(credentials, ApiKey):
        log.info("llm provider %s: key from %s", provider, credentials.source)
    elif isinstance(credentials, PlanSession):
        days = max(0, int(credentials.sign_in_expires_at - time.time()) // DAY_S)
        log.info("llm provider %s: signed in, sign-in valid for %d days", provider, days)
    body = serve(
        state_dir=state_dir,
        config_dir=config_dir,
        listen=listen,
        secret=secret,
        registries=registries,
        gateway=gateway,
        llm=llm,
    )
    try:
        return asyncio.run(body)
    except ConfigInvalid as exc:
        return _config_refused(exc, config_dir)
    except (StoreError, BindError) as exc:
        print(f"sre-agent serve: {exc}", file=sys.stderr)
        return 1


def _config_refused(exc: "ConfigInvalid", config_dir: Path) -> int:
    for error in exc.errors:
        print(error, file=sys.stderr)
    print(f"sre-agent serve: {len(exc.errors)} error(s) in {config_dir.as_posix()}", file=sys.stderr)
    return 1


def _credentials(provider: "ProviderName") -> "ApiKey | PlanSession | KeyProblem | PlanProblem":
    """The provider's own credentials only (spec L2-M3-S04 D17): the plan never reads the API key, and the API key
    never opens the plan's file."""
    if provider == "openai_api_key":
        from sre_agent.llm.key import resolve_key

        return resolve_key()
    from sre_agent.llm.plan.credential import credentials_path
    from sre_agent.llm.plan.session import load_plan

    return load_plan(credentials_path())


def _health(state_dir: Path) -> int:
    reason = heartbeat.stale_reason(state_dir, time.time())
    if reason is None:
        return 0
    print(f"sre-agent health: {reason}", file=sys.stderr)
    return 1


def _config_validate(config_dir: Path) -> int:
    """The gate sre-config-valid (L2-M3-S01 D16): the full startup checks, compile included, offline."""
    shown = config_dir.as_posix()
    if not config_dir.is_dir():
        print(f"sre-agent config validate: {shown} is not a directory", file=sys.stderr)
        return 2
    from sre_agent.config import ConfigInvalid, load_and_compile
    from sre_agent.registry import production_registries

    try:
        loaded, _ = load_and_compile(config_dir, production_registries())
    except ConfigInvalid as exc:
        for error in exc.errors:
            print(error, file=sys.stderr)
        print(f"sre-agent config validate: {len(exc.errors)} error(s) in {shown}", file=sys.stderr)
        return 1
    print(f"sre-agent config validate: {shown} is valid, config digest {loaded.digest}")
    return 0


def _mcp_check(config_dir: Path, host: str | None, container: str | None, rounds: int) -> int:
    """Readiness, then the optional drill (L2-M3-S02 §6.10, D16): counts and ids only."""
    import anyio

    from sre_agent.config import ConfigInvalid, load_config
    from sre_agent.gateway.check import run_check
    from sre_agent.gateway.token import token_path
    from sre_agent.registry import production_registries

    try:
        loaded = load_config(config_dir, production_registries())
    except ConfigInvalid as exc:
        for error in exc.errors:
            print(error, file=sys.stderr)
        print(f"sre-agent mcp check: {len(exc.errors)} error(s) in {config_dir.as_posix()}", file=sys.stderr)
        return 1
    logging.basicConfig(level=logging.ERROR, stream=sys.stderr, format="%(asctime)s %(levelname)s %(message)s")

    async def check() -> int:
        return await run_check(
            loaded.agent, token_path(), host=host, container=container, rounds=rounds, out=lambda line: print(line)
        )

    return anyio.run(check)


def _mcp_set_token() -> int:
    """Write the sre-agent user's MCP token from stdin to its 0600 file (L2-M3-S02 D2); never echo the input."""
    from sre_agent.gateway.token import MAX_TOKEN_BYTES, TokenError, token_path, write_token

    path = token_path()
    if path is None:
        print("sre-agent mcp set-token: SRE_AGENT_MCP_TOKEN_FILE is not set", file=sys.stderr)
        return 2
    raw = sys.stdin.buffer.read(MAX_TOKEN_BYTES + 1)
    try:
        write_token(path, raw)
    except TokenError:
        print("sre-agent mcp set-token: not an MCP token (obs_mcp_ and 43 characters)", file=sys.stderr)
        return 1
    print(f"sre-agent mcp set-token: written to {path.as_posix()}")
    return 0


def _llm_check(config_dir: Path, smoke: bool, kind: str, role: str) -> int:
    """Readiness, then the optional paid smoke call (L2-M3-S03 §6.8, D13; `manual` M1): ids and counts only."""
    import anyio

    from sre_agent.config import ConfigInvalid, load_config
    from sre_agent.llm.check import run_check
    from sre_agent.llm.provider import ProviderConfigError, configured_provider
    from sre_agent.registry import production_registries

    try:
        loaded = load_config(config_dir, production_registries())
    except ConfigInvalid as exc:
        for error in exc.errors:
            print(error, file=sys.stderr)
        print(f"sre-agent llm check: {len(exc.errors)} error(s) in {config_dir.as_posix()}", file=sys.stderr)
        return 1
    try:
        provider = configured_provider()
    except ProviderConfigError as exc:
        print(f"sre-agent llm check: {exc}", file=sys.stderr)
        return 1
    logging.basicConfig(level=logging.ERROR, stream=sys.stderr, format="%(asctime)s %(levelname)s %(message)s")
    credentials = _credentials(provider)
    smoke_kind: Literal["structured", "text"] = "text" if kind == "text" else "structured"

    async def check() -> int:
        return await run_check(
            loaded.agent, provider, credentials, smoke=smoke, kind=smoke_kind, role=role, out=lambda line: print(line)
        )

    return anyio.run(check)


def _llm_set_key() -> int:
    """Write the OpenAI API key from stdin to its 0600 file (L2-M3-S03 D8); never echo the input."""
    from sre_agent.llm.key import MAX_KEY_BYTES, ApiKeyError, key_file_path, write_key

    path = key_file_path()
    if path is None:
        print("sre-agent llm set-key: OPENAI_API_KEY_FILE is not set", file=sys.stderr)
        return 2
    raw = sys.stdin.buffer.read(MAX_KEY_BYTES + 1)
    try:
        write_key(path, raw)
    except ApiKeyError:
        print("sre-agent llm set-key: not an API key (20-512 printable characters, no spaces)", file=sys.stderr)
        return 1
    print(f"sre-agent llm set-key: written to {path.as_posix()}; restart sre-agent to use it")
    return 0


def _auth_login(credentials: Path | None, port: int, timeout: int, new: bool) -> int:
    """Sign in with ChatGPT on the operator's PC (spec L2-M3-S04 D5): the authorize URL and the signed-in email go to
    the operator's own terminal; nothing else printed carries a secret (D28)."""
    import anyio

    from sre_agent.llm.plan import credential, login, oauth

    path = credentials or credential.credentials_path() or credential.default_credentials_path()

    async def sign_in() -> credential.PlanCredential:
        http = oauth.http_client()
        try:
            return await login.run_login(
                path, new=new, port=port, timeout_s=timeout, open_browser=login.open_in_browser, out=print, http=http
            )
        finally:
            await http.aclose()

    try:
        record = anyio.run(sign_in)
    except login.LoginError as exc:
        print(f"sre-agent auth login: {exc.reason}: {LOGIN_EXPLAINED[exc.reason]}", file=sys.stderr)
        return 2 if exc.reason == "path_in_repository" else 1
    print(f"sre-agent auth login: signed in as {record.email or 'the account'}; written to {path.as_posix()}")
    print(
        "sre-agent auth login: copy this file to one host only, run sre-agent auth import there, then delete this copy"
    )
    return 0


def _auth_import() -> int:
    """Put a PC's credential file on this host's volume with this host's own id (spec L2-M3-S04 D10); never echo it."""
    from sre_agent.llm.plan.credential import CredentialError, credentials_path, import_credential
    from sre_agent.llm.plan.endpoints import MAX_CREDENTIAL_BYTES

    path = credentials_path()
    if path is None:
        print("sre-agent auth import: SRE_AGENT_CHATGPT_CREDENTIALS_FILE is not set", file=sys.stderr)
        return 2
    raw = sys.stdin.buffer.read(MAX_CREDENTIAL_BYTES + 1)
    try:
        import_credential(path, raw, now=time.time())
    except CredentialError as exc:
        print(f"sre-agent auth import: not a usable ChatGPT credential file ({exc.reason})", file=sys.stderr)
        return 1
    print(f"sre-agent auth import: written to {path.as_posix()} with this host's id; restart sre-agent to use it")
    return 0


def _bounded(low: int, high: int) -> Callable[[str], int]:
    def parse(text: str) -> int:
        value = int(text)
        if not low <= value <= high:
            raise argparse.ArgumentTypeError(f"must be {low} to {high}")
        return value

    return parse


def _rounds(text: str) -> int:
    value = int(text)
    if not 1 <= value <= 50:
        raise argparse.ArgumentTypeError("must be 1 to 50")
    return value


def _config_schemas(out: Path) -> int:
    from sre_agent.config.schemas import write_schemas

    for path in write_schemas(out):
        print(f"sre-agent config schemas: wrote {path.as_posix()}")
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="sre-agent", description="The SRE agent (L2 decision 9).")
    commands = parser.add_subparsers(dest="command", required=True)
    serve = commands.add_parser("serve", help="check the configuration, then serve gRPC, writing the heartbeat")
    health = commands.add_parser("health", help="exit 0 if the heartbeat is fresh, 1 otherwise")
    for sub in (serve, health):
        sub.add_argument("--state-dir", type=Path, default=DEFAULT_STATE_DIR, help="the agent's state directory")
    serve.add_argument("--listen", default=LISTEN, help=f"the gRPC listen address (default {LISTEN})")
    config = commands.add_parser("config", help="work with the YAML configuration")
    config_commands = config.add_subparsers(dest="config_command", required=True)
    validate = config_commands.add_parser("validate", help="run the startup checks over a configuration directory")
    for sub in (serve, validate):
        sub.add_argument("--config-dir", type=Path, default=DEFAULT_CONFIG_DIR, help="the configuration directory")
    schemas = config_commands.add_parser("schemas", help="write the JSON Schemas of the four document kinds")
    schemas.add_argument("--out", type=Path, required=True, help="the directory to write them to")
    mcp = commands.add_parser("mcp", help="the MCP tool gateway: readiness and the sre-agent user's token")
    mcp_commands = mcp.add_subparsers(dest="mcp_command", required=True)
    check = mcp_commands.add_parser("check", help="report readiness; with --host and --container, run the drill")
    check.add_argument("--config-dir", type=Path, default=DEFAULT_CONFIG_DIR, help="the configuration directory")
    check.add_argument("--host", help="the drill's host id")
    check.add_argument("--container", help="the drill's container (requires --host)")
    check.add_argument("--rounds", type=_rounds, default=5, help="drill rounds, 1 to 50 (default 5)")
    mcp_commands.add_parser("set-token", help="write the MCP token read from stdin to SRE_AGENT_MCP_TOKEN_FILE (0600)")
    llm = commands.add_parser("llm", help="the LLM client: readiness, the smoke call and the API key")
    llm_commands = llm.add_subparsers(dest="llm_command", required=True)
    llm_check = llm_commands.add_parser("check", help="report readiness; with --smoke, make one paid model call")
    llm_check.add_argument("--config-dir", type=Path, default=DEFAULT_CONFIG_DIR, help="the configuration directory")
    llm_check.add_argument("--smoke", action="store_true", help="make one model call (paid; manual M1)")
    llm_check.add_argument("--kind", choices=["structured", "text"], default="structured", help="the smoke call's kind")
    llm_check.add_argument("--role", default="writer", help="the smoke call's model role (default writer)")
    llm_commands.add_parser("set-key", help="write the OpenAI API key read from stdin to OPENAI_API_KEY_FILE (0600)")
    auth = commands.add_parser("auth", help="the ChatGPT plan's sign-in: login on the PC, import on the host")
    auth_commands = auth.add_subparsers(dest="auth_command", required=True)
    login = auth_commands.add_parser("login", help="sign in with ChatGPT through a 127.0.0.1 callback (the PC)")
    login.add_argument("--credentials", type=Path, help="the credential file (default: the env key, else ~/.config)")
    login.add_argument("--port", type=_bounded(0, 65535), default=1455, help="the callback port; 0 picks a free one")
    login.add_argument("--timeout", type=_bounded(10, 1800), default=300, help="seconds to wait, 10 to 1800")
    login.add_argument("--new", action="store_true", help="register again, ignoring a saved record")
    auth_commands.add_parser("import", help="write the credential file read from stdin, with this host's id (0600)")

    args = parser.parse_args(argv)
    if args.command == "serve":
        logging.basicConfig(level=logging.INFO, stream=sys.stderr, format="%(asctime)s %(levelname)s %(message)s")
        return _serve(args.state_dir, args.config_dir, args.listen)
    if args.command == "health":
        return _health(args.state_dir)
    if args.command == "auth":
        if args.auth_command == "import":
            return _auth_import()
        return _auth_login(args.credentials, args.port, args.timeout, args.new)
    if args.command == "llm":
        if args.llm_command == "set-key":
            return _llm_set_key()
        return _llm_check(args.config_dir, args.smoke, args.kind, args.role)
    if args.command == "mcp":
        if args.mcp_command == "set-token":
            return _mcp_set_token()
        if args.container is not None and args.host is None:
            check.error("--container requires --host")
        return _mcp_check(args.config_dir, args.host, args.container, args.rounds)
    if args.config_command == "validate":
        return _config_validate(args.config_dir)
    return _config_schemas(args.out)
