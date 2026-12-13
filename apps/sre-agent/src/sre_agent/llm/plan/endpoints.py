"""The ChatGPT plan's fixed URLs and protocol bounds (spec L2-M3-S04 §6.1; D3, D23, D29).

Every value is a code constant, never YAML or env: the egress hosts stay what scope §3.6 says, and the bounds are
protocol safety limits (invariant 5), not tunables. `RESOURCE` is also the LLM client's API base URL (one value).
"""

from typing import Final

AUTH_ISSUER: Final = "https://auth.openai.com"
AUTHORIZE_URL: Final = "https://auth.openai.com/api/accounts/authorize"
TOKEN_URL: Final = "https://auth.openai.com/api/accounts/oauth/token"  # noqa: S105 - a URL, not a password
DISCOVERY_URL: Final = "https://auth.openai.com/.well-known/openid-configuration"
JWKS_PREFIX: Final = "https://auth.openai.com/"  # a discovered jwks_uri must start with it
RESOURCE: Final = "https://api.openai.com/v1"  # also client.API_BASE_URL
REGISTRATION_CLIENT_ID: Final = "dynamic_agent_client"  # first registration only; never saved
AGENT_NAME_HINT: Final = "frondro"  # first registration only; the app's own name (SIWC terms §1, L2-M4-S10)
SCOPES: Final = ("openid", "profile", "email", "offline_access", "resource.invoke", "chatgpt.tokens.use.direct")
PLAN_SCOPE: Final = "chatgpt.tokens.use.direct"
LOOPBACK_HOST: Final = "127.0.0.1"  # never "localhost"
CALLBACK_PATH: Final = "/auth/callback"
LIMIT_CODE: Final = "subscription_sharing_usage_limit_exceeded"
USAGE_URL: Final = "https://chatgpt.com/settings/usage"  # for W06 (H3); never called
TERMINAL_REFRESH_ERRORS: Final = frozenset(
    {
        "invalid_grant",
        "invalid_refresh_token",
        "token_expired",
        "refresh_token_expired",
        "refresh_token_invalidated",
        "refresh_token_reused",
    }
)
ID_TOKEN_ALGORITHMS: Final = ("RS256", "ES256")
REFRESH_MARGIN_S: Final = 300
REFRESH_LIFETIME_S: Final = 30 * 86_400
JWT_LEEWAY_S: Final = 60
AUTH_TIMEOUT_S: Final = 30.0
AUTH_CONNECT_TIMEOUT_S: Final = 10.0
LOCK_WAIT_S: Final = 30.0
LOCK_POLL_S: Final = 0.05
MAX_CREDENTIAL_BYTES: Final = 65_536
MAX_TOKEN_CHARS: Final = 16_384
MAX_AUTH_RESPONSE_BYTES: Final = 65_536
MAX_JWKS_KEYS: Final = 32
MAX_CALLBACK_HEAD_BYTES: Final = 8_192
CALLBACK_READ_S: Final = 5.0
MAX_CALLBACK_CONNECTIONS: Final = 32
DEFAULT_LOGIN_PORT: Final = 1455
DEFAULT_LOGIN_TIMEOUT_S: Final = 300
