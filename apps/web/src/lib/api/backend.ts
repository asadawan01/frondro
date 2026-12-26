/**
 * The one server-side HTTP client. It is never imported by a Client Component: the browser
 * reaches the backend only through the same-origin `app/api/**` relays (🔶6, D11), so
 * `BACKEND_ORIGIN` and the session cookie never enter a client bundle (invariant 2).
 *
 * `backend.ts` is the single place the proxy timeouts and the cookie plumbing live (D5), so
 * neither can drift across the twenty-seven `app/api/**` relays: twenty-six same-origin for the browser
 * (`L1-M4-W03` D1 added `hosts/[hostId]`, `L1-M5-W13` the stats window, `L1-M7-W15` the two admin
 * relays, `L1-M9-W17` the three `…/logs` history relays and `hosts/[hostId]/archived-containers`,
 * `L1-M9-W21` `admin/archive/status`, `L1-M9-W22` `logs/search` and `logs/histogram`, `L1-M9-B28`
 * `admin/hosts/[hostId]/containers/[containerId]/logs`, `L2-M2-W01` `…/stats/history`, `L2-M2-W03`
 * `admin/metrics/status`, the five of `admin/hosts`: `L2-M5-W23` the list, one host, `…/token` and
 * `…/cancel`, `L2-M5-W24` `…/finish`) and the bearer-only `mcp` (`L1-M6-W14`, via `backendPassThrough`).
 */

import { ErrorCode, RESPONSE_VERSION } from "./types";

/**
 * Invariant 5: every async boundary is bounded. A compile-time constant, not an env key —
 * no operator tunes it (D15). It is the default bound for the NATS-backed routes only: it sits
 * above the backend's own 5 s `BACKEND_NATS_REQUEST_TIMEOUT`, so the upstream answers or fails
 * first and this is the backstop that turns a never-resolving spinner into a rendered error.
 * The history routes have their own bounds below (`L1-M9-W17` D2, D3).
 */
export const REQUEST_TIMEOUT_MS = 10_000;

/**
 * `L1-M9-W17` D2: the bound on the page, histogram and archived-list relays, on the admin archive
 * status relay (`L1-M9-W21` D12), and on the stats-history relay (`L2-M2-W01` D5), whose backend
 * budgets are the same 25 s. It sits above the backend's 25 s history budget (`api/history.go:57`)
 * and its 30 s `WriteTimeout` (`api/server.go:29`), so the backend answers or fails first
 * (invariant 5).
 */
export const HISTORY_TIMEOUT_MS = 35_000;

/**
 * `L1-M9-W17` D3: the bound on the **whole** export transfer, headers and body: the backend's
 * 15 min `exportMaxDuration` (`history/history.go:30`) plus its 30 s write window.
 */
export const EXPORT_TIMEOUT_MS = 960_000;

/**
 * `L2-M5-W23` D8: the admin host relays' bounds. The list lies above the issuer client's 20 s
 * (`issuer/client.go` `shortLimit`), a change above the backend's 60 s write window
 * (`api/adminhosts.go` `hostChangeWriteWindow`), so the backend's own answer arrives first.
 */
export const HOST_LIST_TIMEOUT_MS = 25_000;
export const HOST_CHANGE_TIMEOUT_MS = 65_000;

/**
 * The origin the route handlers proxy to. Server-side only — there is deliberately no
 * `NEXT_PUBLIC_` twin (D6). The default matches `.env.example`, so a checkout runs with no
 * `.env` at all.
 */
export const DEFAULT_BACKEND_ORIGIN = "http://127.0.0.1:8080";

export function backendOrigin(): string {
  const configured = process.env.BACKEND_ORIGIN;
  return configured !== undefined && configured !== "" ? configured : DEFAULT_BACKEND_ORIGIN;
}

/** The 502 every failure mode below collapses to, reusing the backend's own code taxonomy. */
function badGateway(): Response {
  return new Response(JSON.stringify({ version: RESPONSE_VERSION, error: ErrorCode.BadGateway }), {
    status: 502,
    headers: { "content-type": "application/json", "cache-control": "no-store" },
  });
}

/**
 * Issue one bounded request to the backend and hand back a `Response` a route handler can
 * return unchanged.
 *
 * The upstream status and body pass through byte-for-byte; only `Content-Type` and
 * `Set-Cookie` are copied, and `Cache-Control: no-store` is always set. Nothing is added to
 * the body and no `Access-Control-Allow-*` header is ever set — same-origin by construction.
 *
 * An abort, a connect failure or a body that is not JSON all answer
 * `502 {"version":1,"error":"bad_gateway"}` (D15) rather than throwing. `timeoutMs` bounds the
 * whole call; the history relays pass `HISTORY_TIMEOUT_MS` (`L1-M9-W17` D2).
 */
export async function backendFetch(
  path: string,
  init: RequestInit = {},
  cookie: string | null = null,
  timeoutMs: number = REQUEST_TIMEOUT_MS,
): Promise<Response> {
  const headers = new Headers(init.headers);
  if (cookie !== null && cookie !== "") {
    headers.set("cookie", cookie);
  }

  let upstream: Response;
  let body: string;
  try {
    upstream = await fetch(`${backendOrigin()}${path}`, {
      ...init,
      headers,
      cache: "no-store",
      redirect: "manual",
      signal: AbortSignal.timeout(timeoutMs),
    });
    body = await upstream.text();
  } catch {
    return badGateway();
  }

  if (body !== "") {
    try {
      JSON.parse(body);
    } catch {
      return badGateway();
    }
  }

  const out = new Headers({ "cache-control": "no-store" });
  const contentType = upstream.headers.get("content-type");
  if (contentType !== null) {
    out.set("content-type", contentType);
  }
  const setCookie = upstream.headers.get("set-cookie");
  if (setCookie !== null) {
    out.set("set-cookie", setCookie);
  }
  return new Response(body === "" ? null : body, { status: upstream.status, headers: out });
}

/**
 * `L1-M6-W14` D4: the MCP relay's bound. It sits above the backend's 25 s MCP call budget and its
 * 30 s `WriteTimeout` (`api/server.go:27`), so the backend answers or fails first (invariant 5).
 */
export const PASS_THROUGH_TIMEOUT_MS = 35_000;

/** The upstream headers `backendPassThrough` hands back (D2). Never `set-cookie`: a bearer surface plants no session. */
const PASSED_BACK = ["content-type", "www-authenticate"] as const;

/**
 * `backendFetch`'s sibling for the MCP relay (`L1-M6-W14` D1): one bounded request whose status
 * and bytes come back untouched whatever the media type, so the disabled endpoint's text 404 and
 * the SDK's text 400/413/415 reach the client as sent. There is no JSON check and no cookie
 * parameter: the caller builds the outbound headers (D3). `Content-Type` and `WWW-Authenticate`
 * are copied, `Cache-Control: no-store` is always set, and nothing else is. A connect failure,
 * abort or timeout answers the same 502 as `backendFetch`.
 */
export async function backendPassThrough(
  path: string,
  init: { method: "POST"; headers: Headers; body: Uint8Array<ArrayBuffer> },
): Promise<Response> {
  let upstream: Response;
  let bytes: ArrayBuffer;
  try {
    upstream = await fetch(`${backendOrigin()}${path}`, {
      ...init,
      cache: "no-store",
      redirect: "manual",
      signal: AbortSignal.timeout(PASS_THROUGH_TIMEOUT_MS),
    });
    bytes = await upstream.arrayBuffer();
  } catch {
    return badGateway();
  }

  const out = new Headers({ "cache-control": "no-store" });
  for (const name of PASSED_BACK) {
    const value = upstream.headers.get(name);
    if (value !== null) {
      out.set(name, value);
    }
  }
  // An empty body goes back as `null`: a null-body status (204, 304) rejects even a zero-length buffer.
  return new Response(bytes.byteLength === 0 ? null : bytes, { status: upstream.status, headers: out });
}

/** The upstream headers `backendStream` hands back (`L1-M9-W17` D3). Never `set-cookie`: the backend sets cookies only at login and logout. */
const STREAMED_BACK = ["content-type", "content-disposition"] as const;

/** Statuses whose `Response` must carry no body: the constructor rejects even an empty stream for them. */
const NULL_BODY_STATUSES: readonly number[] = [204, 205, 304];

/**
 * The export relay's client (`L1-M9-W17` D3): one request bounded by `EXPORT_TIMEOUT_MS` over the
 * whole transfer, resolved as soon as the upstream headers arrive. The body is `upstream.body`
 * itself, never buffered and never checked for JSON, so a 15-minute download streams through and
 * the backend's pre-header JSON error passes as sent. `Content-Type` and `Content-Disposition` are
 * copied and `no-store` is always set; nothing else is, and nothing is logged.
 *
 * A failure **before** the headers answers `backendFetch`'s 502. A failure **after** them — the
 * backend's aborted transfer, or the bound firing — errors the body stream, which Next turns into a
 * destroyed socket: the browser sees an incomplete download, never a file that looks whole. So the
 * body is never wrapped in a stream that could swallow that error.
 */
export async function backendStream(path: string, method: "GET" | "HEAD", cookie: string | null): Promise<Response> {
  const headers = new Headers();
  if (cookie !== null && cookie !== "") {
    headers.set("cookie", cookie);
  }

  let upstream: Response;
  try {
    upstream = await fetch(`${backendOrigin()}${path}`, {
      method,
      headers,
      cache: "no-store",
      redirect: "manual",
      signal: AbortSignal.timeout(EXPORT_TIMEOUT_MS),
    });
  } catch {
    return badGateway();
  }

  const out = new Headers({ "cache-control": "no-store" });
  for (const name of STREAMED_BACK) {
    const value = upstream.headers.get(name);
    if (value !== null) {
      out.set(name, value);
    }
  }
  const body = NULL_BODY_STATUSES.includes(upstream.status) ? null : upstream.body;
  return new Response(body, { status: upstream.status, headers: out });
}

/**
 * The relays' allow-list (`L1-M9-W17` D13): for each key in `keys`, in that order, the **first**
 * incoming value, re-encoded with `URLSearchParams`, so a smuggled `&chain=` stays inside its one
 * value and the relay is never open (invariant 2). A present-but-empty value is forwarded for the
 * backend to refuse precisely; every other key is dropped. Answers `""` or `"?k=v&…"`.
 */
export function forwardedQuery(url: string, keys: readonly string[]): string {
  const incoming = new URL(url).searchParams;
  const out = new URLSearchParams();
  for (const key of keys) {
    const value = incoming.get(key);
    if (value !== null) {
      out.append(key, value);
    }
  }
  const query = out.toString();
  return query === "" ? "" : `?${query}`;
}
