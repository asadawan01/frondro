import { afterEach, describe, expect, it, vi } from "vitest";

import { DELETE, GET } from "./route";

type Call = [string, RequestInit];

const UPSTREAM = "http://127.0.0.1:8080/api/v1/admin/hosts";
const ID = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const COOKIE = "obs_session=header.payload.sig";
const BROWSER = { host: "app.local", origin: "http://app.local", cookie: COOKIE };
const ACTIVE = '{"version":1,"state":"active"}';

afterEach(() => {
  vi.unstubAllGlobals();
});

function stubFetch(status: number, reply: string): Call[] {
  const calls: Call[] = [];
  vi.stubGlobal(
    "fetch",
    vi.fn(async (url: string, init: RequestInit) => {
      calls.push([url, init]);
      return new Response(reply, { status, headers: { "content-type": "application/json" } });
    }),
  );
  return calls;
}

const params = (hostId: string, containerId: string) => ({ params: Promise.resolve({ hostId, containerId }) });

describe("the admin history-delete relay", () => {
  // W1 (L1-M9-B28 AC4; D2, D15, D-141) — DELETE is refused cross-origin with the backend's 403 and
  // nothing upstream; same-origin it goes up with the cookie and no body, and the 202 passes
  // through; GET forwards no query; both ids are one encoded path segment each.
  it("W1 — DELETE refuses cross-origin, relays same-origin; GET drops the query; ids encoded", async () => {
    for (const headers of [
      { ...BROWSER, "sec-fetch-site": "cross-site" },
      { ...BROWSER, origin: "http://evil.example" },
    ]) {
      const calls = stubFetch(202, ACTIVE);
      const response = await DELETE(new Request(`http://0.0.0.0:3000/api/admin/hosts/host_01/containers/${ID}/logs`, { method: "DELETE", headers }),
        params("host_01", ID));
      expect(response.status).toBe(403);
      expect(await response.text()).toBe('{"version":1,"error":"forbidden"}');
      expect(calls).toHaveLength(0);
    }

    const rows: { name: string; method: "GET" | "DELETE"; host: string; url: string; status: number; reply: string }[] = [
      { name: "delete", method: "DELETE", host: "host_01", url: `${UPSTREAM}/host_01/containers/${ID}/logs`, status: 202, reply: ACTIVE },
      { name: "status", method: "GET", host: "host_01", url: `${UPSTREAM}/host_01/containers/${ID}/logs`, status: 200, reply: '{"version":1,"state":"none"}' },
      { name: "slash in the host id", method: "DELETE", host: "a/b", url: `${UPSTREAM}/a%2Fb/containers/${ID}/logs`, status: 400, reply: '{"version":1,"error":"invalid_host_id"}' },
    ];
    for (const row of rows) {
      const calls = stubFetch(row.status, row.reply);
      const request = new Request(`http://0.0.0.0:3000/api/admin/hosts/${encodeURIComponent(row.host)}/containers/${ID}/logs?x=1`, {
        method: row.method,
        headers: BROWSER,
      });
      const response = await (row.method === "GET" ? GET : DELETE)(request, params(row.host, ID));

      expect(calls, row.name).toHaveLength(1);
      const [url, init] = calls[0] as Call;
      expect(url, row.name).toBe(row.url);
      expect(init.method ?? "GET", row.name).toBe(row.method);
      expect(init.body, row.name).toBeUndefined();
      expect(new Headers(init.headers).get("cookie"), row.name).toBe(COOKIE);
      expect(response.status, row.name).toBe(row.status);
      expect(await response.text(), row.name).toBe(row.reply);
      expect(response.headers.get("cache-control"), row.name).toBe("no-store");
    }
  });
});
