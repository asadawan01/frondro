import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { createServer, type Http2Server, type ServerHttp2Session } from "node:http2";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { connectNodeAdapter } from "@connectrpc/connect-node";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";

import { InvestigatorService, ProviderState } from "@/gen/observability/sre/v1/investigator_pb";

import { GET as provider } from "../../../app/api/sre/provider/route";

// T13 (L2-M3-W04 AC4) — the router transport in routes.test.ts bypasses connect-node, so this drives
// the real gRPC transport against an in-process HTTP/2 server on 127.0.0.1 that speaks gRPC only.
const SECRET = "w04-test-secret-".padEnd(40, "x");
const seen: { contentType: string | null; authorization: string | null }[] = [];
const sessions = new Set<ServerHttp2Session>();
let server: Http2Server;
let dir: string;

function listen(s: Http2Server): Promise<number> {
  return new Promise((resolve) => s.listen(0, "127.0.0.1", () => resolve((s.address() as AddressInfo).port)));
}

beforeAll(() => {
  dir = mkdtempSync(join(tmpdir(), "w04-t13-"));
  server = createServer(
    connectNodeAdapter({
      grpc: true,
      grpcWeb: false,
      connect: false,
      routes: (router) =>
        router.service(InvestigatorService, {
          getProviderStatus(_req, ctx) {
            seen.push({ contentType: ctx.requestHeader.get("content-type"), authorization: ctx.requestHeader.get("authorization") });
            return { status: { state: ProviderState.READY } };
          },
        }),
    }),
  );
  server.on("session", (session) => sessions.add(session));
});

afterEach(() => {
  vi.unstubAllGlobals();
  vi.unstubAllEnvs();
});

afterAll(async () => {
  for (const session of sessions) session.destroy(); // the client keeps its HTTP/2 session open
  await new Promise<void>((resolve) => server.close(() => resolve()));
  rmSync(dir, { recursive: true, force: true });
});

describe("the SRE agent transport (L2-M3-W04)", () => {
  it("T13 — a route reaches a real gRPC server over connect-node with the secret, and a closed port is 503", async () => {
    const port = await listen(server);
    const secretFile = join(dir, "secret");
    writeFileSync(secretFile, `${SECRET}\n`);
    vi.stubEnv("SRE_AGENT_SHARED_SECRET_FILE", secretFile);
    vi.stubGlobal("fetch", vi.fn(async () => new Response('{"version":1,"user":{"username":"u","role":"viewer"}}', { status: 200 })));
    const call = () => provider(new Request("http://localhost:3000/api/sre/provider", { headers: { cookie: "obs_session=header.payload.sig" } }));

    vi.stubEnv("SRE_AGENT_ADDR", `127.0.0.1:${port}`);
    const ok = await call();
    expect(ok.status).toBe(200);
    expect(await ok.json()).toEqual({ version: 1, status: { state: "PROVIDER_STATE_READY" } });
    expect(seen).toHaveLength(1);
    expect(seen[0]?.contentType).toMatch(/^application\/grpc/);
    expect(seen[0]?.authorization).toBe(`Bearer ${SECRET}`);

    const closed = createServer();
    const closedPort = await listen(closed);
    await new Promise<void>((resolve) => closed.close(() => resolve()));
    vi.stubEnv("SRE_AGENT_ADDR", `127.0.0.1:${closedPort}`);
    const down = await call();
    expect(down.status).toBe(503);
    expect(await down.json()).toEqual({ version: 1, error: "sre_unavailable" });
  });
});
