import { afterEach, describe, expect, it, vi } from "vitest";

import { cancelHost, createHost, editHost, finishRotation, issueHostToken, listAdminHosts, mayHaveChanged, removeHost, type HostFailure, type HostOutcome } from "./adminHosts";

const SECRET = `obs_enroll_${"A".repeat(43)}`;
const PIN = `sha256//${"B".repeat(43)}=`;
const EXPIRES = "2026-12-25T11:00:00Z";
// The keys of the Go views (`apps/backend/internal/api/adminhosts.go:92-129`), all of them.
const TOKEN = { kind: "enroll", issuedAt: "2026-12-25T10:00:00Z", expiresAt: EXPIRES, expired: false };
const PENDING = { hostId: "host_new", name: "New", description: "", state: "pending", holdsOwnKey: false, protected: "", identityIssuedAt: null, token: TOKEN, actions: ["edit", "new_token", "cancel_token", "cancel"], cliHint: "", rotation: null };
const ACTIVE = { hostId: "Host_01", name: "Central", description: "d", state: "active", holdsOwnKey: true, protected: "central_agent", identityIssuedAt: "2026-12-01T00:00:00Z", token: null, actions: ["edit"], cliHint: "", rotation: null };
const ENROLLMENT = { url: "https://192.0.2.10:8443", pin: PIN, problem: "" };
const LIST = { version: 1, hosts: [ACTIVE, PENDING], tokenTtlSeconds: 3600, enrollment: ENROLLMENT };
const CREATED = { version: 1, host: PENDING, kind: "enroll", secret: SECRET, expiresAt: EXPIRES };
const ISSUED = { version: 1, hostId: "host_new", kind: "rotate", secret: SECRET, expiresAt: EXPIRES };

const json = (status: number, body: unknown): Response => new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });
const serve = (reply: () => Response | Promise<Response>): void => void vi.stubGlobal("fetch", vi.fn(async () => reply()));
const create = (): Promise<HostOutcome<unknown>> => createHost({ hostId: "host_new", name: "New", description: "" });
const issue = (): Promise<HostOutcome<unknown>> => issueHostToken("host_new");

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

describe("the admin host client (L2-M5-W23)", () => {
  // W23-A1 (AC4; D22, D23) — every failure is an outcome that keeps the backend's `message` and
  // `changed`, and says whether the change may have been made all the same.
  it("W23-A1 — a failure keeps status, code, message and changed, and knows when the change may have been made", async () => {
    const never = (): Promise<Response> => Promise.reject(new DOMException("aborted", "AbortError"));
    const rows: [why: string, reply: () => Response | Promise<Response>, status: number, code: string, message: string | null, changed: boolean | null, may: boolean][] = [
      ["four fields", () => json(409, { version: 1, error: "exists", message: "Taken.", changed: false }), 409, "exists", "Taken.", false, false],
      ["changed", () => json(503, { version: 1, error: "not_applied", message: "Not pushed.", changed: true }), 503, "not_applied", "Not pushed.", true, true],
      ["outcome unknown", () => json(503, { version: 1, error: "outcome_unknown", message: "Late.", changed: false }), 503, "outcome_unknown", "Late.", false, true],
      ["two fields", () => json(403, { version: 1, error: "forbidden" }), 403, "forbidden", null, null, false],
      ["the relay's 502", () => json(502, { version: 1, error: "bad_gateway" }), 502, "bad_gateway", null, null, true],
      ["the relay's empty 413", () => new Response(null, { status: 413 }), 413, "unknown", null, null, false],
      ["no answer", () => Promise.reject(new TypeError("fetch failed")), 0, "unavailable", null, null, true],
      ["an unreadable 2xx", () => new Response("<html>", { status: 201 }), 201, "bad_body", null, null, true],
    ];
    for (const [why, reply, status, code, message, changed, may] of rows) {
      serve(reply);
      const failure = await create();
      expect(failure, why).toEqual({ ok: false, status, code, message, changed });
      expect(mayHaveChanged(failure as HostFailure), why).toBe(may);
    }

    // The deadlines lie above the relays' 25 s and 65 s, and their end is a `timeout`.
    const timeout = vi.spyOn(AbortSignal, "timeout").mockReturnValue(AbortSignal.abort());
    serve(never);
    expect([await listAdminHosts(), await cancelHost("host_new")]).toEqual(Array(2).fill({ ok: false, status: 0, code: "timeout", message: null, changed: null }));
    expect(timeout.mock.calls).toEqual([[30_000], [70_000]]);
  });

  // W23-A2 (AC6; D26, invariant 7) — a full list in the backend's own keys narrows, whole or not at
  // all. What goes into a root shell matches a closed pattern, or no command is made of it.
  it("W23-A2 — the backend's list narrows; a value unfit for a shell, an unknown state or another host's id is bad_body", async () => {
    const value = { hosts: LIST.hosts, tokenTtlSeconds: LIST.tokenTtlSeconds, enrollment: LIST.enrollment };
    serve(() => json(200, LIST));
    expect(await listAdminHosts()).toEqual({ ok: true, value });
    serve(() => json(200, { ...LIST, hosts: [{ ...PENDING, actions: ["edit", "fly", "cancel"] }] }));
    expect(await listAdminHosts(), "an unknown action is only left out").toMatchObject({ ok: true, value: { hosts: [{ actions: ["edit", "cancel"] }] } });
    serve(() => json(201, CREATED));
    expect(await create()).toEqual({ ok: true, value: { host: PENDING, issued: { hostId: "host_new", kind: "enroll", secret: SECRET, expiresAt: EXPIRES } } });
    serve(() => json(201, ISSUED));
    expect(await issue(), "the kind is passed on").toMatchObject({ ok: true, value: { kind: "rotate" } });

    const bad: [why: string, run: () => Promise<HostOutcome<unknown>>, status: number, body: unknown][] = [
      ["an unknown state", listAdminHosts, 200, { ...LIST, hosts: [ACTIVE, { ...PENDING, state: "asleep" }] }],
      ["an id with a slash", listAdminHosts, 200, { ...LIST, hosts: [{ ...PENDING, hostId: "a/b" }] }],
      ["created for another host", create, 201, { ...CREATED, host: { ...PENDING, hostId: "host_other" } }],
      ["created with a rotate token", create, 201, { ...CREATED, kind: "rotate" }],
      ["a token for another host", issue, 201, { ...ISSUED, hostId: "host_other" }],
      ["edited another host", () => editHost("host_new", { name: "New", description: "" }), 200, { version: 1, host: ACTIVE }],
    ];
    for (const evil of ["'", '"', " ", "$(id)", "\n", ";id", "`id`"]) {
      bad.push(
        [`url with ${JSON.stringify(evil)}`, listAdminHosts, 200, { ...LIST, enrollment: { ...ENROLLMENT, url: ENROLLMENT.url + evil } }],
        [`pin with ${JSON.stringify(evil)}`, listAdminHosts, 200, { ...LIST, enrollment: { ...ENROLLMENT, pin: PIN + evil } }],
        [`secret with ${JSON.stringify(evil)}`, create, 201, { ...CREATED, secret: SECRET + evil }],
        [`new secret with ${JSON.stringify(evil)}`, issue, 201, { ...ISSUED, secret: SECRET + evil }],
      );
    }
    for (const [why, run, status, body] of bad) {
      serve(() => json(status, body));
      expect(await run(), why).toEqual({ ok: false, status, code: "bad_body", message: null, changed: null });
    }
  });

  // W24-A1 (L2-M5-W24, AC1; §6.2) — Finish, Remove and a restarted rotation send exactly what the
  // backend reads, and an answer that is not whole, or is another host's, is `bad_body`.
  it("W24-A1 — finish, remove and a restart send the right method, path and body, and narrow their answers strictly", async () => {
    const waiting = { ...ACTIVE, hostId: "host_new", protected: "", state: "rotation_waiting", actions: ["edit", "finish", "remove"], rotation: { restartedAt: EXPIRES, previousRevoked: false } };
    const finished = { version: 1, host: { ...waiting, state: "active", rotation: null }, retiredFile: "creds/agent-host_new.creds" };
    const sent = async (reply: unknown, run: () => Promise<HostOutcome<unknown>>): Promise<[HostOutcome<unknown>, unknown[]]> => {
      serve(() => json(200, reply));
      const outcome = await run();
      const [url, init] = vi.mocked(fetch).mock.lastCall as [string, RequestInit];
      return [outcome, [init.method, url, init.body, init.headers]];
    };
    const finish = (): Promise<HostOutcome<unknown>> => finishRotation("host_new");
    const remove = (): Promise<HostOutcome<unknown>> => removeHost("host_new");

    expect(await sent(finished, finish)).toEqual([{ ok: true, value: { host: finished.host, retiredFile: finished.retiredFile } }, ["POST", "/api/admin/hosts/host_new/finish", undefined, undefined]]);
    expect(await sent({ version: 1, retiredFile: "" }, remove)).toEqual([{ ok: true, value: { retiredFile: "" } }, ["DELETE", "/api/admin/hosts/host_new", undefined, undefined]]);
    expect(await sent(ISSUED, () => issueHostToken("host_new", true))).toMatchObject([{ ok: true }, ["POST", "/api/admin/hosts/host_new/token", '{"restartRotation":true}', { "Content-Type": "application/json" }]]);
    expect((await sent({ ...LIST, hosts: [waiting] }, listAdminHosts))[0]).toMatchObject({ ok: true, value: { hosts: [waiting] } });

    const without: Record<string, unknown> = { ...waiting };
    delete without.rotation;
    const bad: [why: string, run: () => Promise<HostOutcome<unknown>>, body: unknown][] = [
      ["finished another host", finish, { ...finished, host: { ...finished.host, hostId: "host_other" } }],
      ["finish without retiredFile", finish, { version: 1, host: finished.host }],
      ["a retiredFile that is no string", remove, { version: 1, retiredFile: null }],
      ["no rotation key", listAdminHosts, { ...LIST, hosts: [without] }],
      ["a restart that is no time", listAdminHosts, { ...LIST, hosts: [{ ...waiting, rotation: { restartedAt: "soon", previousRevoked: false } }] }],
      ["previousRevoked missing", listAdminHosts, { ...LIST, hosts: [{ ...waiting, rotation: { restartedAt: null } }] }],
    ];
    for (const [why, run, body] of bad) expect((await sent(body, run))[0], why).toMatchObject({ ok: false, code: "bad_body" });
  });
});
