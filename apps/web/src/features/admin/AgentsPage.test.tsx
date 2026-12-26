import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { inspect } from "node:util";

import { act, fireEvent, render, within, type RenderResult } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const router = vi.hoisted(() => ({ push: vi.fn(), replace: vi.fn(), refresh: vi.fn() }));
vi.mock("next/navigation", () => ({ usePathname: () => "/admin/hosts", useRouter: () => router }));

import type { AdminHost, AdminHostAction, AdminHostList, EnrollmentProblem, Host } from "@/lib/api/types";
import { fakeClientFactory } from "@/lib/centrifuge/fake";
import { FleetProvider } from "@/lib/fleet/FleetProvider";
import { makeHost } from "@/lib/fleet/fixtures";
import { SessionProvider } from "@/lib/session";
import type { Role } from "@/types/api";
import { Toasts } from "@/ui/feedback";

import { AgentsPage } from "./AgentsPage";
import { PLAIN_HTTP_TEXT } from "./hostRows";
import { WAIT_INTERVAL_MS, WAIT_MAX_READS } from "./useFirstHeartbeat";

const NOW = Date.parse("2026-12-25T10:00:00Z");
const at = (seconds: number): string => new Date(NOW + seconds * 1000).toISOString();
const EXPIRES = at(3600);
const SECRET = `obs_enroll_${"A".repeat(43)}`;
const PIN = `sha256//${"B".repeat(43)}=`;
const CENTRAL_URL = "https://192.0.2.10:8443";
const CENTRAL_VERSION = "v0.2.0";
const LIST = "GET /api/admin/hosts";
const CREATE = "POST /api/admin/hosts";
const FLEET = "GET /api/hosts";

const TOKEN: AdminHost["token"] = { kind: "enroll", issuedAt: at(0), expiresAt: EXPIRES, expired: false };
const PENDING_ACTIONS: AdminHostAction[] = ["edit", "new_token", "cancel_token", "cancel"];
const ACTIVE_ACTIONS: AdminHostAction[] = ["edit", "new_token", "remove"];
const admin = (hostId: string, over: Partial<AdminHost> = {}): AdminHost => ({
  hostId, name: `Host ${hostId}`, description: "", state: "active", holdsOwnKey: true, protected: "", identityIssuedAt: at(-3600), token: null, actions: ACTIVE_ACTIONS, cliHint: "", rotation: null, ...over,
});
const ROTATION_ACTIONS: AdminHostAction[] = ["edit", "restart_rotation", "finish", "remove"];
const waitingHost = (hostId: string, rotation: Partial<NonNullable<AdminHost["rotation"]>> = {}, over: Partial<AdminHost> = {}): AdminHost =>
  admin(hostId, { state: "rotation_waiting", actions: ROTATION_ACTIONS, rotation: { restartedAt: null, previousRevoked: false, ...rotation }, ...over });
const pendingHost = (hostId = "host_new", over: Partial<AdminHost> = {}): AdminHost =>
  admin(hostId, { state: "pending", holdsOwnKey: false, identityIssuedAt: null, token: TOKEN, actions: PENDING_ACTIONS, ...over });
const listOf = (hosts: AdminHost[], problem: EnrollmentProblem = ""): AdminHostList & { version: number } => ({ version: 1, hosts, tokenTtlSeconds: 3600, enrollment: { url: CENTRAL_URL, pin: PIN, problem } });

type Call = { key: string; body: unknown };
type Reply = (call: Call) => Response | Promise<Response>;
const json = (status: number, body: unknown): Response => new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });
const refusal = (status: number, error: string, message?: string): Response => json(status, { version: 1, error, ...(message === undefined ? {} : { message, changed: false }) });
/** A change that was made in part: the issuer's own words, which end without a full stop. */
const NOT_APPLIED = "the revocation is saved, but the NATS server did not take it. Run make down, then make up, then repeat this. Every host stays connected until then";
const partly = (): Response => json(503, { version: 1, error: "not_applied", message: NOT_APPLIED, changed: true });
const created: Reply = (call) => {
  const { hostId, name } = call.body as { hostId: string; name: string };
  return json(201, { version: 1, host: pendingHost(hostId, { name }), kind: "enroll", secret: SECRET, expiresAt: EXPIRES });
};
const never: Reply = () => new Promise<Response>(() => undefined);

/** Records every request; a request without a route stays open. */
function serve(routes: Record<string, Reply>): { calls: Call[]; count: (key: string) => number } {
  const calls: Call[] = [];
  vi.stubGlobal(
    "fetch",
    vi.fn(async (url: string, init: RequestInit = {}) => {
      const call = { key: `${init.method ?? "GET"} ${url}`, body: typeof init.body === "string" ? (JSON.parse(init.body) as unknown) : undefined };
      calls.push(call);
      return (routes[call.key] ?? never)(call);
    }),
  );
  return { calls, count: (key) => calls.filter((call) => call.key === key).length };
}

/** Lets promises settle, and time pass. */
const tick = (ms = 0): Promise<void> => act(async () => void (await vi.advanceTimersByTimeAsync(ms)));

async function mount(fleet: Host[] = [], role: Role = "admin"): Promise<RenderResult> {
  const { createClient } = fakeClientFactory();
  const view = render(
    <SessionProvider initialMe={{ username: "u", displayName: "u", email: "", role, centralVersion: CENTRAL_VERSION }}>
      <FleetProvider hosts={fleet} centrifugoUrl="ws://127.0.0.1:8000/connection/websocket" createClient={createClient}>
        <AgentsPage />
        <Toasts />
      </FleetProvider>
    </SessionProvider>,
  );
  await tick();
  return view;
}

/** Runs one case per row, each on a fresh page. */
async function each<T extends readonly unknown[]>(rows: readonly T[], run: (...row: T) => Promise<RenderResult>): Promise<void> {
  for (const row of rows) {
    router.refresh.mockReset();
    try {
      (await run(...row)).unmount();
    } catch (error) {
      if (error instanceof Error) error.message = `${String(row[0])}: ${error.message}`;
      throw error;
    }
  }
}

const click = async (scope: HTMLElement, name: string): Promise<void> => {
  fireEvent.click(within(scope).getByRole("button", { name }));
  await tick();
};
const type = (scope: HTMLElement, label: string, value: string): void => void fireEvent.change(within(scope).getByLabelText(new RegExp(`^${label}`)), { target: { value } });
const dialog = (name = "Add Host"): HTMLElement => within(document.body).getByRole("dialog", { name });
const buttons = (scope: HTMLElement): string[] => within(scope).queryAllByRole("button").map((b) => b.getAttribute("aria-label") ?? b.textContent ?? "");
const block = (scope: HTMLElement): string | null | undefined => scope.querySelector(".codeblock code")?.textContent;
const html = (): string => document.documentElement.outerHTML;
const row = (view: RenderResult, hostId: string): HTMLElement => {
  const found = view.getAllByTestId("host-row").find((r) => r.querySelector(".inline-id")?.textContent === hostId);
  if (found === undefined) throw new Error(`no row ${hostId}`);
  return found;
};
const select = async (view: RenderResult, hostId: string): Promise<HTMLElement> => {
  fireEvent.click(row(view, hostId));
  await tick();
  return view.getByRole("region", { name: /details$/ });
};
const addButton = (view: RenderResult): HTMLButtonElement => view.getByRole("button", { name: "Add Host" }) as HTMLButtonElement;

/** Add Host up to the command, or on to the wait. */
async function addHost(view: RenderResult, to: "command" | "wait", name = "Web"): Promise<HTMLElement> {
  fireEvent.click(addButton(view));
  type(dialog(), "Name", name);
  await click(dialog(), "Add Host and Show Command");
  if (to === "wait") await click(dialog(), "Continue");
  return dialog();
}

/** D-415's file, read and filled here, so the page is held to the file and not to the web's mirror. */
function fileCommand(hostId: string, limit: string, secret = SECRET, use = "enroll"): string {
  const file = join(dirname(fileURLToPath(import.meta.url)), "..", "..", "..", "..", "backend", "internal", "install", "command.txt");
  const fill: [string, string][] = [["<token>", secret], ["<pin>", PIN], ["<url>", CENTRAL_URL], ["<host_id>", hostId], ["<limit>", limit]];
  const lines = readFileSync(file, "utf8").replace(/\r/g, "").split("\n").filter((l) => l.startsWith(`${use}: `)).map((l) => l.slice(`${use}: `.length));
  return fill.reduce((text, [placeholder, value]) => text.split(placeholder).join(value), lines.join("\n"));
}

type Dom = { reconfigure: (options: { url: string }) => void };
const openAt = (url: string): void => (globalThis as unknown as { jsdom: Dom }).jsdom.reconfigure({ url });
const HOME = window.location.href;

beforeEach(() => {
  vi.useFakeTimers({ now: NOW });
});
afterEach(() => {
  openAt(HOME);
  vi.useRealTimers();
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
  Reflect.deleteProperty(navigator, "clipboard");
  for (const spy of Object.values(router)) spy.mockReset();
});

describe("Add Host (L2-M5-W23)", () => {
  // W23-P1 (AC1; D3, D5, D20, invariant 7) — the sheet shows exactly one command block, equal to the
  // pinned file's lines filled in, and the log history is 30 days unless the admin says otherwise.
  it("W23-P1 — one command block, equal to command.txt; the log history is 30 days by default", () =>
    each<[string, string | undefined, string]>([
      ["the default", undefined, "720h"],
      ["everything", "Everything", "0"],
    ], async (_why, choice, limit) => {
      const { calls } = serve({ [LIST]: () => json(200, listOf([])), [CREATE]: created });
      const view = await mount();
      fireEvent.click(addButton(view));
      const sheet = dialog();
      expect(within(sheet).getAllByRole<HTMLInputElement>("textbox").map((input) => input.value)).toEqual(["", "", ""]);
      expect(within(sheet).getByRole("radio", { checked: true }).textContent).toBe("Last 30 days");
      if (choice !== undefined) fireEvent.click(within(sheet).getByRole("radio", { name: choice }));
      type(sheet, "Name", "Web server 1");
      expect(sheet.querySelectorAll(".codeblock"), "no block before the command step").toHaveLength(0);
      await click(sheet, "Add Host and Show Command");

      expect(calls.find((c) => c.key === CREATE)?.body, "the limit is never sent").toEqual({ hostId: "host_web_server_1", name: "Web server 1", description: "" });
      expect(sheet.querySelectorAll(".codeblock")).toHaveLength(1);
      expect(block(sheet)).toBe(fileCommand("host_web_server_1", limit));
      const fold = sheet.querySelector("details") as HTMLDetailsElement;
      expect([fold.open, fold.querySelectorAll(".codeblock, pre, button").length, fold.querySelectorAll("li").length]).toEqual([false, 0, 5]);
      await click(sheet, "Continue");
      expect(sheet.querySelectorAll(".codeblock"), "no block in the wait").toHaveLength(0);
      return view;
    }));

  // W23-P2 (AC1; D18, D19, invariants 12 and 13) — the token is on screen once, in the block. After
  // Close it is nowhere, and nothing stored, logged or announced it on the way.
  it("W23-P2 — after Close the token cannot be shown again, and nothing stored, logged or toasted it", async () => {
    const carries = (calls: unknown[][]): boolean => inspect(calls, { depth: 8, maxStringLength: null }).includes(SECRET);
    const spies = [...(["log", "info", "warn", "error", "debug"] as const).map((m) => vi.spyOn(console, m)), vi.spyOn(Storage.prototype, "setItem"), vi.spyOn(history, "pushState"), vi.spyOn(history, "replaceState")];
    Object.defineProperty(navigator, "clipboard", { configurable: true, value: { writeText: () => Promise.resolve() } });
    serve({ [LIST]: () => json(200, listOf([pendingHost("host_web")])), [CREATE]: created });
    const view = await mount();
    const sheet = await addHost(view, "command");
    const occurrences = (): number => html().split(SECRET).length - 1;
    expect(occurrences(), "in the block alone: no title, label or second copy").toBe(1);

    fireEvent.keyDown(window, { key: "Escape" });
    fireEvent.mouseDown(document.querySelector(".scrim") as Element);
    expect(block(sheet), "Escape and the scrim do nothing").toContain(SECRET);
    await click(sheet, "Copy the command");
    expect(document.querySelector(".toasts")?.textContent).toBe("Copied");
    // No control leads back to the details, from either step.
    expect(buttons(sheet)).toEqual(["Copy the command", "Close", "Continue"]);
    await click(sheet, "Continue");
    expect([buttons(sheet), occurrences()]).toEqual([["Show the Command", "Close"], 0]);
    await click(sheet, "Show the Command");
    expect(block(sheet), "the open sheet can show it again").toContain(SECRET);

    await click(sheet, "Close");
    expect(view.queryByRole("dialog")).toBeNull();
    expect(html()).not.toContain(SECRET);
    fireEvent.click(addButton(view));
    expect(within(dialog()).getAllByRole<HTMLInputElement>("textbox").map((input) => input.value), "a new sheet starts empty").toEqual(["", "", ""]);
    expect(html()).not.toContain(SECRET);
    expect(window.location.href).not.toContain(SECRET);
    expect(JSON.stringify([{ ...localStorage }, { ...sessionStorage }])).not.toContain(SECRET);
    for (const spy of spies) expect(carries(spy.mock.calls as unknown[][])).toBe(false);
  });

  // W23-P3 (AC4; D22, D23, D31) — a refusal keeps the form and shows the issuer's words; an answer
  // that leaves the outcome open says so and reloads the list once; a 403 leaves one line.
  it("W23-P3 — a refusal keeps the form, an open outcome reloads the list once, a 403 leaves one line", () =>
    each<[string, Response, string, boolean, number]>([
      ["exists", refusal(409, "exists", "host_web is taken."), "host_web is taken.", true, 1],
      ["outcome_unknown", refusal(503, "outcome_unknown", "No answer in time."), "No answer in time. The change may have been made. The list was loaded again: check it before you repeat this. If the host is listed, use New token on it.", true, 2],
      ["the relay's 502", refusal(502, "bad_gateway"), "The server did not answer. The change may have been made. The list was loaded again: check it before you repeat this. If the host is listed, use New token on it.", true, 2],
      ["forbidden", refusal(403, "forbidden"), "Only an administrator can manage hosts.", false, 1],
    ], async (_why, reply, text, formStays, lists) => {
      const { count } = serve({ [LIST]: () => json(200, listOf([])), [CREATE]: () => reply });
      const view = await mount();
      fireEvent.click(addButton(view));
      type(dialog(), "Name", "Web");
      await click(dialog(), "Add Host and Show Command");
      expect(view.getByRole("alert").textContent).toBe(text);
      expect([view.queryByRole("dialog") !== null, view.queryByLabelText(/^Name/) !== null, view.queryByRole("button", { name: "Add Host" }) !== null]).toEqual([formStays, formStays, formStays]);
      expect([count(LIST), count(CREATE)], "the list is reloaded only for an open outcome; the change is never repeated").toEqual([lists, 1]);
      return view;
    }));
});

describe("the wait for the first heartbeat (L2-M5-W23)", () => {
  // W23-W1 (AC2; D9, D11–D13) — the title follows the host by itself. The layout is refreshed for
  // each new moment, once when both come together, and the page's own list is reloaded once.
  const web = (over: Partial<Host>): Host => makeHost("host_web", { name: "Web", lastSeenAt: at(10), ...over });
  it("W23-W1 — the title goes from waiting to enrolled to online or reporting by itself, with each refresh made once", () =>
    each<[string, Host[][], string[], number, boolean]>([
      ["absent, unknown, online", [[], [web({ status: "unknown", lastSeenAt: null })], [web({})]], ["Waiting for the host…", "Enrolled, waiting for the first heartbeat…", "Web is online"], 2, true],
      ["straight to degraded", [[web({ status: "degraded", reasons: ["clock_skew"] })]], ["Web is reporting"], 1, true],
      ["a removed host's old heartbeat", [[web({ lastSeenAt: at(-1) })]], ["Enrolled, waiting for the first heartbeat…"], 1, false],
    ], async (_why, answers, titles, refreshes, ends) => {
      let reads = 0;
      let hosts: AdminHost[] = [];
      const { count } = serve({
        [LIST]: () => json(200, listOf(hosts)),
        [CREATE]: created,
        [FLEET]: () => json(200, { version: 1, hosts: answers[Math.min(reads++, answers.length - 1)] }),
      });
      const view = await mount();
      // From here on the list holds the host too. The fleet lacks it, which must not add a refresh while the sheet is open (D32).
      hosts = [admin("host_web", { name: "Web" })];
      const sheet = await addHost(view, "wait");
      const title = (): string | null | undefined => sheet.querySelector(".adm-wait h3")?.textContent;
      for (const [i, expected] of titles.entries()) {
        if (i > 0) await tick(WAIT_INTERVAL_MS);
        expect([title(), count(FLEET)]).toEqual([expected, i + 1]);
      }
      if (titles[0] === "Web is reporting") expect(sheet.querySelector(".adm-wait .badge")?.textContent).toBe("Degraded · clock skew");
      expect([router.refresh.mock.calls.length, count(LIST)]).toEqual([refreshes, 2]);

      const before = count(FLEET);
      await tick(4 * WAIT_INTERVAL_MS);
      expect(count(FLEET) - before, ends ? "no read after the end" : "it keeps waiting").toBe(ends ? 0 : 4);
      expect([router.refresh.mock.calls.length, count(LIST)], "each once").toEqual([refreshes, 2]);
      await click(sheet, ends ? "Done" : "Close");
      expect(count(LIST), "one reload on close").toBe(3);
      expect(view.getByRole("region", { name: "Web details" }), "and the host is selected").toBeTruthy();
      return view;
    }));

  // W23-W2 (AC2; D10, invariant 5) — the wait's bounds: only while its step shows, never two at a
  // time, not while hidden, and at most WAIT_MAX_READS before it asks.
  it("W23-W2 — reads only while the step shows, one at a time, never hidden, and stops after its limit", async () => {
    const open: ((response: Response) => void)[] = [];
    const answer = async (): Promise<void> => {
      open.shift()?.(json(200, { version: 1, hosts: [] }));
      await tick();
    };
    const routes: Record<string, Reply> = { [LIST]: () => json(200, listOf([])), [CREATE]: created, [FLEET]: () => new Promise((resolve) => open.push(resolve)) };
    const { count } = serve(routes);
    const view = await mount();
    const sheet = await addHost(view, "command");
    const reads = async (ms = 0): Promise<number> => (await tick(ms), count(FLEET));
    const far = 4 * WAIT_INTERVAL_MS;

    expect(await reads(far), "none before the third step").toBe(0);
    await click(sheet, "Continue");
    expect(await reads(far), "one at once, and no second while it is open").toBe(1);
    await click(sheet, "Show the Command");
    await click(sheet, "Continue");
    expect(await reads(far), "not even after leaving the step and coming back").toBe(1);
    await answer();
    expect(await reads(), "the new run starts when the old read ends").toBe(2);
    await answer();
    expect([await reads(WAIT_INTERVAL_MS - 1), await reads(1)], "then one interval after the last ended").toEqual([2, 3]);

    const hidden = vi.spyOn(document, "hidden", "get").mockReturnValue(true);
    await answer();
    expect(await reads(far), "none while hidden").toBe(3);
    hidden.mockReturnValue(false);
    fireEvent(document, new Event("visibilitychange"));
    expect(await reads(), "one at once on return").toBe(4);

    await answer();
    await click(sheet, "Show the Command");
    expect(await reads(far), "none beside the command").toBe(4);
    await click(sheet, "Continue");
    await answer();
    await click(sheet, "Close");
    expect(await reads(far), "none after Close").toBe(5);

    routes[FLEET] = () => json(200, { version: 1, hosts: [] });
    const again = await addHost(view, "wait");
    expect((await reads(2 * WAIT_MAX_READS * WAIT_INTERVAL_MS)) - 5, "one visible hour").toBe(WAIT_MAX_READS);
    expect(again.textContent).toContain("Stopped checking after an hour.");
    await click(again, "Check again");
    expect((await reads(WAIT_INTERVAL_MS)) - 5, "a new run").toBe(WAIT_MAX_READS + 2);
    view.unmount();
    expect((await reads(far)) - 5, "none after unmount").toBe(WAIT_MAX_READS + 2);
  });
});

describe("the host list (L2-M5-W23)", () => {
  // W23-L1 (AC3; D7, D15, D-400; L2-M5-W24 D7–D9) — every state has its word and its sentence, and
  // exactly the buttons the issuer's actions give it, with Rotate and Remove also where they are refused.
  const HINT = "Run: hostctl remove host_a";
  const all: AdminHostAction[] = ["edit", "new_token", "restart_rotation", "cancel_token", "cancel", "finish", "remove"];
  it("W23-L1 — every state has its word, its sentence and exactly its buttons", () =>
    each<[string, AdminHost, Partial<Host>, string[], string, string[]]>([
      ["pending", pendingHost("host_a"), {}, ["Pending"], "Waiting for the command to run on the host.", ["Edit", "New token", "Cancel"]],
      ["pending, token expired", pendingHost("host_a", { token: { ...(TOKEN as object), expired: true } as AdminHost["token"] }), {}, ["Pending", "Token expired"], "The host has no usable token.", ["Edit", "New token", "Cancel"]],
      ["pending, no token", pendingHost("host_a", { token: null }), {}, ["Pending", "No token"], "The host has no usable token.", ["Edit", "New token", "Cancel"]],
      ["active", admin("host_a"), {}, ["Online"], "", ["Edit", "Rotate", "Remove"]],
      ["active, never reported", admin("host_a"), { status: "unknown", lastSeenAt: null }, ["Unknown"], "use Rotate to get a new command", ["Edit", "Rotate", "Remove"]],
      ["active, with a rotate token", admin("host_a", { token: { ...(TOKEN as object), kind: "rotate" } as AdminHost["token"] }), {}, ["Online"], "", ["Edit", "New token", "Remove"]],
      ["rotation waiting", waitingHost("host_a"), {}, ["Online", "Rotation waiting for Finish"], "It is not offered yet", ["Edit", "New token", "Finish", "Remove"]],
      ["rotation by hostctl", waitingHost("host_a", {}, { holdsOwnKey: false, actions: ["edit", "finish", "remove"] }), {}, ["Online", "Rotation waiting for Finish"], "copy the new .creds file to the host first (runbook §4)", ["Edit", "Finish", "Remove"]],
      ["rotation interrupted", admin("host_a", { state: "rotation_interrupted", actions: ["edit", "restart_rotation", "remove"] }), {}, ["Online", "Rotation interrupted"], "The newer identity is revoked and the older one is valid. Use New token", ["Edit", "New token", "Remove"]],
      ["rotation interrupted, hostctl", admin("host_a", { state: "rotation_interrupted", actions: ["edit", "remove"] }), {}, ["Online", "Rotation interrupted"], "runbook §6", ["Edit", "Remove"]],
      ["removal interrupted", admin("host_a", { state: "removal_interrupted", actions: ["remove"] }), { status: "offline" }, ["Offline", "Removal interrupted"], "Remove it again to complete the removal.", ["Remove"]],
      ["needs the CLI", admin("host_a", { state: "needs_cli", actions: ["edit", "remove"], cliHint: HINT }), {}, ["Online", "Needs hostctl"], `This host needs a command on the central server: ${HINT}`, ["Edit", "Remove"]],
      ["the central agent", admin("host_a", { protected: "central_agent", actions: ["edit"] }), {}, ["Online"], "make up on the central server manages and upgrades this host.", ["Edit", "Rotate", "Remove"]],
      ["pending with every action", pendingHost("host_a", { actions: all }), {}, ["Pending"], "", ["Edit", "New token", "Cancel"]],
    ], async (_why, host, live, badges, note, shown) => {
      serve({ [LIST]: () => json(200, listOf([host])) });
      const view = await mount([makeHost("host_a", { agentVersion: CENTRAL_VERSION, ...live })]);
      const details = await select(view, "host_a");
      expect([...(row(view, "host_a").children[1] as HTMLElement).querySelectorAll(".badge")].map((badge) => badge.textContent)).toEqual(badges);
      expect(view.getByTestId("host-notes").textContent).toContain(note);
      if (host.state === "active" && note === "") expect(view.getByTestId("host-notes").textContent).toBe("");
      if (host.state === "needs_cli") expect(view.getByTestId("cli-hint").textContent).toBe(HINT);
      expect(buttons(details)).toEqual(shown);
      return view;
    }));

  // W23-L2 (AC3; D7, D32, D33, D-376) — names from the issuer, status, version and last seen from the
  // fleet. One upgrade panel, for the selected host only, and none for the central server's own agent.
  it("W23-L2 — joins the list with the fleet, mounts one upgrade panel, and refreshes once for a host the fleet lacks", async () => {
    let hosts = [admin("host_01", { protected: "central_agent", actions: ["edit"] }), admin("host_a", { name: "Alpha" }), admin("host_b"), pendingHost()];
    const { calls, count } = serve({ [LIST]: () => json(200, listOf(hosts)) });
    const view = await mount([makeHost("host_01", { agentVersion: "v0.1.0" }), makeHost("host_a", { name: "stale name", agentVersion: "v0.1.0", lastSeenAt: at(-120) }), makeHost("host_b", { status: "offline", agentVersion: CENTRAL_VERSION, lastSeenAt: null }), makeHost("host_gone")]);
    const cells = (hostId: string): (string | null)[] => [...row(view, hostId).children].map((cell) => cell.textContent);
    expect(view.getAllByTestId("host-row")).toHaveLength(4);
    expect(cells("host_a").slice(0, 2)).toEqual(["Alphahost_a", "Online"]);
    expect(cells("host_a")[3]).toBe("2 min ago");
    expect(row(view, "host_a").children[2]?.textContent).toContain("v0.1.0");
    expect(within(row(view, "host_a")).getByTestId("agent-version-badge").getAttribute("data-state")).toBe("differs");
    expect(cells("host_b").slice(1)).toEqual(["Offline", CENTRAL_VERSION, "never"]);
    expect(cells("host_new").slice(1)).toEqual(["Pending", "—", "—"]);
    expect(view.getByText("2 of 3 agents reporting · 1 pending")).toBeTruthy();
    expect(router.refresh, "the fleet knows every registered host").not.toHaveBeenCalled();

    const statusReads = (): number => calls.filter((c) => c.key.endsWith("/status")).length;
    expect([statusReads(), view.queryAllByTestId("upgrade-panel").length]).toEqual([0, 0]);
    await select(view, "host_a");
    expect([statusReads(), view.queryAllByTestId("upgrade-panel").length]).toEqual([2, 1]);
    await select(view, "host_01");
    expect([statusReads(), view.queryAllByTestId("upgrade-panel").length], "make up upgrades it").toEqual([2, 0]);
    await select(view, "host_new");
    expect([statusReads(), view.queryAllByTestId("upgrade-panel").length], "nothing to upgrade yet").toEqual([2, 0]);

    hosts = [...hosts, admin("host_c")];
    for (const [i, n] of [1, 2].entries()) {
      await click(view.container, "Reload");
      expect([count(LIST), router.refresh.mock.calls.length], "once per loaded list").toEqual([i + 2, n]);
    }
    expect(cells("host_c").slice(1)).toEqual(["Unknown", "—", "—"]);
  });

  // W23-L3 (AC4; D24, EB 12) — with the issuer down the hosts stay visible, without actions.
  it("W23-L3 — issuer_unavailable shows its message over the fleet's hosts, and Try again brings the list", async () => {
    let up = false;
    serve({ [LIST]: () => (up ? json(200, listOf([admin("host_a")])) : refusal(503, "issuer_unavailable", "The issuer service does not answer.")) });
    const view = await mount([makeHost("host_a", { status: "degraded", reasons: ["docker_unreachable"], agentVersion: "v0.1.0" })]);
    expect(view.getByText("The issuer service does not answer.")).toBeTruthy();
    expect(row(view, "host_a").textContent).toContain("Degraded · Docker unreachable");
    expect([buttons(await select(view, "host_a")), addButton(view).disabled, view.queryByTestId("upgrade-panel")]).toEqual([[], true, null]);
    up = true;
    await click(view.container, "Try again");
    expect([buttons(view.getByRole("region", { name: /details$/ })), addButton(view).disabled, view.queryByText("The issuer service does not answer.")]).toEqual([["Edit", "Rotate", "Remove"], false, null]);
  });

  // W23-L4 (AC5; D25, EB 10) — a central server no new host could reach hands out no token: both
  // buttons are off with the reason, before any click.
  it("W23-L4 — a central problem disables Add Host and New token with the reason; Edit and Cancel stay", () =>
    each<[EnrollmentProblem, string]>([
      ["loopback", "NATS_PUBLISH_ADDR is a loopback address"],
      ["not_on_certificate", "NATS_PUBLISH_ADDR is not on the server’s certificate"],
    ], async (problem, reason) => {
      const { calls } = serve({ [LIST]: () => json(200, listOf([pendingHost()], problem)) });
      const view = await mount();
      const banner = view.getByText(reason, { exact: false }).textContent;
      expect(banner).toContain("operator runbook §1");
      const details = await select(view, "host_new");
      const newToken = within(details).getByRole<HTMLButtonElement>("button", { name: "New token" });
      expect([addButton(view).disabled, newToken.disabled]).toEqual([true, true]);
      fireEvent.click(addButton(view));
      fireEvent.click(newToken);
      expect(view.queryByRole("dialog")).toBeNull();
      await click(details, "Edit");
      await click(dialog("Edit host"), "Cancel");
      await click(details, "Cancel");
      await click(dialog("Cancel adding “Host host_new”?"), "Keep it");
      expect(calls.map((c) => c.key)).toEqual([LIST]);
      return view;
    }));

  // W23-H1 (AC5; D27) — the plain-HTTP warning is on the page and again above the command.
  it("W23-H1 — over plain HTTP from another machine the warning is on the page and above the command", () =>
    each<[string, number]>([
      ["http://192.0.2.10:3000/admin/hosts", 1],
      ["http://localhost:3000/admin/hosts", 0],
    ], async (url, times) => {
      openAt(url);
      serve({ [LIST]: () => json(200, listOf([])), [CREATE]: created });
      const view = await mount();
      const warnings = (scope: HTMLElement): number => within(scope).queryAllByText(PLAIN_HTTP_TEXT).length;
      expect(warnings(view.container)).toBe(times);
      expect(warnings(await addHost(view, "command"))).toBe(times);
      return view;
    }));
});

describe("a pending host, and Edit (L2-M5-W23)", () => {
  const TOKEN_ROUTE = "POST /api/admin/hosts/host_new/token";
  const CANCEL_ROUTE = "POST /api/admin/hosts/host_new/cancel";
  const EDIT_ROUTE = "PATCH /api/admin/hosts/host_new";

  // W23-T1 (AC6; D20, D21) — a new token means a new command, with the log history asked again. A
  // `rotate` token would start a rotation nobody can finish here, so it is dropped unseen.
  it("W23-T1 — New token shows one new command; a rotate token is never shown", async () => {
    const secret = `obs_enroll_${"C".repeat(43)}`;
    let kind = "enroll";
    const { calls, count } = serve({ [LIST]: () => json(200, listOf([pendingHost()])), [TOKEN_ROUTE]: () => json(201, { version: 1, hostId: "host_new", kind, secret, expiresAt: EXPIRES }) });
    const view = await mount();
    const details = await select(view, "host_new");
    await click(details, "New token");
    const sheet = dialog("New token for Host host_new");
    expect(within(sheet).getByRole("radio", { checked: true }).textContent).toBe("Last 30 days");
    await click(sheet, "Make New Token");
    expect(calls.at(-1)).toEqual({ key: TOKEN_ROUTE, body: { restartRotation: false } });
    expect([sheet.querySelectorAll(".codeblock").length, block(sheet)]).toEqual([1, fileCommand("host_new", "720h", secret)]);
    await click(sheet, "Close");

    kind = "rotate";
    const lists = count(LIST);
    await click(view.getByRole("region", { name: /details$/ }), "New token");
    await click(dialog("New token for Host host_new"), "Make New Token");
    expect([view.queryByRole("dialog"), html().includes(secret), count(LIST) - lists]).toEqual([null, false, 1]);
    expect(view.getByText("has enrolled in the meantime and needs no token", { exact: false })).toBeTruthy();
  });

  // W23-C1 (AC6; D37) — Cancel asks first, and a host that enrolled in the meantime stays.
  it("W23-C1 — Keep it sends nothing, Cancel host removes the row, not_pending shows its message and reloads", async () => {
    let reply = refusal(409, "not_pending", "host host_new has enrolled: remove it instead");
    const { calls, count } = serve({ [LIST]: () => json(200, listOf([pendingHost()])), [CANCEL_ROUTE]: () => reply });
    const view = await mount();
    const details = await select(view, "host_new");
    const ask = async (answer: string): Promise<void> => {
      await click(details, "Cancel");
      await click(dialog("Cancel adding “Host host_new”?"), answer);
    };
    await ask("Keep it");
    expect(calls.map((c) => c.key)).toEqual([LIST]);
    await ask("Cancel host");
    expect(view.getByText("host host_new has enrolled: remove it instead")).toBeTruthy();
    expect([count(CANCEL_ROUTE), count(LIST), view.queryAllByTestId("host-row").length]).toEqual([1, 2, 1]);
    reply = new Response(null, { status: 204 });
    await ask("Cancel host");
    expect(calls.at(-1), "sent without a body").toEqual({ key: CANCEL_ROUTE, body: undefined });
    expect([count(LIST), view.queryAllByTestId("host-row").length]).toEqual([2, 0]);
  });

  // W23-E1 (AC6; D22) — Edit always sends both fields; a refusal keeps the sheet and what was typed.
  it("W23-E1 — Edit sends name and description, keeps the text on a refusal, and the row takes the answer", async () => {
    let reply = refusal(400, "invalid_request", "The name is too long.");
    const { calls } = serve({ [LIST]: () => json(200, listOf([pendingHost("host_new", { description: "old" })])), [EDIT_ROUTE]: () => reply });
    const view = await mount();
    await click(await select(view, "host_new"), "Edit");
    const sheet = dialog("Edit host");
    type(sheet, "Name", "Renamed");
    await click(sheet, "Save");
    expect(calls.at(-1)).toEqual({ key: EDIT_ROUTE, body: { name: "Renamed", description: "old" } });
    expect(within(sheet).getByRole("alert").textContent).toBe("The name is too long.");
    expect(within(sheet).getAllByRole<HTMLInputElement>("textbox").map((input) => input.value)).toEqual(["Renamed", "old"]);
    reply = json(200, { version: 1, host: pendingHost("host_new", { name: "As stored" }) });
    await click(sheet, "Save");
    expect(view.queryByRole("dialog")).toBeNull();
    expect(row(view, "host_new").textContent).toContain("As stored");
  });

  // W23-K1 (AC3, AC8; D18, D31) — the keyboard's path: the name is a button, each step's heading takes
  // the focus, and closing gives it back. A viewer gets one line, and the page asks for nothing.
  it("W23-K1 — focus follows the steps and returns to the opener; a viewer sees one line and no request is sent", async () => {
    serve({ [LIST]: () => json(200, listOf([pendingHost()])), [CREATE]: created });
    const view = await mount();
    const focused = (): string | null | undefined => document.activeElement?.textContent;
    const name = within(row(view, "host_new")).getByRole("button", { name: "Host host_new" });
    expect(name.getAttribute("aria-expanded")).toBe("false");
    await click(row(view, "host_new"), "Host host_new");
    expect([name.getAttribute("aria-expanded"), view.queryByRole("region", { name: "Host host_new details" }) !== null]).toEqual(["true", true]);

    addButton(view).focus();
    await click(view.container, "Add Host");
    expect(document.activeElement).toBe(within(dialog()).getAllByRole("textbox")[0]);
    type(dialog(), "Name", "Web");
    await click(dialog(), "Add Host and Show Command");
    expect(focused()).toBe("Paste the command");
    await click(dialog(), "Continue");
    expect(focused()).toBe("Waiting for the host…");
    await click(dialog(), "Show the Command");
    expect(focused()).toBe("Paste the command");
    await click(dialog(), "Close");
    expect(document.activeElement).toBe(addButton(view));

    await select(view, "host_new");
    const newToken = view.getByRole("button", { name: "New token" });
    newToken.focus();
    await click(view.container, "New token");
    expect([document.activeElement?.getAttribute("role"), focused()]).toEqual(["radio", "Last 30 days"]);
    fireEvent.keyDown(window, { key: "Escape" });
    expect(document.activeElement, "Escape still closes the details step").toBe(newToken);
    view.unmount();

    const { calls } = serve({});
    const viewer = await mount([makeHost("host_a")], "viewer");
    expect(viewer.getByRole("alert").textContent).toBe("Only an administrator can manage hosts.");
    expect([viewer.queryAllByTestId("host-row").length, viewer.queryByRole("button", { name: "Add Host" }), calls]).toEqual([0, null, []]);
  });
});

describe("Rotate, Finish and Remove (L2-M5-W24)", () => {
  const TOKEN_ROUTE = "POST /api/admin/hosts/host_a/token";
  const FINISH_ROUTE = "POST /api/admin/hosts/host_a/finish";
  const REMOVE_ROUTE = "DELETE /api/admin/hosts/host_a";
  const LIVE = [makeHost("host_a", { agentVersion: CENTRAL_VERSION })];
  const RESTARTED = { restartedAt: at(30) };
  const issued = (kind = "rotate", secret = SECRET): Response => json(201, { version: 1, hostId: "host_a", kind, secret, expiresAt: EXPIRES });
  const details = (view: RenderResult): HTMLElement => view.getByRole("region", { name: /details$/ });
  const button = (scope: HTMLElement, name: string): HTMLButtonElement => within(scope).getByRole<HTMLButtonElement>("button", { name });
  const reasonOf = (element: HTMLElement): string => document.getElementById(element.getAttribute("aria-describedby") ?? "")?.textContent ?? "";

  // W24-F1 (AC1, AC2; D4, D5, D10) — an unfinished rotation is there on every load. Finish is held back,
  // with the reason and the command that restarts the agent, until a restart was seen or a Finish has begun.
  it("W24-F1 — after a reload too, Finish is off with its reason and the restart command until a restart was seen", () =>
    each<[string, AdminHost, string, boolean, string]>([
      ["held back", waitingHost("host_a"), CENTRAL_VERSION, false, "the backend has not seen the agent restart"],
      ["held back, another version", waitingHost("host_a"), "v0.1.0", false, "the backend has not seen the agent restart"],
      ["restarted", waitingHost("host_a", RESTARTED), CENTRAL_VERSION, true, "That alone does not show which identity it uses."],
      ["a Finish has begun", waitingHost("host_a", { previousRevoked: true }), CENTRAL_VERSION, true, "Choose Finish again to complete it."],
    ], async (_why, host, agentVersion, offered, note) => {
      serve({ [LIST]: () => json(200, listOf([host])) });
      const load = async (): Promise<RenderResult> => {
        const view = await mount([makeHost("host_a", { agentVersion })]);
        const finish = button(await select(view, "host_a"), "Finish");
        expect(finish.disabled).toBe(!offered);
        expect(view.getByTestId("host-notes").textContent).toContain(note);
        if (!offered) expect(reasonOf(finish)).toContain(note);
        expect(view.queryByTestId("upgrade-panel")).toBeNull();
        expect(view.queryByTestId("restart-agent")?.querySelector("code")?.textContent).toBe(offered ? undefined : fileCommand("host_a", "", "", "upgrade"));
        return view;
      };
      (await load()).unmount();
      return load(); // the reload: nothing was kept in the browser
    }));

  // W24-F2 (AC1; D23, D24, D28) — Finish asks first. A push that failed says what the issuer says, the
  // reloaded host still offers Finish, and the repeat completes it.
  it("W24-F2 — a failed Finish shows the issuer's way on, is still offered, and the repeat completes it", async () => {
    let host = waitingHost("host_a", RESTARTED);
    let reply = partly;
    const { calls, count } = serve({ [LIST]: () => json(200, listOf([host])), [FINISH_ROUTE]: () => reply() });
    const view = await mount(LIVE);
    await select(view, "host_a");
    const ask = async (answer: string): Promise<void> => {
      await click(details(view), "Finish");
      await click(dialog("Finish the rotation of “Host host_a”?"), answer);
    };
    await click(details(view), "Finish");
    expect(dialog("Finish the rotation of “Host host_a”?").textContent).toContain("If the agent still uses it, the host is cut off.");
    await click(dialog("Finish the rotation of “Host host_a”?"), "Not yet");
    expect(calls.map((c) => c.key)).toEqual([LIST]);

    host = waitingHost("host_a", { previousRevoked: true }); // make down emptied the backend's memory of the restart
    await ask("Finish");
    expect(view.getByText(`${NOT_APPLIED}. The list was loaded again.`)).toBeTruthy();
    expect(view.container.textContent).not.toContain("check it before you repeat this");
    expect([count(FINISH_ROUTE), count(LIST), button(details(view), "Finish").disabled]).toEqual([1, 2, false]);

    reply = () => refusal(409, "no_rotation", "no rotation of host host_a waits to be finished");
    await ask("Finish");
    expect(view.getByText("No rotation of “Host host_a” is waiting any more. The list was loaded again.")).toBeTruthy();
    expect(count(LIST)).toBe(3);

    reply = () => json(200, { version: 1, host: admin("host_a"), retiredFile: "creds/agent-host_a.creds" });
    await ask("Finish");
    expect(calls.at(-1), "sent without a body").toEqual({ key: FINISH_ROUTE, body: undefined });
    expect(row(view, "host_a").textContent).not.toContain("Rotation waiting");
    const text = view.container.textContent ?? "";
    expect([text.includes("Only the new identity works. The old key is revoked. Its file on the central server is deleted at the next make up."), text.includes("creds/agent"), buttons(details(view))]).toEqual([true, false, ["Edit", "Rotate", "Remove"]]);
  });

  // W24-R1 (AC5; D-420, D32, invariant 13) — Rotate shows one command with the token, and after Close the
  // token is nowhere. A token that starts no rotation is dropped unseen.
  it("W24-R1 — Rotate shows its token once, in the one command; after Close it is nowhere, and an enroll token never shows", async () => {
    let kind = "rotate";
    const { calls, count } = serve({ [LIST]: () => json(200, listOf([admin("host_a")])), [TOKEN_ROUTE]: () => issued(kind) });
    const view = await mount(LIVE);
    button(await select(view, "host_a"), "Rotate").focus();
    await click(details(view), "Rotate");
    const sheet = dialog("Rotate Host host_a");
    expect(sheet.textContent).toContain("Its old one keeps working until you choose Finish");
    expect(sheet.querySelectorAll(".codeblock")).toHaveLength(0);
    await click(sheet, "Make New Token");
    expect(calls.at(-1)).toEqual({ key: TOKEN_ROUTE, body: { restartRotation: false } });
    expect([sheet.querySelectorAll(".codeblock").length, block(sheet), html().split(SECRET).length - 1]).toEqual([1, fileCommand("host_a", "", SECRET, "rotate"), 1]);
    fireEvent.keyDown(window, { key: "Escape" });
    fireEvent.mouseDown(document.querySelector(".scrim") as Element);
    expect(block(sheet), "Escape and the scrim do nothing").toContain(SECRET);

    const gone = (): boolean[] => [html(), window.location.href, JSON.stringify([{ ...localStorage }, { ...sessionStorage }])].map((text) => text.includes(SECRET));
    await click(sheet, "Close");
    expect([view.queryByRole("dialog"), gone()]).toEqual([null, [false, false, false]]);
    expect(document.activeElement, "the focus returns to the opener").toBe(button(details(view), "Rotate"));

    kind = "enroll";
    const lists = count(LIST);
    await click(details(view), "Rotate");
    await click(dialog("Rotate Host host_a"), "Make New Token");
    expect([view.queryByRole("dialog"), gone(), count(LIST) - lists]).toEqual([null, [false, false, false], 1]);
    expect(view.getByText("so its new token is not shown", { exact: false })).toBeTruthy();
  });

  // W24-R2 (AC2; D3, D30, invariant 5) — the wait moves by itself, reads the admin list alone, ends when
  // the agent has restarted or the host has changed, and never finishes the rotation itself.
  it("W24-R2 — the wait goes from waiting to enrolled to restarted by itself, ends there, and Finish… only asks", async () => {
    let hosts = [admin("host_a")];
    const { calls, count } = serve({ [LIST]: () => json(200, listOf(hosts)), [TOKEN_ROUTE]: () => issued() });
    const view = await mount(LIVE);
    const toWait = async (opener: string, name: string): Promise<HTMLElement> => {
      await click(details(view), opener);
      await click(dialog(name), "Make New Token");
      await click(dialog(name), "Continue");
      return dialog(name);
    };
    await select(view, "host_a");
    const sheet = await toWait("Rotate", "Rotate Host host_a");
    const title = (scope: HTMLElement): string | null | undefined => scope.querySelector(".adm-wait h3")?.textContent;
    expect(title(sheet)).toBe("Waiting for the host…");
    hosts = [waitingHost("host_a")];
    await tick(WAIT_INTERVAL_MS);
    expect([title(sheet), buttons(sheet)]).toEqual(["New identity issued, waiting for the agent to restart…", ["Show the Command", "Close"]]);
    hosts = [waitingHost("host_a", RESTARTED)];
    await tick(WAIT_INTERVAL_MS);
    expect(title(sheet)).toBe("The agent has restarted");
    expect(sheet.textContent).toContain("That alone does not show which identity it uses.");

    const before = calls.length;
    await tick(4 * WAIT_INTERVAL_MS);
    expect([calls.length - before, count(LIST), count(FLEET)], "one read at once, one per interval, none after the end").toEqual([0, 4, 0]);
    await click(sheet, "Finish…");
    const confirmation = dialog("Finish the rotation of “Host host_a”?");
    expect([calls.length - before, document.activeElement], "it only asks, and the question has the focus").toEqual([0, button(confirmation, "Finish")]);
    await click(confirmation, "Not yet");

    hosts = [admin("host_a")];
    await click(view.container, "Reload");
    const again = await toWait("Rotate", "Rotate Host host_a");
    hosts = [];
    await tick(WAIT_INTERVAL_MS);
    expect(title(again)).toBe("This host has changed in the meantime");
    const reads = count(LIST);
    await tick(4 * WAIT_INTERVAL_MS);
    expect(count(LIST) - reads).toBe(0);
  });

  // W24-R3 (AC2; D20, D21, D24) — New token on an unfinished rotation says first what it cuts off, and
  // stays there after a failure that changed something.
  it("W24-R3 — New token on an unfinished rotation warns first, restarts it, and stays offered after a failed push", () =>
    each<[string, AdminHost, string]>([
      ["waiting", waitingHost("host_a"), "the newer identity is revoked at once. If the agent already uses it, the host is cut off"],
      ["interrupted", admin("host_a", { state: "rotation_interrupted", actions: ["edit", "restart_rotation", "remove"] }), "The last rotation was cut off. A new token clears it"],
    ], async (_why, host, warning) => {
      let reply = partly;
      let hosts = [host];
      const { calls, count } = serve({ [LIST]: () => json(200, listOf(hosts)), [TOKEN_ROUTE]: () => reply() });
      const view = await mount(LIVE);
      await click(await select(view, "host_a"), "New token");
      const sheet = dialog("New token for Host host_a");
      expect(sheet.textContent).toContain(warning);
      expect(count(TOKEN_ROUTE)).toBe(0);
      hosts = [admin("host_a", { state: "rotation_interrupted", actions: ["edit", "restart_rotation", "remove"] })];
      await click(sheet, "Make New Token");
      expect([calls.find((c) => c.key === TOKEN_ROUTE)?.body, within(sheet).getByRole("alert").textContent, count(LIST)]).toEqual([{ restartRotation: true }, `${NOT_APPLIED}. The list was loaded again.`, 2]);
      expect(button(details(view), "New token").disabled).toBe(false);
      reply = () => issued();
      await click(sheet, "Make New Token");
      expect(block(sheet)).toBe(fileCommand("host_a", "", SECRET, "rotate"));
      return view;
    }));

  // W24-X1 (AC1, AC3; D23, D25, D27, EB 6) — Remove says what is lost before it sends anything. A failed
  // push leaves the row with Remove; the repeat, or a 404, brings the pinned cleanup command.
  it("W24-X1 — Remove asks first, is offered again after a failed push, and ends with the cleanup command", () =>
    each<[string, () => Response, boolean]>([
      ["removed", () => json(200, { version: 1, retiredFile: "creds/agent-host_a.creds" }), true],
      ["already gone", () => refusal(404, "not_found", "host host_a is neither registered nor pending"), false],
    ], async (_why, last, retired) => {
      let hosts = [admin("host_a"), admin("host_b")];
      let reply = partly;
      const { calls, count } = serve({ [LIST]: () => json(200, listOf(hosts)), [REMOVE_ROUTE]: () => reply() });
      const view = await mount([...LIVE, makeHost("host_b", { agentVersion: CENTRAL_VERSION })]);
      await select(view, "host_a");
      const ask = async (answer: string): Promise<string> => {
        await click(details(view), "Remove");
        const question = dialog("Remove “Host host_a”?");
        const text = question.textContent ?? "";
        await click(question, answer);
        return text;
      };
      const words = await ask("Keep it");
      for (const part of ["Host host_a", "host_a is cut off", "can no longer be read or deleted in the app"]) expect(words).toContain(part);
      expect(calls.map((c) => c.key)).toEqual([LIST]);

      reply = () => refusal(502, "bad_gateway"); // nobody knows
      await ask("Remove host");
      expect(view.getByText("If the host is no longer listed, it is removed; runbook §5 has the cleanup", { exact: false })).toBeTruthy();
      reply = partly;
      hosts = [admin("host_a", { state: "removal_interrupted", actions: ["remove"] }), admin("host_b")];
      await ask("Remove host");
      expect([view.queryByText(`${NOT_APPLIED}. The list was loaded again.`) !== null, count(LIST), view.queryByRole("dialog")]).toEqual([true, 3, null]);
      expect([row(view, "host_a").textContent?.includes("Removal interrupted"), buttons(details(view)), view.queryByTestId("upgrade-panel")]).toEqual([true, ["Remove"], null]);

      reply = last;
      await ask("Remove host");
      expect(calls.at(-1), "sent without a body").toEqual({ key: REMOVE_ROUTE, body: undefined });
      const sheet = dialog("“Host host_a” is removed");
      expect(view.getAllByTestId("host-row")).toHaveLength(1);
      expect([sheet.querySelectorAll(".codeblock").length, block(sheet)]).toEqual([1, fileCommand("host_a", "", "", "cleanup")]);
      expect(sheet.textContent?.includes("The old key is revoked.")).toBe(retired);
      expect(router.refresh, "the backend may still know the host").not.toHaveBeenCalled();
      await click(sheet, "Done");
      expect([router.refresh.mock.calls.length, view.queryByRole("dialog"), count(LIST)]).toEqual([1, null, 3]);
      return view;
    }));

  // W24-P1 (AC3; D7, D8, D26) — a refused button is there, off, and leads to its reason. A central problem
  // stops new tokens only.
  it("W24-P1 — protected hosts show Rotate and Remove off with the reason; a central problem stops only Rotate", () =>
    each<[string, Partial<AdminHost>, EnrollmentProblem, [boolean, boolean], string]>([
      ["central_agent", { protected: "central_agent", actions: ["edit"] }, "", [true, true], "It cannot be rotated or removed here."],
      ["multihost_agent", { protected: "multihost_agent", actions: ["edit"] }, "", [true, true], "It cannot be rotated or removed here."],
      ["last_host", { protected: "last_host", actions: ["edit", "new_token"] }, "", [false, true], "This is the last registered host"],
      ["a central problem", {}, "loopback", [true, false], ""],
    ], async (_why, over, problem, off, reason) => {
      serve({ [LIST]: () => json(200, listOf([admin("host_a", over)], problem)) });
      const view = await mount(LIVE);
      const scope = await select(view, "host_a");
      const both = [button(scope, "Rotate"), button(scope, "Remove")];
      expect(both.map((b) => b.disabled)).toEqual(off);
      if (reason !== "") expect(both.map((b) => reasonOf(b).includes(reason))).toEqual(off);
      else expect(view.getByText("no host can get a new token", { exact: false })).toBeTruthy();
      if (problem === "") return view;
      view.unmount();
      serve({ [LIST]: () => json(200, listOf([waitingHost("host_a", RESTARTED)], problem)) });
      const waiting = await mount(LIVE);
      const now = await select(waiting, "host_a");
      expect(["New token", "Finish", "Remove"].map((name) => button(now, name).disabled)).toEqual([true, false, false]);
      return waiting;
    }));
});
