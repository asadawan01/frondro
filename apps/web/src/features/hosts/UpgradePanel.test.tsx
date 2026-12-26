import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import { act, fireEvent, render, waitFor, within, type RenderResult } from "@testing-library/react";
import { useEffect, type ReactNode } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";

vi.mock("next/navigation", () => ({ usePathname: () => "/hosts/host_03", useRouter: () => ({ push: () => undefined, replace: () => undefined, refresh: () => undefined }) }));

import { SessionProvider, useSession } from "@/lib/session";
import type { Me, Role } from "@/types/api";
import { Toasts } from "@/ui/feedback";

import { COPY_UNAVAILABLE } from "../settings/McpTokenReveal";
import { UpgradePanel, type UpgradeCommandSource } from "./UpgradePanel";

const ARCHIVE = "/api/admin/archive/status";
const METRICS = "/api/admin/metrics/status";
const CENTRAL = "v0.1.0-51-gcfbb9c3";
const admin = (centralVersion?: string, role: Role = "admin"): Me => ({ username: "u", displayName: "u", email: "", role, ...(centralVersion === undefined ? {} : { centralVersion }) });

/** D-374's file, read and filled here, so the panel is held to the file and not to the web's mirror. */
function fileSteps(hostId: string, version: string): { central: string; remote: string; note: string } {
  const file = join(dirname(fileURLToPath(import.meta.url)), "..", "..", "..", "..", "..", "scripts", "hostctl", "upgrade_steps.txt");
  const pairs = readFileSync(file, "utf8").replace(/\r/g, "").split("\n").filter((l) => l.trim() !== "").map((l) => [l.slice(0, l.indexOf(": ")), l.slice(l.indexOf(": ") + 2)]);
  const fill = (l: string): string => l.split("<host_id>").join(hostId).split("<version>").join(version);
  const group = (key: string): string => pairs.filter(([k]) => k === key).map(([, v]) => fill(v as string)).join("\n");
  return { central: group("central"), remote: group("remote"), note: group("note") };
}

const ENROLLMENT = { url: "https://192.0.2.10:8443", pin: `sha256//${"B".repeat(43)}=`, problem: "" } as const;
const READY: UpgradeCommandSource = { kind: "ready", enrollment: ENROLLMENT };

/** D-415's file, read and filled here, for the same reason. */
function fileCommand(hostId: string): string {
  const file = join(dirname(fileURLToPath(import.meta.url)), "..", "..", "..", "..", "backend", "internal", "install", "command.txt");
  const lines = readFileSync(file, "utf8").replace(/\r/g, "").split("\n").filter((l) => l.startsWith("upgrade: ")).map((l) => l.slice("upgrade: ".length));
  return lines.join("\n").replace("<pin>", ENROLLMENT.pin).replace("<url>", ENROLLMENT.url).replace("<host_id>", hostId);
}

const json = (status: number, body: unknown): Response => new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });
const archiveBody = (rows: [string, string, number?][]): unknown => ({
  version: 1, store: {}, contents: {}, transport: {}, warnings: [],
  hosts: rows.map(([hostId, status, maxContainers = 64]) => ({ hostId, collector: { status, maxContainers } })),
});
const metricsBody = (rows: [string, string][]): unknown => ({
  version: 1, tiers: { raw: {}, rollup: {} }, budget: {}, writer: {}, transport: {}, client: {}, warnings: [],
  hosts: rows.map(([hostId, status]) => ({ hostId, publisher: { status } })),
});
type Reply = () => Promise<Response>;
const ok = (body: unknown): Reply => () => Promise.resolve(json(200, body));
const never: Reply = () => new Promise<Response>(() => undefined);

type Call = { url: string; init: RequestInit };
function serve(archive: Reply, metrics: Reply): Call[] {
  const calls: Call[] = [];
  vi.stubGlobal("fetch", vi.fn((url: string, init: RequestInit) => (calls.push({ url, init }), url === ARCHIVE ? archive() : url === METRICS ? metrics() : never())));
  return calls;
}

/** Renders its children only once the session previews `role` (an admin's `viewAs`). */
function AsRole({ role, children }: { role: Role; children: ReactNode }): React.JSX.Element | null {
  const session = useSession();
  useEffect(() => session.viewAs(role), []); // eslint-disable-line react-hooks/exhaustive-deps
  return session.role === role ? <>{children}</> : null;
}

function mount(me: Me, hostId: string, agentVersion: string | null, viewAs?: Role, command: UpgradeCommandSource = READY): RenderResult {
  const panel = <UpgradePanel hostId={hostId} agentVersion={agentVersion} command={command} />;
  return render(
    <SessionProvider initialMe={me}>
      <Toasts />
      {viewAs === undefined ? panel : <AsRole role={viewAs}>{panel}</AsRole>}
    </SessionProvider>,
  );
}

const flush = (): Promise<void> => act(async () => new Promise((resolve) => setTimeout(resolve, 0)));
const settled = (view: RenderResult): Promise<void> => waitFor(() => expect(view.queryByTestId("upgrade-checks-loading")).toBeNull());
const code = (view: RenderResult, id: string): string | null | undefined => view.queryByTestId(id)?.querySelector("code")?.textContent;
const testIds = (view: RenderResult): string[] => ["upgrade-backfill-warning", "upgrade-metrics-note", "upgrade-checks-unchecked", "upgrade-checks-loading"].filter((id) => view.queryByTestId(id) !== null);

afterEach(() => {
  vi.unstubAllGlobals();
  Reflect.deleteProperty(navigator, "clipboard");
});

describe("UpgradePanel (L2-M4-W21)", () => {
  // W21-P1 (AC1, AC2; D2, D5, D7) — §6.2's table: who sees the panel, in which state, and whether it reads anything.
  it.each<[string, Me, Role | undefined, string | null, [boolean, string | null, boolean, boolean, number]]>([
    ["viewer, differs", admin(CENTRAL, "viewer"), undefined, "v0.0.9", [false, null, false, false, 0]],
    ["operator, unknown", admin(CENTRAL, "operator"), undefined, null, [false, null, false, false, 0]],
    ["admin viewing as viewer, differs", admin(CENTRAL), "viewer", "v0.0.9", [false, null, false, false, 0]],
    ["admin, equal", admin(CENTRAL), undefined, CENTRAL, [false, null, false, false, 0]],
    ["admin, differs", admin(CENTRAL), undefined, "v0.0.9", [true, "differs", true, false, 2]],
    ["admin, agent dev", admin("v0.1.0"), undefined, "dev", [true, "unknown", true, false, 2]],
    ["admin, central dev", admin("dev"), undefined, null, [true, "unknown", false, true, 0]],
    ["admin, central absent", admin(), undefined, null, [true, "unknown", false, true, 0]],
  ])("W21-P1 — %s", async (_name, me, viewAs, agentVersion, expected) => {
    const calls = serve(never, never);
    const view = mount(me, "host_03", agentVersion, viewAs);
    await flush();
    const panel = view.queryByTestId("upgrade-panel");
    expect([
      panel !== null,
      panel?.getAttribute("data-state") ?? null,
      view.queryByTestId("upgrade-central-steps") !== null && view.queryByTestId("upgrade-remote-steps") !== null,
      view.queryByTestId("upgrade-no-central") !== null,
      calls.filter((c) => c.url === ARCHIVE || c.url === METRICS).length,
    ]).toEqual(expected);
    if (expected[3]) expect(view.queryByRole("status"), "no note banner without a version").toBeNull();
  });

  // W21-P2 (AC1, AC3; D4, D10, D11, D15) — the blocks equal the file's lines with only the host id and the central version filled.
  it("W21-P2 — the commands equal the pinned lines, filled; the words name both versions and say reload, never a heartbeat", () => {
    serve(never, never);
    const view = mount(admin(CENTRAL), "host_03", "v0.0.9");
    const file = fileSteps("host_03", CENTRAL);
    expect([code(view, "upgrade-central-steps"), code(view, "upgrade-remote-steps")]).toEqual([file.central, file.remote]);
    expect(view.getByText(file.note)).toBeTruthy();
    const text = view.getByTestId("upgrade-panel").textContent ?? "";
    for (const part of ["<state>", "<remote>", "~/host_03", "v0.0.9", CENTRAL, "The dashboard cannot tell which is newer", "If it names another version"]) expect(text, part).toContain(part);
    const expectLine = view.getByTestId("upgrade-expect").textContent ?? "";
    expect([expectLine.includes("Reload this page"), expectLine.includes(CENTRAL), /within one heartbeat/i.test(text)]).toEqual([true, true, false]);
  });

  // W24-U1 (L2-M5-W24, AC4; D11, D13) — the one command leads, equal to its file, with M4's steps folded
  // under it. Without it the steps are open and the reason is there. Central's version does not matter to it.
  it("W24-U1 — the one command leads and the pack is folded; without it the fold is open and the reason shown", () => {
    const enrollment = (problem: "loopback" | "not_on_certificate"): UpgradeCommandSource => ({ kind: "ready", enrollment: { ...ENROLLMENT, problem } });
    const rows: [why: string, central: string, command: UpgradeCommandSource, shown: boolean, open: boolean, words: string][] = [
      ["ready", CENTRAL, READY, true, false, "The command ends with host host_03 is connected"],
      ["not_on_certificate", CENTRAL, enrollment("not_on_certificate"), true, false, "paste all lines"],
      ["loopback", CENTRAL, enrollment("loopback"), false, true, "NATS_PUBLISH_ADDR is a loopback address, so other machines cannot reach the central server."],
      ["failed", CENTRAL, { kind: "failed", reason: "The issuer service does not answer." }, false, true, "The one command could not be loaded: The issuer service does not answer. The steps below work without it."],
      ["loading", CENTRAL, { kind: "loading" }, false, false, "Loading the command…"],
      ["central dev", "dev", READY, true, false, "The command installs the central stack’s version"],
    ];
    for (const [why, central, command, shown, open, words] of rows) {
      serve(never, never);
      const view = mount(admin(central), "host_03", central === "dev" ? null : "v0.0.9", undefined, command);
      const fold = view.getByTestId("upgrade-panel").querySelector("details") as HTMLDetailsElement;
      expect([code(view, "upgrade-command"), fold.open], why).toEqual([shown ? fileCommand("host_03") : undefined, open]);
      expect(view.getByTestId("upgrade-panel").textContent, why).toContain(words);
      expect(fold.contains(view.queryByTestId("upgrade-central-steps") ?? view.getByTestId("upgrade-no-central")), why).toBe(true);
      expect(view.queryByTestId("upgrade-central-steps") === null, why).toBe(central === "dev");
      const block = view.queryByTestId("upgrade-command");
      if (block !== null) expect(block.compareDocumentPosition(fold) & Node.DOCUMENT_POSITION_FOLLOWING, why).not.toBe(0);
      view.unmount();
    }
  });

  // W21-P3 (AC1, AC4; D6, D8, D9) — the backfill warning only for a host that never reported an archive collector.
  it.each<[string, Reply, string[]]>([
    ["not_reported", ok(archiveBody([["host_03", "not_reported"]])), ["upgrade-backfill-warning"]],
    ["reported 64", ok(archiveBody([["host_03", "reported", 64]])), []],
    ["reported 0 (archive off)", ok(archiveBody([["host_03", "reported", 0]])), []],
    ["no_heartbeat", ok(archiveBody([["host_03", "no_heartbeat"]])), ["upgrade-checks-unchecked"]],
    ["no row for the host", ok(archiveBody([["host_09", "not_reported"]])), ["upgrade-checks-unchecked"]],
    ["403", () => Promise.resolve(json(403, { error: "forbidden" })), ["upgrade-checks-unchecked"]],
    ["pending", never, ["upgrade-checks-loading"]],
  ])("W21-P3 — archive %s", async (name, archive, expected) => {
    serve(archive, ok(metricsBody([["host_03", "on"]])));
    const view = mount(admin(CENTRAL), "host_03", "v0.0.9");
    if (name === "pending") await flush();
    else await settled(view);
    expect(testIds(view)).toEqual(expected);
    if (name === "not_reported") {
      expect(code(view, "upgrade-backfill-line")).toBe(["cd ~/host_03", "cp -p agent.env ~/agent.env.bak", "printf '\\nLOG_ARCHIVE_BACKFILL_MAX_AGE=720h\\n' >> agent.env"].join("\n"));
    }
  });

  // W21-P4 (AC4; D6, D9) — the metrics note only for a host that never reported a publisher; one "not checked" line names both.
  it.each<[string, Reply, Reply, string[], string[]]>([
    ["not_reported", ok(archiveBody([["host_03", "reported"]])), ok(metricsBody([["host_03", "not_reported"]])), ["upgrade-metrics-note"], []],
    ["on", ok(archiveBody([["host_03", "reported"]])), ok(metricsBody([["host_03", "on"]])), [], []],
    ["off", ok(archiveBody([["host_03", "reported"]])), ok(metricsBody([["host_03", "off"]])), [], []],
    ["no_heartbeat", ok(archiveBody([["host_03", "reported"]])), ok(metricsBody([["host_03", "no_heartbeat"]])), ["upgrade-checks-unchecked"], ["the metrics publisher"]],
    ["500", ok(archiveBody([["host_03", "reported"]])), () => Promise.resolve(json(500, { error: "internal" })), ["upgrade-checks-unchecked"], ["the metrics publisher", "could not be loaded"]],
    ["both unchecked", ok(archiveBody([["host_03", "no_heartbeat"]])), () => Promise.resolve(json(500, {})), ["upgrade-checks-unchecked"], ["the archive collector", "the metrics publisher"]],
  ])("W21-P4 — metrics %s", async (_name, archive, metrics, expected, words) => {
    serve(archive, metrics);
    const view = mount(admin(CENTRAL), "host_03", "v0.0.9");
    await settled(view);
    expect(testIds(view)).toEqual(expected);
    const unchecked = view.queryAllByTestId("upgrade-checks-unchecked");
    expect(unchecked.length).toBeLessThanOrEqual(1);
    for (const word of words) expect(unchecked[0]?.textContent).toContain(word);
  });

  // W21-P5 (AC1; D5, invariants 1, 11) — two admin GETs and nothing else: copying and a version change add none.
  it("W21-P5 — the panel issues exactly the two status GETs, and copy buttons and rerenders issue none", async () => {
    const calls = serve(ok(archiveBody([["host_03", "not_reported"]])), ok(metricsBody([["host_03", "on"]])));
    Object.defineProperty(navigator, "clipboard", { configurable: true, value: { writeText: () => Promise.resolve() } });
    const view = mount(admin(CENTRAL), "host_03", null);
    await settled(view);
    const shape = (): [string, string | undefined, RequestCredentials | undefined][] => calls.map((c) => [c.url, c.init.method, c.init.credentials]);
    const two = [[ARCHIVE, "GET", "same-origin"], [METRICS, "GET", "same-origin"]];
    expect(shape()).toEqual(two);

    const buttons = within(view.getByTestId("upgrade-panel")).getAllByRole("button");
    expect(buttons).toHaveLength(4);
    for (const button of buttons) fireEvent.click(button);
    await flush();
    view.rerender(
      <SessionProvider initialMe={admin(CENTRAL)}>
        <Toasts />
        <UpgradePanel hostId="host_03" agentVersion="v0.0.1" command={READY} />
      </SessionProvider>,
    );
    await flush();
    expect(view.getByTestId("upgrade-panel").getAttribute("data-state")).toBe("differs");
    expect(shape()).toEqual(two);
  });

  // W21-P6 (AC3; D14) — "Copied" only when the clipboard took exactly the block's text; otherwise the note and a selection.
  it("W21-P6 — copy is honest: Copied only when the clipboard took the text, else the note and the text selected", async () => {
    serve(never, never);
    const view = mount(admin(CENTRAL), "host_03", "v0.0.9");
    const added: string[] = [];
    new MutationObserver((records) => records.forEach((r) => r.addedNodes.forEach((n) => added.push(n.textContent ?? "")))).observe(document.querySelector(".toasts") as Element, { childList: true });
    const remote = view.getByTestId("upgrade-remote-steps");
    const copy = (): boolean => fireEvent.click(within(remote).getByRole("button", { name: "Copy this host’s commands" }));

    copy();
    await within(remote).findByText(COPY_UNAVAILABLE);
    await flush();
    expect([added, window.getSelection()?.toString()]).toEqual([[], fileSteps("host_03", CENTRAL).remote]);

    const written: string[] = [];
    Object.defineProperty(navigator, "clipboard", { configurable: true, value: { writeText: (text: string) => (written.push(text), Promise.resolve()) } });
    copy();
    // The toast lands before the block's own state update, so wait for both.
    await waitFor(() => expect([added, written, within(remote).queryByText(COPY_UNAVAILABLE)]).toEqual([["Copied"], [fileSteps("host_03", CENTRAL).remote], null]));
  });

  // W21-P7 (AC4; §6.3, invariant 5) — a host change aborts the old pair, and its late answer never renders.
  it("W21-P7 — a late answer for the previous host never renders after a host change", async () => {
    const pending: ((r: Response) => void)[] = [];
    const calls = serve(
      () => new Promise<Response>((resolve) => pending.push(resolve)),
      () => new Promise<Response>((resolve) => pending.push(resolve)),
    );
    const panel = (hostId: string): React.JSX.Element => (
      <SessionProvider initialMe={admin(CENTRAL)}>
        <UpgradePanel hostId={hostId} agentVersion="v0.0.9" command={READY} />
      </SessionProvider>
    );
    const view = render(panel("host_a"));
    view.rerender(panel("host_b"));
    await flush();
    expect([calls.length, calls.slice(0, 2).map((c) => c.init.signal?.aborted), calls.slice(2).map((c) => c.init.signal?.aborted)]).toEqual([4, [true, true], [false, false]]);

    const late = archiveBody([["host_a", "not_reported"], ["host_b", "not_reported"]]);
    await act(async () => {
      pending[0]?.(json(200, late));
      pending[1]?.(json(200, metricsBody([["host_a", "not_reported"], ["host_b", "not_reported"]])));
    });
    await flush();
    expect([testIds(view), view.getByTestId("upgrade-panel").textContent?.includes("~/host_b")]).toEqual([["upgrade-checks-loading"], true]);
  });
});
