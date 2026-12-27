import { act, render, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

vi.mock("next/navigation", () => ({ usePathname: () => "/hosts/host_01", useRouter: () => ({ push: () => undefined, replace: () => undefined }) }));

import { eventsChannel } from "@/lib/centrifuge/channel";
import { fakeClientFactory, only } from "@/lib/centrifuge/fake";
import { connection } from "@/lib/connection";
import { hostStatusData, makeHost } from "@/lib/fleet/fixtures";
import { FleetProvider } from "@/lib/fleet/FleetProvider";
import { SessionProvider } from "@/lib/session";
import type { Me } from "@/types/api";
import type { HostStatusReasonType, HostStatusValueType } from "@/types/envelopes";
import { hostStatusText } from "@/ui/feedback";
import { upgradeCommand } from "@/lib/installCommand";

import { HostSummary } from "./HostSummary";
import type { FetchArchived } from "./RemovedContainers";

const HOST = "host_01";
const OTHER = "host_02";
const URL = "ws://127.0.0.1:8000/connection/websocket";
const VIEWER: Me = { username: "viewer", displayName: "viewer", email: "", role: "viewer" };
const CENTRAL = "v0.1.0-49-g626e1bf";

beforeEach(() => {
  vi.stubGlobal("fetch", vi.fn(() => new Promise<Response>(() => undefined)));
  connection.reset();
});

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("HostSummary's host state", () => {
  // W05-S1 (AC1, AC3; D4, D8, D12) — the host page tells `unknown`, `degraded` with its reasons as
  // text, and `offline` apart, live from the provider with no reload, and shows nothing for
  // `online`. Another host's envelope changes nothing, and host health never reaches the toolbar's
  // connection label (it stays the log streams'). With no provider, the server `Host` decides.
  it("W05-S1 — the notice follows this host's live status, distinctly per state, and never writes the connection label", () => {
    const factory = fakeClientFactory();
    const view = render(
      <SessionProvider initialMe={VIEWER}>
        <FleetProvider hosts={[makeHost(HOST, { status: "unknown" }), makeHost(OTHER, { status: "unknown" })]} centrifugoUrl={URL} createClient={factory.createClient}>
          <HostSummary host={makeHost(HOST, { status: "unknown" })} />
        </FleetProvider>
      </SessionProvider>,
    );
    const client = only(factory.clients);
    const status = (hostId: string, value: HostStatusValueType, reasons: HostStatusReasonType[] = []): void =>
      act(() => client.subOn(eventsChannel(hostId)).emit("publication", { data: hostStatusData(hostId, value, reasons) }));
    const notice = (): HTMLElement | null => view.container.querySelector('[data-testid="host-state"]');
    const untouched = (why: string): void => {
      expect([view.container.querySelector(".conn"), connection.get()], why).toEqual([null, "idle"]);
    };

    expect(notice()?.getAttribute("data-status")).toBe("unknown");
    expect(notice()?.textContent).toContain("Unknown");
    const texts = [notice()?.textContent];
    untouched("unknown");

    status(HOST, "degraded", ["heartbeat_late", "clock_skew"]);
    expect(notice()?.getAttribute("data-status")).toBe("degraded");
    expect(notice()?.textContent).toContain("Degraded · heartbeat late, clock skew");
    texts.push(notice()?.textContent);

    status(OTHER, "offline");
    expect(notice()?.textContent, "another host's envelope changes nothing").toBe(texts[1]);

    status(HOST, "offline");
    expect(notice()?.getAttribute("data-status")).toBe("offline");
    expect(notice()?.textContent).toMatch(/host disconnected/i);
    expect(notice()?.textContent).toMatch(/attempting to reconnect/i);
    texts.push(notice()?.textContent);
    untouched("offline");

    status(HOST, "online");
    expect(notice(), "online shows no notice").toBeNull();
    untouched("online");
    expect(new Set(texts).size, "each state says something different").toBe(3);
    view.unmount();

    const fallback = render(
      <SessionProvider initialMe={VIEWER}>
        <HostSummary host={makeHost(HOST, { status: "offline" })} />
      </SessionProvider>,
    );
    expect(fallback.container.querySelector('[data-testid="host-state"]')?.getAttribute("data-status"), "no provider: the server Host").toBe("offline");
    expect(fallback.container.querySelector('[data-testid="host-state"] [role="status"]')).not.toBeNull();
  });

  // W10-T4 (AC2) — the host page's states H2, H3 and H4-empty (spec §6.1), per status, with no provider
  // (the server Host decides): its words and hooks, and an icon beside the status word.
  it("W10-T4 — the host page renders per status with the containers hint, About, Removed-empty and the notice", async () => {
    const empty: FetchArchived = async () => ({ ok: true, value: [] });
    const statuses: [HostStatusValueType, HostStatusReasonType[]][] = [["online", []], ["degraded", ["heartbeat_late"]], ["offline", []], ["unknown", []]];
    for (const [status, reasons] of statuses) {
      const view = render(
        <SessionProvider initialMe={VIEWER}>
          <HostSummary host={makeHost(HOST, { status, reasons, description: "Build runners" })} fetchArchived={empty} />
        </SessionProvider>,
      );
      expect([view.getByTestId("host-name").textContent, view.queryAllByText("Build runners").length > 0], status).toEqual([`Host ${HOST}`, true]);
      expect([view.queryByText("Containers"), view.queryByText("Select one on the left to see its logs and stats")].every((el) => el !== null), status).toBe(true);
      expect([view.queryByText("About this host") !== null, view.container.querySelector("dd.mono")?.textContent], status).toEqual([true, HOST]);
      await waitFor(() => expect(view.getByTestId("removed-containers").getAttribute("data-state"), status).toBe("empty"));
      expect(view.getByText("Containers removed from this host appear here while their history is kept.")).toBeTruthy();
      const order = [...view.container.querySelectorAll(".section")].map((el) => ["About this host", "Containers", "Removed — history kept"].find((title) => el.textContent?.startsWith(title)));
      expect(order, `${status}: the sections' order`).toEqual(["About this host", "Containers", "Removed — history kept"]);

      const notice = view.container.querySelector('[data-testid="host-state"] [role="status"]');
      if (status === "online") expect(view.queryByTestId("host-state"), status).toBeNull();
      else expect([notice?.querySelector("svg") !== null, notice?.textContent?.startsWith(hostStatusText({ status, reasons }))], status).toEqual([true, true]);
      view.unmount();
    }
  });

  // W20-S1 (AC1, AC3; D2, D6, D10) — the host page's "About this host" → "Agent" row, for an admin:
  // the badge follows the live fleet value through every state with no reload, and stays in About.
  it("W20-S1 — the host page's Agent row: an admin's badge follows the live version", () => {
    const factory = fakeClientFactory();
    const view = render(
      <SessionProvider initialMe={{ ...VIEWER, role: "admin", centralVersion: CENTRAL }}>
        <FleetProvider hosts={[makeHost(HOST, { agentVersion: null })]} centrifugoUrl={URL} createClient={factory.createClient}>
          <HostSummary host={makeHost(HOST, { agentVersion: null })} />
        </FleetProvider>
      </SessionProvider>,
    );
    const client = only(factory.clients);
    const version = (agentVersion: string): void =>
      act(() => client.subOn(eventsChannel(HOST)).emit("publication", { data: { ...hostStatusData(HOST, "online"), agentVersion } }));
    const seen = (): [string | null | undefined, string | null, string | null | undefined, boolean] => {
      const badge = view.queryByTestId("agent-version-badge");
      return [view.getByTestId("host-agent-version").textContent, badge?.getAttribute("data-state") ?? null, badge?.textContent, badge === null || badge.closest("dl.kv") === view.getByTestId("host-agent-version").closest("dl.kv")];
    };

    expect(seen(), "no version").toEqual(["—", "unknown", "Version unknown", true]);
    expect(view.getByTestId("agent-version-badge").querySelector("svg"), "an icon beside the word").not.toBeNull();
    version("v0.1.0");
    expect(seen(), "another version").toEqual(["v0.1.0", "differs", `Differs from central (${CENTRAL})`, true]);
    version(CENTRAL);
    expect(seen(), "matching").toEqual([CENTRAL, null, undefined, true]);
    version("dev");
    expect(seen(), "dev").toEqual(["dev", "unknown", "Version unknown", true]);
  });

  // W21-S1 (AC2; L2-M4-W21 D1, D2, D11) — the upgrade panel sits after the status notice and before the
  // Containers hint, and follows the live agent version with no reload.
  it("W21-S1 — the host page's upgrade panel: placed after the notice, following the live version", () => {
    const factory = fakeClientFactory();
    const view = render(
      <SessionProvider initialMe={{ ...VIEWER, role: "admin", centralVersion: CENTRAL }}>
        <FleetProvider hosts={[makeHost(HOST, { status: "unknown", agentVersion: null })]} centrifugoUrl={URL} createClient={factory.createClient}>
          <HostSummary host={makeHost(HOST, { status: "unknown", agentVersion: null })} />
        </FleetProvider>
      </SessionProvider>,
    );
    const client = only(factory.clients);
    const version = (agentVersion: string): void =>
      act(() => client.subOn(eventsChannel(HOST)).emit("publication", { data: { ...hostStatusData(HOST, "online"), agentVersion } }));
    const follows = (a: Element | null, b: Element | null): boolean => a !== null && b !== null && (a.compareDocumentPosition(b) & Node.DOCUMENT_POSITION_FOLLOWING) !== 0;
    const panel = (): HTMLElement | null => view.queryByTestId("upgrade-panel");
    const hint = view.container.querySelector(".hint-panel");

    expect([panel()?.getAttribute("data-state"), follows(view.getByTestId("host-state"), panel()), follows(panel(), hint)]).toEqual(["unknown", true, true]);
    version("v0.0.1");
    expect(panel()?.getAttribute("data-state")).toBe("differs");
    version(CENTRAL);
    expect(panel()).toBeNull();
  });

  // W24-U2 (L2-M5-W24, AC4; D11, D12) — the host page asks for the admin list once, whatever the version
  // does, and only where a panel shows. Central's own agent gets none; a failed read leaves M4's steps open.
  it("W24-U2 — the host page reads the admin list once and shows the one command, its reason, or no panel", async () => {
    const enrollment = { url: "https://192.0.2.10:8443", pin: `sha256//${"B".repeat(43)}=`, problem: "" };
    const list = (hostId: string, protection = ""): Response =>
      Response.json({
        version: 1,
        hosts: [{ hostId, name: "n", description: "", state: "active", holdsOwnKey: true, protected: protection, identityIssuedAt: "2026-12-01T00:00:00Z", token: null, actions: ["edit"], cliHint: "", rotation: null }],
        tokenTtlSeconds: 3600,
        enrollment,
      });
    const down = (): Response => Response.json({ version: 1, error: "issuer_unavailable", message: "The issuer service does not answer.", changed: false }, { status: 503 });
    type Role = Me["role"];
    const rows: [why: string, role: Role, version: string, reply: () => Response, reads: number, panel: boolean, open: boolean | null, words: string][] = [
      ["an admin", "admin", "v0.0.1", () => list(HOST), 1, true, false, upgradeCommand({ ...enrollment, hostId: HOST })],
      ["a viewer", "viewer", "v0.0.1", () => list(HOST), 0, false, null, ""],
      ["an equal version", "admin", CENTRAL, () => list(HOST), 0, false, null, ""],
      ["central's own agent", "admin", "v0.0.1", () => list(HOST, "central_agent"), 1, false, null, ""],
      ["the issuer down", "admin", "v0.0.1", down, 1, true, true, "The issuer service does not answer."],
      ["not in the list", "admin", "v0.0.1", () => list(OTHER), 1, true, true, "This host is not in the list."],
    ];
    for (const [why, role, version, reply, reads, shown, open, words] of rows) {
      const urls: string[] = [];
      vi.stubGlobal("fetch", vi.fn((url: string) => (urls.push(url), url === "/api/admin/hosts" ? Promise.resolve(reply()) : new Promise<Response>(() => undefined))));
      const page = (agentVersion: string): React.JSX.Element => (
        <SessionProvider initialMe={{ ...VIEWER, role, centralVersion: CENTRAL }}>
          <HostSummary host={makeHost(HOST, { agentVersion })} />
        </SessionProvider>
      );
      const view = render(page(version));
      const settle = (): Promise<void> => act(async () => new Promise((resolve) => setTimeout(resolve, 0)));
      const asked = (): number => urls.filter((url) => url === "/api/admin/hosts").length;
      await settle();
      const panel = view.queryByTestId("upgrade-panel");
      expect([asked(), panel !== null, panel?.querySelector("details")?.open ?? null], why).toEqual([reads, shown, open]);
      expect(panel?.textContent ?? "", why).toContain(words);
      if (reads === 1) {
        for (const next of ["v0.0.2", CENTRAL, "v0.0.3"]) view.rerender(page(next));
        await settle();
        expect([asked(), view.queryByTestId("upgrade-panel") !== null], `${why}, after version changes`).toEqual([1, shown]);
      }
      view.unmount();
    }
  });

  // W20-S2 (AC1, AC3; D7, D10, D12) — every role reads the Agent row; only an admin gets the badge.
  it("W20-S2 — a non-admin sees the Agent row and no badge", () => {
    const view = render(
      <SessionProvider initialMe={{ ...VIEWER, centralVersion: CENTRAL }}>
        <HostSummary host={makeHost(HOST, { agentVersion: "v0.1.0" })} />
      </SessionProvider>,
    );
    expect([view.getByTestId("host-agent-version").textContent, view.queryByTestId("agent-version-badge")]).toEqual(["v0.1.0", null]);
  });
});
