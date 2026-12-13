import { act, render, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

vi.mock("next/navigation", () => ({ usePathname: () => "/hosts/host_01", useRouter: () => ({ push: () => undefined, replace: () => undefined }) }));

import { eventsChannel } from "@/lib/centrifuge/channel";
import { fakeClientFactory, only } from "@/lib/centrifuge/fake";
import { connection } from "@/lib/connection";
import { hostStatusData, makeHost } from "@/lib/fleet/fixtures";
import { FleetProvider } from "@/lib/fleet/FleetProvider";
import type { HostStatusReasonType, HostStatusValueType } from "@/types/envelopes";
import { hostStatusText } from "@/ui/feedback";

import { HostSummary } from "./HostSummary";
import type { FetchArchived } from "./RemovedContainers";

const HOST = "host_01";
const OTHER = "host_02";
const URL = "ws://127.0.0.1:8000/connection/websocket";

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
      <FleetProvider hosts={[makeHost(HOST, { status: "unknown" }), makeHost(OTHER, { status: "unknown" })]} centrifugoUrl={URL} createClient={factory.createClient}>
        <HostSummary host={makeHost(HOST, { status: "unknown" })} />
      </FleetProvider>,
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

    const fallback = render(<HostSummary host={makeHost(HOST, { status: "offline" })} />);
    expect(fallback.container.querySelector('[data-testid="host-state"]')?.getAttribute("data-status"), "no provider: the server Host").toBe("offline");
    expect(fallback.container.querySelector('[data-testid="host-state"] [role="status"]')).not.toBeNull();
  });

  // W10-T4 (AC2) — the host page's states H2, H3 and H4-empty (spec §6.1), per status, with no provider
  // (the server Host decides): its words and hooks, and an icon beside the status word.
  it("W10-T4 — the host page renders per status with the containers hint, About, Removed-empty and the notice", async () => {
    const empty: FetchArchived = async () => ({ ok: true, value: [] });
    const statuses: [HostStatusValueType, HostStatusReasonType[]][] = [["online", []], ["degraded", ["heartbeat_late"]], ["offline", []], ["unknown", []]];
    for (const [status, reasons] of statuses) {
      const view = render(<HostSummary host={makeHost(HOST, { status, reasons, description: "Build runners" })} fetchArchived={empty} />);
      expect([view.getByTestId("host-name").textContent, view.queryAllByText("Build runners").length > 0], status).toEqual([`Host ${HOST}`, true]);
      expect([view.queryByText("Containers"), view.queryByText("Select one on the left to see its logs and stats")].every((el) => el !== null), status).toBe(true);
      expect([view.queryByText("About this host") !== null, view.container.querySelector("dd.mono")?.textContent], status).toEqual([true, HOST]);
      await waitFor(() => expect(view.getByTestId("removed-containers").getAttribute("data-state"), status).toBe("empty"));
      expect(view.getByText("Containers removed from this host appear here while their history is kept.")).toBeTruthy();

      const notice = view.container.querySelector('[data-testid="host-state"] [role="status"]');
      if (status === "online") expect(view.queryByTestId("host-state"), status).toBeNull();
      else expect([notice?.querySelector("svg") !== null, notice?.textContent?.startsWith(hostStatusText({ status, reasons }))], status).toEqual([true, true]);
      view.unmount();
    }
  });
});
