import { act, fireEvent, render, screen, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

vi.mock("next/navigation", () => ({ usePathname: () => "/", useRouter: () => ({ push: () => undefined, replace: () => undefined, refresh: () => undefined }) }));

import type { Host } from "@/lib/api/types";
import { eventsChannel } from "@/lib/centrifuge/channel";
import { fakeClientFactory, only } from "@/lib/centrifuge/fake";
import { hostStatusData, makeHost } from "@/lib/fleet/fixtures";
import { FleetProvider } from "@/lib/fleet/FleetProvider";
import { SessionProvider } from "@/lib/session";

import { CommandPalette } from "./CommandPalette";

const PLACEHOLDER = "Search hosts and screens";
const URL = "ws://127.0.0.1:8000/connection/websocket";

afterEach(() => {
  vi.unstubAllEnvs();
  vi.unstubAllGlobals();
});

/** The open palette inside the providers it reads, as `AppShell` mounts it, opened as an admin. */
const palette = (hosts: Host[], live: Partial<{ centrifugoUrl: string; createClient: ReturnType<typeof fakeClientFactory>["createClient"] }> = {}): React.JSX.Element => (
  <SessionProvider initialMe={{ username: "admin", displayName: "admin", email: "", role: "admin" }}>
    <FleetProvider hosts={hosts} {...live}>
      <CommandPalette open onClose={() => undefined} />
    </FleetProvider>
  </SessionProvider>
);

/** Every listed label, in order; the palette renders through a portal into `document.body`. */
const labels = (): string[] => [...document.body.querySelectorAll(".palette__item .t-body-strong")].map((label) => label.textContent ?? "");

/** One host row's status words and its dot's accessible label. */
function read(label: string): { words: string; dot: string | null } {
  const row = [...document.body.querySelectorAll<HTMLElement>(".palette__item")].find((item) => item.querySelector(".t-body-strong")?.textContent === label);
  if (row === undefined) throw new Error(`no row for ${label}`);
  const inside = within(row);
  return { words: inside.getByTestId("host-status").textContent ?? "", dot: inside.getByRole("img").getAttribute("aria-label") };
}

/** The labels Quick Open lists for `query`, opened as an admin so the admin screens would show if offered. */
function listed(query: string): string[] {
  const view = render(palette([makeHost("host_01", { name: "Local Docker host" })]));
  const input = screen.getByPlaceholderText(PLACEHOLDER);
  act(() => {
    fireEvent.change(input, { target: { value: query } });
  });
  const shown = labels();
  view.unmount();
  return shown;
}

describe("Quick Open", () => {
  // W03-Q1 (L1-M4-W03 AC7; design §6.8 step 5) — the Overview and History (🔶22, L1-M9-W22) are wired,
  // so Quick Open offers them with the switch off, and Hosts & Agents to an admin (L2 🔶19, L2-M5-W23);
  // every roadmap destination stays unlisted, because a result that answers not-found is worse than
  // none. With the switch on the roadmap screens come back.
  it("W03-Q1 — with the switch off Quick Open offers an admin the wired screens, and no roadmap destination", () => {
    const off: [query: string, labels: string[]][] = [
      ["", ["Local Docker host", "Overview", "History", "Hosts & Agents", "Settings"]],
      ["agents", ["Hosts & Agents"]],
      ["overview", ["Overview"]],
      ["events", []],
      ["history", ["History"]],
      ["combined", []],
      ["audit", []],
    ];
    for (const [query, labels] of off) expect(listed(query), `switch off, ${JSON.stringify(query)}`).toEqual(labels);

    vi.stubEnv("NEXT_PUBLIC_ROADMAP_UI", "on");
    const on: [query: string, labels: string[]][] = [
      ["", ["Local Docker host", "Overview", "Combined Logs", "Events", "History", "Hosts & Agents"]],
      ["events", ["Events"]],
      ["history", ["History"]],
      ["combined", ["Combined Logs"]],
    ];
    for (const [query, labels] of on) expect(listed(query), `switch on, ${JSON.stringify(query)}`).toEqual(labels);
  });

  // W06-Q1 (AC1, AC2; scope §3.5.6, design §6.8) — every host the provider holds is listed, in its
  // order and before the screens, with a shape-changing dot and its words: never colour alone.
  it("W06-Q1 — every host is listed with its dot and its words, in provider order", () => {
    const fleet = [
      makeHost("alpha", { name: "alpha" }),
      makeHost("bravo", { name: "bravo", status: "degraded", reasons: ["heartbeat_late", "clock_skew"] }),
      makeHost("charlie", { name: "charlie", status: "offline" }),
      makeHost("delta", { name: "delta", status: "unknown" }),
    ];
    render(palette(fleet));
    expect(labels().slice(0, 5), "provider order, hosts before screens").toEqual(["alpha", "bravo", "charlie", "delta", "Overview"]);
    const rows: [label: string, words: string, dot: string][] = [
      ["alpha", "Online", "Online"],
      ["bravo", "Degraded · heartbeat late, clock skew", "Degraded: heartbeat late, clock skew"],
      ["charlie", "Offline", "Offline"],
      ["delta", "Unknown", "Unknown"],
    ];
    for (const [label, words, dot] of rows) expect(read(label), label).toEqual({ words, dot });
  });

  // W06-Q2 (AC1, AC3; scope §4) — container search across hosts is L3, so the placeholder names
  // only what Quick Open indexes.
  it("W06-Q2 — the placeholder names hosts and screens and no longer mentions containers", () => {
    render(palette([makeHost("host_01")]));
    const placeholder = within(screen.getByRole("dialog", { name: "Quick Open" })).getByRole("textbox").getAttribute("placeholder");
    expect(placeholder).toBe(PLACEHOLDER);
    expect(placeholder).not.toMatch(/container/i);
  });

  // W06-Q3 (AC2; D3, D6; closes `L1-M4-W01` R6) — an open palette follows the provider: a host_status
  // publication re-words a row, a new hosts prop drops one, and the palette adds no client or fetch.
  it("W06-Q3 — rows follow the provider while open, and the palette fetches nothing", () => {
    const fetchStub = vi.fn(() => new Promise<Response>(() => undefined));
    vi.stubGlobal("fetch", fetchStub);
    const factory = fakeClientFactory();
    const h1 = makeHost("host_01", { name: "Primary" });
    const h2 = makeHost("host_02", { name: "Secondary" });
    const live = { centrifugoUrl: URL, createClient: factory.createClient };
    const view = render(palette([h1, h2], live));
    const client = only(factory.clients);
    for (const h of [h1, h2]) act(() => client.subOn(eventsChannel(h.hostId)).emit("subscribed", { wasRecovering: false }));
    const fetched = fetchStub.mock.calls.length;
    const publish = (data: unknown): void => act(() => client.subOn(eventsChannel(h2.hostId)).emit("publication", { data }));

    publish(hostStatusData(h2.hostId, "degraded", ["heartbeat_late"]));
    expect(read("Secondary")).toEqual({ words: "Degraded · heartbeat late", dot: "Degraded: heartbeat late" });
    publish(hostStatusData(h2.hostId, "offline"));
    expect(read("Secondary")).toEqual({ words: "Offline", dot: "Offline" });
    expect(fetchStub.mock.calls, "a publication fetches nothing").toHaveLength(fetched);
    expect(factory.clients, "the palette opens no client of its own").toHaveLength(1);

    view.rerender(palette([h1], live));
    expect(labels(), "the dropped host leaves the open palette").toEqual(["Primary", "Overview", "History", "Hosts & Agents", "Settings"]);
  });
});
