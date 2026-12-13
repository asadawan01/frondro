import { act, fireEvent, render } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// Mutable: the narrow overlay's rule depends on where a navigation lands (`L1-M5-W07` D9).
const nav = vi.hoisted(() => ({ pathname: "/settings" }));
vi.mock("next/navigation", () => ({ usePathname: () => nav.pathname, useRouter: () => ({ push: () => undefined, replace: () => undefined, refresh: () => undefined }) }));

import { HostSummary } from "@/features/hosts/HostSummary";
import { CONNECTION_TEXT, type ConnectionLabel } from "@/lib/centrifuge/state";
import { connection } from "@/lib/connection";
import { makeHost } from "@/lib/fleet/fixtures";

import { AppShell, Toolbar } from "./AppShell";

const setViewport = (px: number): void => {
  Object.defineProperty(window, "innerWidth", { configurable: true, writable: true, value: px });
};

beforeEach(() => {
  connection.reset();
  nav.pathname = "/settings";
});

afterEach(() => {
  setViewport(1024);
});

describe("the toolbar connection pill", () => {
  // W10-S1 (MVP-M4-W10 S1, AC1, AC2, D7 — not W09's S1–S12 series) — the pill spun "Not connected"
  // on every page with no log view (Settings, host summary, a container's Stats tab). It now speaks
  // the pane's words, shows only while something is in progress or wrong, and stops spinning on the
  // one state that will not recover by itself.
  it("W10-S1 — shows nothing for idle or connected, spins while in progress or degraded, and is static when disconnected", () => {
    const view = render(<Toolbar title="Settings" />);
    const pill = (): HTMLElement | null => view.container.querySelector<HTMLElement>('[role="status"]');
    const rows: { label: ConnectionLabel; cls: string | null; spin: boolean }[] = [
      { label: "idle", cls: null, spin: false },
      { label: "connecting", cls: "conn--warn", spin: true },
      { label: "connected", cls: null, spin: false },
      { label: "reconnecting", cls: "conn--warn", spin: true },
      { label: "recovering", cls: "conn--warn", spin: true },
      { label: "degraded", cls: "conn--error", spin: true },
      { label: "disconnected", cls: "conn--error", spin: false },
    ];
    for (const row of rows) {
      act(() => connection.set(row.label));
      if (row.cls === null) {
        expect(pill(), row.label).toBeNull();
        continue;
      }
      expect(pill()?.className, row.label).toBe(`conn ${row.cls}`);
      expect(pill()?.querySelector(".spin") !== null, row.label).toBe(row.spin);
      expect(pill()?.textContent, row.label).toBe(CONNECTION_TEXT[row.label]);
    }

    const quiet = render(<Toolbar title="Logs" quiet />);
    expect(quiet.container.querySelector('[role="status"]'), "a quiet toolbar leaves the pill to its neighbour").toBeNull();

    act(() => connection.reset());
    expect(pill(), "reset() is idle").toBeNull();
  });
});

describe("the window frame", () => {
  const HOST = makeHost("host_01");
  const HOSTS = [HOST, makeHost("host_02")];
  const ME = { username: "admin", displayName: "admin", email: "", role: "viewer" as const };

  // W07-S1 (AC7; D9, D10) — the shell is kept: Ctrl/Cmd+\ and a host page's own "Toggle sidebar"
  // both toggle collapse, and the width handle exists only while expanded. Under 860 px the
  // sidebar collapses on mount and closes on navigation — except an arrival at a host's own page,
  // which keeps the overlay open on that host's column.
  it("W07-S1 — collapse by hotkey and by the host page's toggle; under 860 px it collapses on mount and closes on navigation except arriving at a host's page", () => {
    const shell = (): React.JSX.Element => (
      <AppShell initialMe={ME} hosts={HOSTS}>
        <HostSummary host={HOST} />
      </AppShell>
    );
    const at = (view: ReturnType<typeof render>, pathname: string): void => {
      nav.pathname = pathname;
      view.rerender(shell());
    };

    setViewport(1200);
    nav.pathname = "/hosts/host_01";
    const wide = render(shell());
    const collapsed = (view: ReturnType<typeof render>): boolean => view.container.querySelector(".app")?.classList.contains("is-collapsed") ?? false;
    const handle = (view: ReturnType<typeof render>): HTMLElement | null => view.queryByRole("separator", { name: "Resize sidebar" });
    expect([collapsed(wide), handle(wide) !== null]).toEqual([false, true]);
    fireEvent.keyDown(window, { key: "\\", ctrlKey: true });
    expect([collapsed(wide), handle(wide)], "Ctrl+\\ collapses, and the handle goes with it").toEqual([true, null]);
    fireEvent.click(wide.getByRole("button", { name: "Toggle sidebar" }));
    expect([collapsed(wide), handle(wide) !== null], "the host page's own toggle (D10)").toEqual([false, true]);
    wide.unmount();

    setViewport(800);
    const narrow = render(shell());
    expect(collapsed(narrow), "collapsed on mount").toBe(true);
    const open = (): void => {
      fireEvent.click(narrow.getByRole("button", { name: "Toggle sidebar" }));
      expect(collapsed(narrow)).toBe(false);
    };
    open();
    at(narrow, "/hosts/host_01/containers/" + "a".repeat(64));
    expect(collapsed(narrow), "choosing a container closes the overlay").toBe(true);
    open();
    at(narrow, "/hosts/host_02");
    expect(collapsed(narrow), "arriving at a host's own page keeps it open (D9)").toBe(false);
    at(narrow, "/overview");
    expect(collapsed(narrow), "any other navigation closes it").toBe(true);
  });

  // W08-K1 (`L2-M3-W08` AC4; D6) — the v0 restyle keeps the app's keys: Ctrl/Cmd+K toggles Quick Open,
  // and v0's Ctrl/Cmd+B is not ported (it neither collapses the sidebar nor opens anything).
  it("W08-K1 — Ctrl/Cmd+K toggles Quick Open, and Ctrl/Cmd+B is not bound", () => {
    setViewport(1200);
    const view = render(
      <AppShell initialMe={ME} hosts={HOSTS}>
        <p>page</p>
      </AppShell>,
    );
    const palette = (): HTMLElement | null => view.queryByRole("dialog", { name: "Quick Open" });
    const collapsed = (): boolean => view.container.querySelector(".app")?.classList.contains("is-collapsed") ?? false;
    for (const mod of ["ctrlKey", "metaKey"] as const) {
      fireEvent.keyDown(window, { key: "k", [mod]: true });
      expect(palette(), `${mod}+K opens`).not.toBeNull();
      fireEvent.keyDown(window, { key: "k", [mod]: true });
      expect(palette(), `${mod}+K again closes`).toBeNull();
      fireEvent.keyDown(window, { key: "b", [mod]: true });
      expect([collapsed(), palette()], `${mod}+B is unbound`).toEqual([false, null]);
    }
  });
});
