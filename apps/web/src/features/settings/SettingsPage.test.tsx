import { act, fireEvent, render, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

vi.mock("next/navigation", () => ({ usePathname: () => "/settings", useRouter: () => ({ push: () => undefined, replace: () => undefined, refresh: () => undefined }) }));

import { SessionProvider } from "@/lib/session";
import { prefs } from "@/lib/store";
import type { Role } from "@/types/api";

import { SettingsPage } from "./SettingsPage";

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("SettingsPage", () => {
  // W09-S1 (L1-M5-W09 AC5, AC4; D10, D11) — "Show date" ships on, persists in `porthole.prefs`,
  // follows Show timestamps' lead, and the preview — the formatter's third caller — drops the date
  // run with it. The fresh module's store is the shipped default, so no pref is set first.
  it("W09-S1 — the Show date switch is on by default, removes the preview's date when turned off, persists, and is disabled while timestamps are off", async () => {
    const view = render(
      <SessionProvider initialMe={{ username: "admin", displayName: "admin", email: "", role: "viewer" }}>
        <SettingsPage defaultBufferMax={50_000} />
      </SessionProvider>,
    );
    const toggle = view.getByRole("switch", { name: "Show date" });
    const times = (): HTMLElement[] => [...view.container.querySelectorAll<HTMLElement>(".ins-sample__time")];
    expect(toggle.getAttribute("aria-checked"), "on by default").toBe("true");
    expect(times()).toHaveLength(3);
    for (const time of times()) expect(time.querySelector(".ins-sample__date")?.textContent).toMatch(/^\d{4}-\d{2}-\d{2} $/);

    fireEvent.click(toggle);
    expect(prefs.get().showDate).toBe(false);
    expect((JSON.parse(localStorage.getItem("porthole.prefs") ?? "{}") as { showDate?: boolean }).showDate, "persisted with the other preferences").toBe(false);
    expect(view.container.querySelector(".ins-sample__date"), "the preview drops the date").toBeNull();
    for (const time of times()) expect(time.textContent).toMatch(/^\d{2}:\d{2}:\d{2}\.\d{3}$/);

    await act(async () => {
      prefs.set({ showTimestamps: false });
    });
    expect(view.getByRole("switch", { name: "Show date" }).hasAttribute("disabled"), "no timestamp, no date to show").toBe(true);
  });

  // W16-S1 (AC2; D3, scope §3.5.10), extended by L1-M9-W21 (AC6; scope §3.5.11) and by L2-M2-W03
  // (AC2, AC3; D2, D16) — MCP ACCESS, ARCHIVE STATUS and METRICS STATUS are rendered only for
  // `can("admin")`: a viewer or an operator gets none of them and no request to an admin relay; an
  // admin gets all three, each relay once, METRICS STATUS directly after ARCHIVE STATUS.
  it("W16-S1 — only an admin sees MCP ACCESS, ARCHIVE STATUS and METRICS STATUS, and only an admin's page calls the admin relays", async () => {
    const failing = ["/api/admin/archive/status", "/api/admin/metrics/status"];
    for (const role of ["viewer", "operator", "admin"] satisfies Role[]) {
      const urls: string[] = [];
      vi.stubGlobal(
        "fetch",
        vi.fn(async (url: string) => {
          urls.push(url);
          const body = failing.includes(url) ? { version: 1, error: "internal_error" } : { version: 1, mcpEnabled: false, tokens: [] };
          return new Response(JSON.stringify(body), { status: failing.includes(url) ? 500 : 200, headers: { "content-type": "application/json" } });
        }),
      );
      const view = render(
        <SessionProvider initialMe={{ username: role, displayName: role, email: "", role }}>
          <SettingsPage defaultBufferMax={50_000} />
        </SessionProvider>,
      );
      if (role === "admin") {
        await view.findByText("No tokens yet.");
        await view.findByText("The archive status could not be loaded.");
        await view.findByText("The metrics status could not be loaded.");
        expect(view.getByRole("heading", { name: "MCP ACCESS" })).toBeTruthy();
        const archive = view.getByRole("heading", { name: "ARCHIVE STATUS" });
        const metrics = view.getByRole("heading", { name: "METRICS STATUS" });
        expect(archive.closest("section")?.nextElementSibling, "METRICS STATUS directly after ARCHIVE STATUS").toBe(metrics.closest("section"));
        expect([...urls].sort()).toEqual(["/api/admin/archive/status", "/api/admin/mcp-tokens", "/api/admin/metrics/status"]);
      } else {
        await waitFor(() => expect(view.getByRole("heading", { name: "ABOUT" })).toBeTruthy());
        expect(view.queryByRole("heading", { name: "MCP ACCESS" }), role).toBeNull();
        expect(view.queryByRole("heading", { name: "ARCHIVE STATUS" }), role).toBeNull();
        expect(view.queryByRole("heading", { name: "METRICS STATUS" }), role).toBeNull();
        expect(urls.filter((url) => url.includes("/api/admin/")), role).toEqual([]);
      }
      view.unmount();
    }
  });

  // ABOUT's Version is the server's build version from the session, as the Overview's header shows it.
  it("ABOUT shows the server's version as it is sent, and a dash when there is none", () => {
    for (const [centralVersion, want] of [["v0.2.0-3-gabc1234", "v0.2.0-3-gabc1234"], ["dev", "dev"], [undefined, "—"]] as const) {
      const view = render(
        <SessionProvider initialMe={{ username: "viewer", displayName: "viewer", email: "", role: "viewer", ...(centralVersion === undefined ? {} : { centralVersion }) }}>
          <SettingsPage defaultBufferMax={50_000} />
        </SessionProvider>,
      );
      expect(view.getByText("Version").nextElementSibling?.textContent, String(centralVersion)).toBe(want);
      view.unmount();
    }
  });

  // W12-R8 (L2-M3-W12 AC2, AC3; D1, D5, D11) — the role's lede and badge, the Appearance radiogroup
  // with a Paper and a Graphite pane per option, and the shortcuts sheet keep their words and hooks.
  it("W12-R8 — each role's lede and badge, the appearance thumbnails, and the shortcuts sheet", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => new Response(JSON.stringify({ version: 1, error: "internal_error" }), { status: 500, headers: { "content-type": "application/json" } })));
    const ledes = { admin: "How this browser shows things. MCP access, the archive status and the metrics status, below, come from the server.", other: "How this browser shows things. Nothing here changes what other people see." };
    for (const [role, badge] of [["viewer", "Viewer"], ["operator", "Operator"], ["admin", "Administrator"]] as const) {
      const view = render(
        <SessionProvider initialMe={{ username: role, displayName: role, email: "", role }}>
          <SettingsPage defaultBufferMax={50_000} />
        </SessionProvider>,
      );
      expect([view.container.querySelector(".page__lede")?.textContent, view.container.querySelector(".ins-account .badge")?.textContent], role).toEqual([role === "admin" ? ledes.admin : ledes.other, badge]);
      view.unmount();
    }

    const view = render(
      <SessionProvider initialMe={{ username: "viewer", displayName: "viewer", email: "", role: "viewer" }}>
        <SettingsPage defaultBufferMax={50_000} />
      </SessionProvider>,
    );
    const group = view.getByRole("radiogroup", { name: "Appearance" });
    const radios = within(group).getAllByRole("radio");
    expect(radios.map((r) => [r.textContent, r.getAttribute("aria-checked")])).toEqual([["Automatic", "true"], ["Light", "false"], ["Dark", "false"]]);
    const panes = (r: HTMLElement): string[] => [...r.querySelectorAll(".ins-thumb > .ins-thumb__pane")].map((p) => [...p.classList].filter((c) => c.startsWith("ins-thumb__pane--")).join(" "));
    expect(radios.map(panes)).toEqual([["ins-thumb__pane--light", "ins-thumb__pane--dark ins-thumb__pane--half"], ["ins-thumb__pane--light"], ["ins-thumb__pane--dark"]]);
    fireEvent.click(within(group).getByRole("radio", { name: "Dark" }));
    expect([within(group).getByRole("radio", { name: "Dark" }).getAttribute("aria-checked"), document.documentElement.dataset.theme]).toEqual(["true", "dark"]);
    fireEvent.click(within(group).getByRole("radio", { name: "Automatic" }));
    expect(document.documentElement.dataset.theme).toBeUndefined();

    fireEvent.click(view.getByRole("button", { name: "Keyboard shortcuts" }));
    const sheet = view.getByRole("dialog", { name: "Keyboard shortcuts" });
    expect([...sheet.querySelectorAll("dt")].map((dt) => dt.textContent)).toEqual(["Quick Open", "Toggle sidebar", "Find in logs", "Pause or resume", "Jump to latest", "Clear filter"]);
    expect([...sheet.querySelectorAll("dd")].every((dd) => dd.querySelector("kbd") !== null)).toBe(true);
    fireEvent.click(within(sheet).getByRole("button", { name: "Done" }));
    expect(view.queryByRole("dialog", { name: "Keyboard shortcuts" })).toBeNull();
  });
});
