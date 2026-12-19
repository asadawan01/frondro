import { fireEvent, render } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const redirect = vi.fn((path: string) => {
  // The real redirect throws `NEXT_REDIRECT` to unwind the render (spec L1-M4-W04 §7 F1).
  throw new Error(`NEXT_REDIRECT:${path}`);
});
vi.mock("next/navigation", () => ({ redirect: (path: string) => redirect(path), usePathname: () => "/hosts/host_01", useRouter: () => ({ push: () => undefined, replace: () => undefined }) }));

import { containerView } from "@/features/containers/view";
import { HostColumnView } from "@/features/hosts/HostColumn";
import { HostSummary } from "@/features/hosts/HostSummary";
import { makeHost } from "@/lib/fleet/fixtures";
import { SessionProvider } from "@/lib/session";

import AppError from "../error";
import RootNotFound from "../not-found";
import HostDetailError from "./hosts/[hostId]/error";
import ShellNotFound from "./not-found";
import IndexRoute from "./page";

beforeEach(() => {
  vi.stubEnv("NEXT_PUBLIC_ROADMAP_UI", "");
});

afterEach(() => {
  redirect.mockClear();
  vi.unstubAllEnvs();
  vi.unstubAllGlobals();
});

describe("the fleet Overview is home", () => {
  // W04-L1 (AC1, AC2; D5) — `/` lands on the Overview whatever the switch says and asks the backend
  // nothing, so no host list can change where it goes. MVP D12 sent the switch-off row to the first
  // host: that is the row that can regress.
  it("W04-L1 — / redirects to /overview with the switch off and on, and makes no backend request", () => {
    for (const value of ["", "on"]) {
      vi.stubEnv("NEXT_PUBLIC_ROADMAP_UI", value);
      const fetchStub = vi.fn(async () => new Response('{"version":1,"hosts":[{"hostId":"host_01"}]}', { status: 200 }));
      vi.stubGlobal("fetch", fetchStub);

      expect(() => IndexRoute(), `switch "${value}"`).toThrow("NEXT_REDIRECT:/overview");
      expect(redirect.mock.calls, `switch "${value}"`).toEqual([["/overview"]]);
      expect(fetchStub, `switch "${value}": no backend request`).not.toHaveBeenCalled();
      redirect.mockClear();
    }
  });

  // W04-L2 (AC1, AC3; D1, D4) — every rendered way back goes to `/overview`, the root not-found
  // included. The empty `a[href="/"]` check catches a sibling link left on `/`.
  it("W04-L2 — the Hosts crumb and all three Back links point to /overview, and nothing links /", () => {
    const rows = [
      { name: "root not-found", link: "Back to Overview", node: <RootNotFound /> },
      { name: "shell not-found", link: "Back to Overview", node: <ShellNotFound /> },
      {
        // `L1-M5-W07` D3: the not_found region moved with the column into the sidebar.
        name: "HostColumn not_found",
        link: "Back to Overview",
        node: <HostColumnView hostId="host_01" hostName="Local Docker host" view={containerView(404, { version: 1, error: "host_not_found" })} onHosts={() => undefined} />,
      },
      {
        // `L2-M4-W20` D11: the version badge reads the session, as the app shell always provides.
        name: "HostSummary crumb",
        link: "Hosts",
        node: (
          <SessionProvider initialMe={{ username: "viewer", displayName: "viewer", email: "", role: "viewer" }}>
            <HostSummary host={makeHost("host_01")} />
          </SessionProvider>
        ),
      },
    ];

    for (const row of rows) {
      const view = render(row.node);
      expect(view.getByRole("link", { name: row.link }).getAttribute("href"), row.name).toBe("/overview");
      expect(view.container.querySelectorAll('a[href="/"]'), row.name).toHaveLength(0);
      view.unmount();
    }
  });

  // W10-T5 (AC2) — the states N1, N2 and E1 (spec §6.1): each keeps its words, its icon and its way on.
  it("W10-T5 — both not-found pages and the host error render their title, body, icon and way on", () => {
    const retry = vi.fn();
    const gone = ["There’s nothing at this address", "The host or container may have been removed, or the link is incomplete."];
    const rows = [
      { name: "root not-found", node: <RootNotFound />, words: gone, toolbar: null, retries: false },
      { name: "shell not-found", node: <ShellNotFound />, words: gone, toolbar: "Not found", retries: false },
      { name: "host error", node: <HostDetailError error={new Error("render")} retry={retry} />, words: ["This page couldn’t be shown", "Something failed while showing it. The container list is unaffected."], toolbar: null, retries: true },
    ];
    for (const row of rows) {
      const view = render(row.node);
      const at = (selector: string): string | undefined => view.container.querySelector(selector)?.textContent?.trim();
      expect([at(".empty__title"), at(".empty__body"), view.container.querySelector(".empty > svg") !== null], row.name).toEqual([...row.words, true]);
      if (row.toolbar !== null) expect(view.getByText(row.toolbar), row.name).toBeTruthy();
      if (row.retries) fireEvent.click(view.getByRole("button", { name: "Try Again" }));
      else expect(view.getByRole("link", { name: "Back to Overview" }).getAttribute("href"), row.name).toBe("/overview");
      view.unmount();
    }
    expect(retry).toHaveBeenCalledTimes(1);
  });
});

describe("owner hotfix 2026-11-30: the app-wide error boundary", () => {
  // HOTFIX-menu — `app/error.tsx` catches a render error in the shell (the sidebar's menu crash
  // reached Next's built-in "This page couldn't load"). It keeps the app's own look: the empty
  // state's title, body and icon, with Try Again (retry once) and Reload.
  it("HOTFIX-menu — the root error screen says what happened, retries once on Try Again and offers Reload", () => {
    const retry = vi.fn();
    const view = render(<AppError error={new Error("render")} retry={retry} />);
    const at = (selector: string): string | undefined => view.container.querySelector(selector)?.textContent?.trim();
    expect([at(".empty__title"), at(".empty__body"), view.container.querySelector(".empty > svg") !== null]).toEqual([
      "This page couldn’t be shown",
      "Something failed while showing it. Try again, or reload the page.",
      true,
    ]);
    expect(view.getAllByRole("button").map((b) => b.textContent)).toEqual(["Try Again", "Reload"]);
    fireEvent.click(view.getByRole("button", { name: "Try Again" }));
    expect(retry).toHaveBeenCalledTimes(1);
  });
});
