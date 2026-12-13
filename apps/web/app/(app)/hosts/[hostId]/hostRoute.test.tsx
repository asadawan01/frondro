import { fireEvent, render } from "@testing-library/react";
import { Suspense } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";

vi.mock("next/headers", () => ({ cookies: () => Promise.resolve({ getAll: () => [{ name: "obs_session", value: "valid" }] }) }));
// The real notFound throws to unwind the render; mirroring that is what lets D2/D6 be asserted.
vi.mock("next/navigation", () => ({
  notFound: () => {
    throw new Error("NEXT_NOT_FOUND");
  },
  usePathname: () => "/hosts/host_02",
  useRouter: () => ({ push: () => undefined, replace: () => undefined }),
  useSearchParams: () => new URLSearchParams(),
}));

import { ArchivedContainerPage } from "@/features/containers/ArchivedContainerPage";
import { ContainerPage, ContainerUnavailable } from "@/features/containers/ContainerPage";
import { makeHost } from "@/lib/fleet/fixtures";
import { FleetProvider } from "@/lib/fleet/FleetProvider";
import { SessionProvider } from "@/lib/session";
import { Sidebar } from "@/shell/Sidebar";

import ContainerLogsRoute from "./containers/[containerId]/page";
import HostDetailError from "./error";
import HostRouteLayout from "./layout";
import HostDetailLoading from "./loading";
import HostSummaryRoute from "./page";

const CONTAINER = "a".repeat(64);
const unavailable = (hostId: string, hostStatus: string) => ({ version: 1, error: "host_unavailable", hostId, hostStatus });
type Answer = { status: number; body: unknown };

/**
 * The backend behind `backendFetch`, answering at once by path; returns every path asked for.
 * `archived` answers `/archived-containers` when given (`L1-M9-W20` G12); a relative client URL
 * parses against a base (G15).
 */
function stubBackend(answers: { hosts: Answer; containers: Answer; archived?: Answer }): string[] {
  const seen: string[] = [];
  vi.stubGlobal(
    "fetch",
    vi.fn(async (url: string) => {
      const path = new globalThis.URL(url, "http://localhost").pathname;
      seen.push(path);
      const answer = path.endsWith("/archived-containers") && answers.archived !== undefined ? answers.archived : path.endsWith("/containers") ? answers.containers : answers.hosts;
      return new Response(JSON.stringify(answer.body), { status: answer.status, headers: { "content-type": "application/json" } });
    }),
  );
  return seen;
}

type Body = React.ReactElement<{ children: React.ReactNode }, (props: { children: React.ReactNode }) => Promise<React.JSX.Element>>;

/** The layout's `<Suspense>` child is the async `HostRouteBody`: call it as RTL cannot render it. */
function resolveBody(tree: React.JSX.Element, children: React.ReactNode): Promise<React.JSX.Element> {
  const inner = (tree.props as { children: Body }).children;
  return inner.type({ ...inner.props, children });
}

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("the host route", () => {
  // W05-R1 (AC1, AC6; scope §6.1) — the web half of "an offline host's page within 1 s": against
  // the gate's immediate 503, the layout's boundary is busy at once and holds no column
  // (`L1-M5-W07` D3), and the sidebar's column and the detail pane both show the offline state
  // with one `/containers` request and no retry. The backend half is X07 T4 (1.1 ms); a real
  // browser is M1.
  it("W05-R1 — an offline host's page renders its state within 1 s against the fail-fast 503, with no retry", async () => {
    const host = makeHost("host_02", { name: "Remote host", status: "offline" });
    const seen = stubBackend({ hosts: { status: 200, body: { version: 1, hosts: [host] } }, containers: { status: 503, body: unavailable("host_02", "offline") } });
    const params = Promise.resolve({ hostId: "host_02" });

    const t0 = performance.now();
    const tree = await HostRouteLayout({ params, children: null });
    expect([tree.type, tree.key]).toEqual([Suspense, "host_02"]);
    const pending = render(tree.props.fallback as React.ReactNode);
    expect(pending.queryByTestId("containers"), "the boundary holds no column").toBeNull();
    expect(pending.container.querySelector('.detail[aria-busy="true"]')).not.toBeNull();
    pending.unmount();

    const page = await HostSummaryRoute({ params });
    const body = await resolveBody(tree, page);
    const view = render(
      <SessionProvider initialMe={{ username: "admin", displayName: "admin", email: "", role: "viewer" }}>
        <FleetProvider hosts={[host]}>
          <Sidebar />
          {body}
        </FleetProvider>
      </SessionProvider>,
    );
    const elapsed = performance.now() - t0;

    expect(view.getByTestId("containers").getAttribute("data-state")).toBe("offline");
    expect(view.getByTestId("containers").textContent).toContain("Host disconnected");
    expect(view.container.querySelector('.detail [data-testid="host-state"]')?.getAttribute("data-status")).toBe("offline");
    expect(elapsed).toBeLessThan(1000);
    expect(seen.filter((path) => path === "/api/v1/hosts"), "the layout's list and the page's").toHaveLength(2);
    expect(seen.filter((path) => path === "/api/v1/hosts/host_02/containers"), "one agent request, no retry").toHaveLength(1);
  });

  // W05-R2 (AC4; D6, D7) — a host that cannot list its containers is not a 404: `offline`,
  // `degraded` and `error` answer `ContainerUnavailable`, never `ContainerPage`. Only a missing host
  // or a known inventory without the id is a 404. A found container gets the page with the list's
  // `Host` as the notice's fallback.
  it("W05-R2 — the container route 404s only a missing host or a known inventory without the id", async () => {
    const host = makeHost("host_02", { status: "degraded", reasons: ["heartbeat_late"] });
    const hosts = { status: 200, body: { version: 1, hosts: [host] } };
    const params = Promise.resolve({ hostId: "host_02", containerId: CONTAINER });
    const box = (containerId: string) => ({ containerId, name: "web", image: "nginx:1.27", state: "running", status: "", createdAt: null });

    for (const row of [
      { kind: "offline", containers: { status: 503, body: unavailable("host_02", "offline") } },
      { kind: "degraded", containers: { status: 503, body: unavailable("host_02", "degraded") } },
      { kind: "error", containers: { status: 502, body: { version: 1, error: "bad_gateway" } } },
    ]) {
      stubBackend({ hosts, containers: row.containers });
      const element = await ContainerLogsRoute({ params });
      const props = element.props as { view: { kind: string }; host: unknown };
      expect([element.type, props.view.kind, props.host], row.kind).toEqual([ContainerUnavailable, row.kind, host]);
    }

    for (const row of [
      { why: "host_not_found", containers: { status: 404, body: { version: 1, error: "host_not_found" } } },
      { why: "a list without the id", containers: { status: 200, body: { version: 1, containers: [box("b".repeat(64))] } } },
      { why: "an empty list", containers: { status: 200, body: { version: 1, containers: [] } } },
    ]) {
      stubBackend({ hosts, containers: row.containers });
      await expect(ContainerLogsRoute({ params }), row.why).rejects.toThrow("NEXT_NOT_FOUND");
    }

    stubBackend({ hosts, containers: { status: 200, body: { version: 1, containers: [box("b".repeat(64)), box(CONTAINER)] } } });
    const found = await ContainerLogsRoute({ params });
    const child = (found.props as { children: React.ReactElement<{ host: unknown; container: { containerId: string } }> }).children;
    expect([found.type, child.type, child.props.host, child.props.container.containerId]).toEqual([Suspense, ContainerPage, host, CONTAINER]);
  });

  // W20-R1 (AC3; L1-M9-W20 D2, D3, D8; §6.1) — the decision table. A live id never reads the archive
  // (the open path is untouched). A removed record opens archive mode whether the list lacks the id
  // or is unavailable; anything else — a record not removed, the archive off or down — is what the
  // route rendered before 🔶22: a 404 for a known list, `ContainerUnavailable` otherwise.
  it("W20-R1 — a live id reads no archive, a removed record opens archive mode from a known or unavailable list, and the rest is as before", async () => {
    const host = makeHost("host_02", { status: "degraded" });
    const hosts = { status: 200, body: { version: 1, hosts: [host] } };
    const params = Promise.resolve({ hostId: "host_02", containerId: CONTAINER });
    const box = (containerId: string) => ({ containerId, name: "web", image: "nginx:1.27", state: "running", status: "", createdAt: null });
    const REMOVED = "2027-01-12T09:00:01Z";
    const archived = (removedAt: string | null): Answer => ({ status: 200, body: { version: 1, containers: [{ id: "c".repeat(64), name: "other", image: "x", composeProject: "", composeService: "", composeNumber: 0, composeOneoff: false, createdAt: null, startedAt: null, firstArchivedAt: null, lastArchivedAt: null, removedAt: REMOVED }, { id: CONTAINER, name: "web-old", image: "nginx:1.27", composeProject: "", composeService: "", composeNumber: 0, composeOneoff: false, createdAt: null, startedAt: null, firstArchivedAt: null, lastArchivedAt: null, removedAt }] } });
    const lacking = { status: 200, body: { version: 1, containers: [box("b".repeat(64))] } };
    const offline = { status: 503, body: unavailable("host_02", "offline") };
    const down = { status: 503, body: { version: 1, error: "archive_unavailable" } };

    const seen = stubBackend({ hosts, containers: { status: 200, body: { version: 1, containers: [box(CONTAINER)] } }, archived: archived(REMOVED) });
    const live = await ContainerLogsRoute({ params });
    expect([live.type, (live.props as { children: React.ReactElement }).children.type]).toEqual([Suspense, ContainerPage]);
    expect(seen, "a live id reads no archive").not.toContain("/api/v1/hosts/host_02/archived-containers");

    for (const row of [
      { why: "a list without the id", containers: lacking },
      { why: "an empty list", containers: { status: 200, body: { version: 1, containers: [] } } },
      { why: "an offline host", containers: offline },
    ]) {
      const asked = stubBackend({ hosts, containers: row.containers, archived: archived(REMOVED) });
      const element = await ContainerLogsRoute({ params });
      const child = (element.props as { children: React.ReactElement<{ record: { id: string; removedAt: string }; host: unknown; bufferMax: unknown }> }).children;
      expect([element.type, child.type, child.props.record.id, child.props.record.removedAt, child.props.host, typeof child.props.bufferMax], row.why).toEqual([Suspense, ArchivedContainerPage, CONTAINER, REMOVED, host, "number"]);
      expect(asked, row.why).toContain("/api/v1/hosts/host_02/archived-containers");
    }

    for (const row of [
      { why: "a record that is not removed", archived: archived(null) },
      { why: "archive_disabled", archived: { status: 404, body: { version: 1, error: "archive_disabled" } } },
      { why: "archive_unavailable", archived: down },
    ]) {
      stubBackend({ hosts, containers: lacking, archived: row.archived });
      await expect(ContainerLogsRoute({ params }), row.why).rejects.toThrow("NEXT_NOT_FOUND");
    }

    for (const row of [
      { why: "offline, archive down", containers: offline, archived: down, kind: "offline" },
      { why: "degraded, record not removed", containers: { status: 503, body: unavailable("host_02", "degraded") }, archived: archived(null), kind: "degraded" },
    ]) {
      stubBackend({ hosts, containers: row.containers, archived: row.archived });
      const element = await ContainerLogsRoute({ params });
      expect([element.type, (element.props as { view: { kind: string } }).view.kind], row.why).toEqual([ContainerUnavailable, row.kind]);
    }
  });

  // W05-R3 (AC6; D2, D11) — a host a successful list does not carry is a real 404, thrown before
  // any boundary (once a fallback streams the status is fixed at 200), whatever `/containers` says.
  // A failed list is no 404: the body renders the detail. The `not_found` region and its way back
  // moved with the column into the sidebar (`L1-M5-W07` D3), pinned by B5 and W04-L2.
  it("W05-R3 — an unlisted host 404s before the boundary; a failed list falls through to the detail", async () => {
    const params = Promise.resolve({ hostId: "host_09" });
    stubBackend({ hosts: { status: 200, body: { version: 1, hosts: [makeHost("host_01")] } }, containers: { status: 503, body: unavailable("host_09", "offline") } });
    await expect(HostRouteLayout({ params, children: null })).rejects.toThrow("NEXT_NOT_FOUND");

    stubBackend({ hosts: { status: 502, body: { version: 1, error: "bad_gateway" } }, containers: { status: 404, body: { version: 1, error: "host_not_found" } } });
    const tree = await HostRouteLayout({ params, children: null });
    const view = render(await resolveBody(tree, <p>detail</p>));
    expect(view.container.querySelector(".detail")?.textContent).toBe("detail");
  });

  // W05-R4 (AC6; D3) — the two route files: the detail pane's loading state is busy, and the error
  // boundary's "Try Again" asks Next to retry exactly once.
  it("W05-R4 — loading.tsx is busy, and error.tsx's Try Again calls retry once", () => {
    const loading = render(<HostDetailLoading />);
    expect(loading.container.querySelector('[aria-busy="true"]')).not.toBeNull();
    loading.unmount();

    const retry = vi.fn();
    const failed = render(<HostDetailError error={new Error("render failed")} retry={retry} />);
    fireEvent.click(failed.getByRole("button", { name: "Try Again" }));
    expect(retry).toHaveBeenCalledTimes(1);
  });
});
