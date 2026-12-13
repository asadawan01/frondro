import { afterEach, describe, expect, it, vi } from "vitest";

const cookies = vi.fn();
const redirect = vi.fn((path: string) => {
  // The real next/navigation redirect throws to unwind the render; mirroring that is what
  // makes "no upstream fetch is attempted" a real claim rather than an accident of ordering.
  throw new Error(`NEXT_REDIRECT:${path}`);
});

vi.mock("next/headers", () => ({ cookies: () => cookies() }));
vi.mock("next/navigation", () => ({ redirect: (path: string) => redirect(path), notFound: () => undefined, useRouter: () => ({ push: () => undefined, replace: () => undefined }), usePathname: () => "/" }));

import AppLayout from "./layout";

function cookieStore(pairs: { name: string; value: string }[]): Promise<{ getAll: () => { name: string; value: string }[] }> {
  return Promise.resolve({ getAll: () => pairs });
}

afterEach(() => {
  cookies.mockReset();
  redirect.mockClear();
  vi.unstubAllGlobals();
});

describe("the authenticated segment", () => {
  // B3 (ported from app/hosts/layout.test.ts T8) — the guard moved from `app/hosts/layout.tsx`
  // to the `(app)` route group when the App Router tree was rebuilt, so the case moves with it.
  // A missing session cookie redirects before any upstream call is made; a cookie the backend
  // rejects with 401 redirects too, because the backend's 401 is the authority and the cookie
  // check is only a UX affordance (arch §4.1 :249-253); a valid session renders the shell.
  it("B3 — redirects to /login without a session and on an upstream 401, and renders otherwise", async () => {
    const fetchStub = vi.fn(async () => new Response("{}", { status: 200 }));
    vi.stubGlobal("fetch", fetchStub);

    cookies.mockReturnValue(cookieStore([]));
    await expect(AppLayout({ children: null })).rejects.toThrow("NEXT_REDIRECT:/login");
    expect(redirect).toHaveBeenCalledWith("/login");
    expect(fetchStub, "no upstream call is made without a cookie").not.toHaveBeenCalled();

    redirect.mockClear();
    cookies.mockReturnValue(cookieStore([{ name: "obs_session", value: "stale" }]));
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => new Response('{"version":1,"error":"unauthenticated"}', { status: 401 })),
    );
    await expect(AppLayout({ children: null })).rejects.toThrow("NEXT_REDIRECT:/login");
    expect(redirect).toHaveBeenCalledWith("/login");

    redirect.mockClear();
    cookies.mockReturnValue(cookieStore([{ name: "obs_session", value: "valid" }]));
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: unknown) =>
        String(url).includes("/hosts")
          ? new Response('{"version":1,"hosts":[{"hostId":"host_01","name":"Local Docker host","description":"dev"}]}', { status: 200 })
          : new Response('{"version":1,"user":{"username":"admin"}}', { status: 200 }),
      ),
    );
    const rendered = await AppLayout({ children: null });
    expect(rendered).toBeDefined();
    expect(redirect).not.toHaveBeenCalled();
    // The session and the host list arrive as plain props, resolved on the server (D4).
    const props = rendered.props as { initialMe: { username: string } | null; hosts: { hostId: string }[] };
    expect(props.initialMe?.username).toBe("admin");
    expect(props.hosts.map((host) => host.hostId)).toEqual(["host_01"]);
  });

  // T22 (`L2-M3-W05` AC1 leg 5, AC2; D19, D24) — the SRE switch is read here, once, and reaches the
  // shell only when on: with `SRE_AGENT_ADDR` unset or blank `AppShell` receives no `sreEnabled`
  // prop at all, so its props are exactly today's.
  it("W05-L1 — AppShell receives sreEnabled only while SRE_AGENT_ADDR is set", async () => {
    cookies.mockReturnValue(cookieStore([{ name: "obs_session", value: "valid" }]));
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: unknown) => (String(url).includes("/hosts") ? new Response('{"version":1,"hosts":[]}', { status: 200 }) : new Response('{"version":1,"user":{"username":"admin"}}', { status: 200 }))),
    );
    try {
      for (const value of [undefined, "  "]) {
        vi.stubEnv("SRE_AGENT_ADDR", value);
        const rendered = await AppLayout({ children: null });
        expect("sreEnabled" in (rendered.props as object), JSON.stringify(value)).toBe(false);
      }
      vi.stubEnv("SRE_AGENT_ADDR", "sre-agent:50051");
      const on = await AppLayout({ children: null });
      expect((on.props as { sreEnabled?: boolean }).sreEnabled).toBe(true);
    } finally {
      vi.unstubAllEnvs();
    }
  });
});
