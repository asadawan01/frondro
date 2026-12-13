import { fireEvent, render, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

const replace = vi.fn();
const refresh = vi.fn();
vi.mock("next/navigation", () => ({ useRouter: () => ({ replace, refresh, push: () => undefined }) }));

import { SessionProvider } from "@/lib/session";

import { LoginPage } from "./LoginPage";

const PASSWORD = "dev-only-admin-password";

function jsonResponse(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });
}

function mount(): ReturnType<typeof render> {
  return render(
    <SessionProvider initialMe={null}>
      <LoginPage />
    </SessionProvider>,
  );
}

afterEach(() => {
  replace.mockReset();
  vi.unstubAllEnvs();
  vi.unstubAllGlobals();
});

describe("LoginPage", () => {
  // B1 (ported from LoginForm.test.tsx T3) — the 🔶6 closure at the browser edge, now behind
  // the copied screen: the only request is to the **relative**, same-origin `/api/auth/login`
  // relay with the Content-Type the backend demands (415 otherwise). A 200 navigates; a 401
  // reports inline and stays put. The credential never reaches the DOM or browser storage —
  // invariant 2 at its smallest scale, and the reason the fields are read at submit rather than
  // serialized into the markup. The 200 lands straight on `/overview` in one `replace` (L1-M4-W04 D3).
  it("B1 — posts to the relative /api/auth/login relay, navigates on 200 and reports 401 inline", async () => {
    const fetchStub = vi.fn(async () => jsonResponse(200, { version: 1, user: { username: "admin" } }));
    vi.stubGlobal("fetch", fetchStub);

    const view = mount();
    fireEvent.change(view.getByLabelText("Username"), { target: { value: "admin" } });
    fireEvent.change(view.getByLabelText("Password"), { target: { value: PASSWORD } });
    fireEvent.submit(view.getByTestId("login-form"));

    await waitFor(() => expect(replace).toHaveBeenCalledWith("/overview"));
    const [url, init] = fetchStub.mock.calls[0] as unknown as [string, RequestInit];
    expect(url).toBe("/api/auth/login");
    expect(url).not.toMatch(/^https?:|:\d{2,5}/);
    expect(new Headers(init.headers).get("content-type")).toBe("application/json");
    expect(JSON.parse(String(init.body))).toEqual({ username: "admin", password: PASSWORD });

    expect(document.body.innerHTML).not.toContain(PASSWORD);
    const stored = Object.keys(window.localStorage).map((key) => window.localStorage.getItem(key) ?? "");
    expect(stored.join("|")).not.toContain(PASSWORD);
    view.unmount();

    vi.stubGlobal(
      "fetch",
      vi.fn(async () => jsonResponse(401, { version: 1, error: "invalid_credentials" })),
    );
    const rejected = mount();
    fireEvent.change(rejected.getByLabelText("Username"), { target: { value: "admin" } });
    fireEvent.change(rejected.getByLabelText("Password"), { target: { value: "wrong" } });
    fireEvent.submit(rejected.getByTestId("login-form"));

    await waitFor(() => expect((rejected.getByTestId("login-error").textContent ?? "").trim().length).toBeGreaterThan(0));
    expect(rejected.getByTestId("login-error").getAttribute("role")).toBe("alert");
    expect(replace, "a rejected sign-in must not navigate").toHaveBeenCalledTimes(1);
  });

  // B2 (ported from T11) — regression, MVP-M2-W01 M1 drill 2026-09-17. Every other assertion
  // here runs against a hydrated form, so none of them can see the unhydrated path: if the
  // client runtime has not attached, the browser submits natively and the HTML default method
  // is GET, which puts the password in the query string and from there into history, the
  // `Referer` header and every access log. The rendered form must carry `method="post"` on its
  // own, independent of any handler.
  it("B2 — declares method=post so a submit before hydration cannot leak the credential", () => {
    const view = mount();
    const form = view.getByTestId("login-form");

    expect(form.getAttribute("method")).toBe("post");
    // No `action`: a pre-hydration POST hits /login itself and fails harmlessly, rather than
    // form-encoding the credential to the JSON-only relay (which would 415 and log the body).
    expect(form.hasAttribute("action")).toBe(false);
    expect((form as HTMLFormElement).method).toBe("post");
  });

  // W10-T1 (AC2, AC3) — the sign-in states L1–L4 the restyle designs (spec §6.1), in one walk.
  it("W10-T1 — idle, ready, busy and error render with their words, hooks and cues", async () => {
    vi.stubEnv("NEXT_PUBLIC_ROADMAP_UI", "");
    let answer: (response: Response) => void = () => undefined;
    const deferred = (): Promise<Response> =>
      new Promise<Response>((resolve) => {
        answer = resolve;
      });
    vi.stubGlobal("fetch", vi.fn(deferred));
    const view = mount();
    const button = (): HTMLButtonElement => view.container.querySelector<HTMLButtonElement>('button[type="submit"]') ?? fail("no submit button");
    const password = view.getByLabelText("Password") as HTMLInputElement;

    expect([button().disabled, view.getByTestId("login-error").textContent]).toEqual([true, ""]);
    expect([view.queryByText(/Continue with Single Sign-On/), view.queryByText(/Prototype accounts/)]).toEqual([null, null]);
    fireEvent.change(view.getByLabelText("Username"), { target: { value: "admin" } });
    expect(button().disabled, "username alone").toBe(true);
    fireEvent.change(password, { target: { value: "typed-secret-w10" } });
    expect(button().disabled, "both fields").toBe(false);

    fireEvent.submit(view.getByTestId("login-form"));
    await waitFor(() => expect(button().textContent).toBe("Signing In…"));
    expect([button().disabled, button().querySelector("svg.spin") !== null]).toEqual([true, true]);

    answer(jsonResponse(401, { version: 1, error: "invalid_credentials" }));
    const error = view.getByTestId("login-error");
    await waitFor(() => expect(error.textContent).toBe("That username or password isn’t right."));
    expect(error.getAttribute("role")).toBe("alert");
    expect(view.container.querySelector(".login__fields")?.classList.contains("is-invalid")).toBe(true);
    expect([password.value, (view.getByLabelText("Username") as HTMLInputElement).value, button().disabled]).toEqual(["", "admin", true]);
    expect(view.container.querySelector(".login__card")?.classList.contains("is-shaking")).toBe(true);
    expect(document.body.innerHTML).not.toContain("typed-secret-w10");
    expect(replace).not.toHaveBeenCalled();
  });

  // W10-T2 (AC3) — D1: a 5xx and a network failure read exactly as a 401; the restyle adds no error state.
  it("W10-T2 — a 503 or a failed fetch shows the 401 sentence and nothing else", async () => {
    const rows: [string, () => Promise<Response>][] = [
      ["503", async () => jsonResponse(503, { version: 1, error: "unavailable" })],
      ["network", async () => Promise.reject(new TypeError("Failed to fetch"))],
    ];
    for (const [label, respond] of rows) {
      vi.stubGlobal("fetch", vi.fn(respond));
      const view = mount();
      fireEvent.change(view.getByLabelText("Username"), { target: { value: "admin" } });
      fireEvent.change(view.getByLabelText("Password"), { target: { value: "secret" } });
      fireEvent.submit(view.getByTestId("login-form"));
      await waitFor(() => expect(view.getByTestId("login-error").textContent, label).toBe("That username or password isn’t right."));
      expect(view.getAllByRole("alert").map((a) => a.textContent), label).toEqual(["That username or password isn’t right."]);
      view.unmount();
    }
    expect(replace).not.toHaveBeenCalled();
  });

  // W13-T3 (`L2-M3-W13` AC2; D7) — the sign-in card's mark is 72 px.
  // L2-M3-W15 D6: one drawing at every size (🔶14 answer 2).
  it("W13-T3 — the card's AppIcon is 72 px with the fern mark", () => {
    const view = mount();
    const icon = view.container.querySelector<HTMLElement>(".login__card .app-icon");
    expect([icon?.style.width, icon?.querySelector("svg")?.getAttribute("viewBox")]).toEqual(["72px", "1255 1266 1824 1824"]);
  });

  // W15-T3 (`L2-M3-W15` AC4; D1, D14) — the heading's value is pinned, and every rendered text and attribute is scanned.
  it("W15-T3 — the sign-in card says \"Sign in to frondro\" with its icon, and nothing rendered says Porthole", () => {
    const view = mount();
    expect(view.getByRole("heading", { level: 1 }).textContent).toBe("Sign in to frondro");
    const card = view.container.querySelector<HTMLElement>(".login__card") ?? fail("no .login__card");
    expect(within(card).getByRole("img", { name: "frondro icon" })).toBeTruthy();
    expect(saysPorthole(view.container)).toEqual([]);
  });
});

/** Every viewer-visible string under `root` (text and attribute values) that names the old product (D14). */
function saysPorthole(root: HTMLElement): string[] {
  const seen = [root.textContent ?? "", ...[...root.querySelectorAll("*")].flatMap((el) => [...el.attributes].map((a) => `${el.localName}[${a.name}]=${a.value}`))];
  return seen.filter((s) => /porthole/i.test(s));
}

function fail(message: string): never {
  throw new Error(message);
}
