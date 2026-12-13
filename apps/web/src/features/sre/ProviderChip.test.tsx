import { act, fireEvent, render } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { Provider, ProviderState } from "@/gen/observability/sre/v1/investigator_pb";
import { providerBody } from "@/lib/api/sreFake";

import { ProviderChip, ProviderNotes, providerNotes, useProviderStatus } from "./ProviderChip";

/** Written out, never imported: an edited `MANAGE_USAGE_URL` must fail here (D-320, G5). */
const USAGE = "https://chatgpt.com/settings/usage";
const PATH = "/api/sre/provider";
/** Written out, never imported: OpenAI's notice (scope §3.8; L2-M4-W17 D9). */
const NOTICE = "Not affiliated with or endorsed by OpenAI. ChatGPT is a trademark of OpenAI.";

const tick = (): Promise<void> => new Promise((resolve) => setTimeout(resolve, 0));
const json = (status: number, body: unknown): Response => new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });

function Harness(): React.JSX.Element {
  const view = useProviderStatus();
  return (
    <>
      <header className="toolbar">
        <ProviderChip view={view} />
      </header>
      <ProviderNotes view={view} />
    </>
  );
}

/** Mounts the harness, proves nothing renders before the one read, then answers it with `response`. */
async function show(response: Response): Promise<ReturnType<typeof render>> {
  let answer: (r: Response) => void = () => undefined;
  const fetchSpy = vi.fn<(url: string, init?: RequestInit) => Promise<Response>>(() => new Promise<Response>((resolve) => (answer = resolve)));
  vi.stubGlobal("fetch", fetchSpy);
  const view = render(<Harness />);
  expect([view.container.textContent, fetchSpy.mock.calls.map(([url, init]) => [init?.method, url])], "nothing while pending; one read").toEqual(["", [["GET", PATH]]]);
  await act(async () => {
    answer(response);
    await tick();
  });
  return view;
}

const usageAnchors = (): HTMLAnchorElement[] => [...document.querySelectorAll<HTMLAnchorElement>("a")];

beforeEach(() => {
  // G4: the store read `localStorage` once at module load; reset both.
  localStorage.clear();
  providerNotes.set({ planWelcomeSeen: false });
});

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("the provider chip", () => {
  // W06-T4 (L2-M3-W06 AC1 leg 3, AC3; D8–D12, D15) — each provider state from fixtures: an icon and
  // a word for every state (never colour alone), `detail` only as the title, Manage usage only for
  // the plan in READY (link) and PAUSED (primary), Continue with ChatGPT only for the plan's
  // sign-in, which reveals the CLI steps; an unknown state is unavailable; a failed read renders nothing.
  it("W06-T4 — renders every provider state from fixtures, and nothing while pending or failed", async () => {
    type Row = { why: string; body: unknown; kind: string; state: string; label: string; word: string | null; detail: string | null; usage: string | null; signIn: boolean };
    const plan = (state: ProviderState, detail = ""): unknown => providerBody({ provider: Provider.CHATGPT_PLAN, state, detail });
    const rows: Row[] = [
      { why: "API key ready", body: providerBody({ provider: Provider.OPENAI_API_KEY, state: ProviderState.READY }), kind: "api_key", state: "ready", label: "API key", word: null, detail: null, usage: null, signIn: false },
      { why: "API key missing", body: providerBody({ provider: Provider.OPENAI_API_KEY, state: ProviderState.UNAVAILABLE, detail: "key_missing" }), kind: "api_key", state: "unavailable", label: "API key", word: "Unavailable", detail: "key_missing", usage: null, signIn: false },
      { why: "plan ready", body: plan(ProviderState.READY), kind: "plan", state: "ready", label: "Using ChatGPT plan", word: null, detail: null, usage: "btn btn--link", signIn: false },
      { why: "plan paused", body: plan(ProviderState.PAUSED, "plan_limit"), kind: "plan", state: "paused", label: "ChatGPT plan", word: "Usage limit reached", detail: "plan_limit", usage: "btn btn--primary", signIn: false },
      { why: "plan sign-in", body: plan(ProviderState.SIGN_IN_REQUIRED, "sign_in_required: invalid_grant"), kind: "plan", state: "sign_in", label: "ChatGPT plan", word: "Sign in again", detail: "sign_in_required: invalid_grant", usage: null, signIn: true },
      { why: "plan forbidden", body: plan(ProviderState.FORBIDDEN, "forbidden"), kind: "plan", state: "forbidden", label: "ChatGPT plan", word: "Access refused", detail: "forbidden", usage: null, signIn: false },
      { why: "plan unavailable", body: plan(ProviderState.UNAVAILABLE, "unreachable"), kind: "plan", state: "unavailable", label: "ChatGPT plan", word: "Unavailable", detail: "unreachable", usage: null, signIn: false },
      // G3: raw JSON, as `toJson` throws on a number with no name.
      { why: "plan, unknown state", body: { version: 1, status: { provider: "PROVIDER_CHATGPT_PLAN", state: 9 } }, kind: "plan", state: "unavailable", label: "ChatGPT plan", word: "Unavailable", detail: null, usage: null, signIn: false },
      { why: "no provider", body: { version: 1, status: { state: "PROVIDER_STATE_READY" } }, kind: "unknown", state: "ready", label: "Model provider", word: null, detail: null, usage: null, signIn: false },
    ];
    for (const row of rows) {
      const view = await show(json(200, row.body));
      const chip = view.getByTestId("sre-provider");
      expect(
        [chip.dataset.provider, chip.dataset.state, chip.querySelector(".sre-provider__label")?.textContent, chip.querySelector(".sre-provider__state")?.textContent ?? null, chip.querySelectorAll(".badge svg").length, chip.querySelector(".badge .sre-mark") !== null, chip.getAttribute("title")],
        row.why,
        // L2-M4-W17 D8: the plan's badge has no provider icon (text only), so only its state icon.
      ).toEqual([row.kind, row.state, row.label, row.word, (row.kind === "plan" ? 0 : 1) + (row.word === null ? 0 : 1), false, row.detail]);
      expect(
        usageAnchors().map((a) => [a.className, a.getAttribute("href"), a.getAttribute("target"), a.getAttribute("rel"), a.textContent]),
        row.why,
      ).toEqual(row.usage === null ? [] : [[row.usage, USAGE, "_blank", "noopener noreferrer", "Manage usage"]]);
      const cont = view.queryByRole("button", { name: "Continue with ChatGPT" });
      expect([cont !== null, cont?.getAttribute("data-oai-siwc-button") ?? null, view.queryByTestId("sre-plan-signin")], row.why).toEqual(row.signIn ? [true, "", null] : [false, null, null]);
      if (cont !== null) {
        fireEvent.click(cont);
        const steps = view.getByTestId("sre-plan-signin");
        expect([cont.getAttribute("aria-expanded"), cont.getAttribute("aria-controls") === steps.id, [...steps.querySelectorAll("code")].map((c) => c.textContent)]).toEqual(["true", true, ["sre-agent auth login", "sre-agent auth import"]]);
      }
      view.unmount();
    }

    for (const failed of [json(503, { version: 1, error: "sre_unavailable" }), json(401, { version: 1, error: "unauthenticated" })]) {
      const view = await show(failed);
      expect([view.container.textContent, view.queryByTestId("sre-provider")], String(failed.status)).toEqual(["", null]);
      view.unmount();
    }
  });

  // W06-T5 (L2-M3-W06 AC3; D11, D14, G4) — the plan's welcome shows once per browser: Got it hides
  // it and remembers, a remount stays quiet, and the note carries no second Manage usage link. It
  // never shows for the API key or a paused plan.
  it("W06-T5 — the plan welcome shows once per browser, and only for the plan in READY", async () => {
    const ready = providerBody({ provider: Provider.CHATGPT_PLAN, state: ProviderState.READY });
    const first = await show(json(200, ready));
    const note = first.getByTestId("sre-plan-welcome");
    expect([note.querySelector("strong")?.textContent, note.textContent?.includes("Eligible usage in this app uses your ChatGPT plan. Manage usage in your ChatGPT settings."), note.querySelector("a")]).toEqual(["You’re using your ChatGPT plan", true, null]);
    expect(document.querySelectorAll(`a[href="${USAGE}"]`)).toHaveLength(1);
    fireEvent.click(first.getByRole("button", { name: "Got it" }));
    expect([first.queryByTestId("sre-plan-welcome"), localStorage.getItem("porthole.sre")]).toEqual([null, '{"planWelcomeSeen":true}']);
    first.unmount();

    const again = await show(json(200, ready));
    expect([again.queryByTestId("sre-plan-welcome"), again.getByTestId("sre-provider").dataset.state], "remounted: no note").toEqual([null, "ready"]);
    again.unmount();

    for (const body of [providerBody({ provider: Provider.OPENAI_API_KEY, state: ProviderState.READY }), providerBody({ provider: Provider.CHATGPT_PLAN, state: ProviderState.PAUSED })]) {
      providerNotes.set({ planWelcomeSeen: false });
      const view = await show(json(200, body));
      expect(view.queryByTestId("sre-plan-welcome")).toBeNull();
      view.unmount();
    }
  });

  // W17-T7 (L2-M4-W17 AC1, AC4; D8) — across every provider state, the ChatGPT mark renders only on
  // Continue with ChatGPT; the plan's badge and both notes carry none.
  it("W17-T7 — the ChatGPT mark renders only inside the Continue with ChatGPT button", async () => {
    const plan = (state: ProviderState): unknown => providerBody({ provider: Provider.CHATGPT_PLAN, state });
    const rows: [string, unknown][] = [
      ["API key ready", providerBody({ provider: Provider.OPENAI_API_KEY, state: ProviderState.READY })],
      ["API key unavailable", providerBody({ provider: Provider.OPENAI_API_KEY, state: ProviderState.UNAVAILABLE })],
      ["plan ready", plan(ProviderState.READY)],
      ["plan paused", plan(ProviderState.PAUSED)],
      ["plan sign-in", plan(ProviderState.SIGN_IN_REQUIRED)],
      ["plan forbidden", plan(ProviderState.FORBIDDEN)],
      ["plan unavailable", plan(ProviderState.UNAVAILABLE)],
      ["plan, unknown state", { version: 1, status: { provider: "PROVIDER_CHATGPT_PLAN", state: 9 } }],
      ["no provider", { version: 1, status: { state: "PROVIDER_STATE_READY" } }],
    ];
    for (const [why, body] of rows) {
      const view = await show(json(200, body));
      const cont = view.queryByRole("button", { name: "Continue with ChatGPT" });
      if (cont !== null) fireEvent.click(cont); // the steps note open too
      const marks = [...document.querySelectorAll("svg.sre-mark")];
      if (why === "plan sign-in") {
        expect(marks.map((m) => [m.closest("button")?.getAttribute("data-oai-siwc-button"), m.closest("button")?.textContent]), why).toEqual([["", "Continue with ChatGPT"]]);
      } else {
        expect(marks, why).toHaveLength(0);
      }
      const chip = view.getByTestId("sre-provider");
      if (chip.dataset.provider === "plan") expect(chip.querySelector(".badge")?.firstElementChild?.className, why).toBe("sre-provider__label");
      for (const id of ["sre-plan-welcome", "sre-plan-signin"]) {
        const note = view.queryByTestId(id);
        if (note !== null) expect(note.querySelector("svg")?.classList.contains("sre-mark"), `${why} ${id}`).toBe(false);
      }
      view.unmount();
    }
  });

  // W17-T8 (L2-M4-W17 AC1, AC4; D9) — OpenAI's notice sits under the plan's chip in every state, first,
  // and permanently; never for the API key, an unknown provider or a failed read.
  it("W17-T8 — the not-affiliated notice shows whenever the provider is the plan, and only then", async () => {
    const notices = () => [...document.querySelectorAll<HTMLElement>('[data-testid="sre-plan-notice"]')];
    const ready = providerBody({ provider: Provider.CHATGPT_PLAN, state: ProviderState.READY });
    const first = await show(json(200, ready));
    const [notice] = notices();
    expect([notices().length, notice?.textContent, notice?.querySelector("a"), notice?.querySelector("svg")]).toEqual([1, NOTICE, null, null]);
    const welcome = first.getByTestId("sre-plan-welcome");
    expect((notice as HTMLElement).compareDocumentPosition(welcome) & Node.DOCUMENT_POSITION_FOLLOWING, "notice before the welcome").toBeTruthy();
    fireEvent.click(first.getByRole("button", { name: "Got it" }));
    expect(notices().map((n) => n.textContent), "after Got it").toEqual([NOTICE]);
    first.unmount();
    const again = await show(json(200, ready)); // planWelcomeSeen is now true
    expect(notices().map((n) => n.textContent), "remounted").toEqual([NOTICE]);
    again.unmount();

    for (const state of [ProviderState.PAUSED, ProviderState.SIGN_IN_REQUIRED, ProviderState.FORBIDDEN, ProviderState.UNAVAILABLE]) {
      const view = await show(json(200, providerBody({ provider: Provider.CHATGPT_PLAN, state })));
      expect(notices().map((n) => n.textContent), String(state)).toEqual([NOTICE]);
      view.unmount();
    }
    for (const [why, response] of [
      ["API key", json(200, providerBody({ provider: Provider.OPENAI_API_KEY, state: ProviderState.READY }))],
      ["no provider", json(200, { version: 1, status: { state: "PROVIDER_STATE_READY" } })],
      ["503", json(503, { version: 1, error: "sre_unavailable" })],
      ["401", json(401, { version: 1, error: "unauthenticated" })],
    ] as const) {
      const view = await show(response);
      expect(notices(), why).toHaveLength(0);
      view.unmount();
    }
  });
});
