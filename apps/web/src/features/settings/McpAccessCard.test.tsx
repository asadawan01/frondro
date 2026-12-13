import { act, fireEvent, render, waitFor, within, type RenderResult } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

vi.mock("next/navigation", () => ({ usePathname: () => "/settings", useRouter: () => ({ push: () => undefined, replace: () => undefined, refresh: () => undefined }) }));

import type { McpToken } from "@/lib/api/types";
import { formatDateTime } from "@/lib/format";
import { SessionProvider } from "@/lib/session";
import { Toasts } from "@/ui/feedback";

import { McpAccessCard } from "./McpAccessCard";
import { COPY_UNAVAILABLE } from "./McpTokenReveal";
import { localDate } from "./mcpAccess";

const H = 3_600_000;
const DAY = 24 * H;
const SECRET = `obs_mcp_test_${"A".repeat(30)}`;
const ENDPOINT = (): string => `${window.location.origin}/api/mcp`;
const LIMIT = "20 tokens is the limit, expired ones included. Delete one to create another.";
const LABEL_RULE = "A label is 1–64 letters, digits, spaces, dots, underscores or hyphens.";

type Call = { url: string; method: string; body: Record<string, unknown> | undefined };
type Reply = (call: Call) => Response | Promise<Response>;

const json = (status: number, body: unknown): Response => new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });
const iso = (ms: number): string => new Date(ms).toISOString();
let serial = 0;
function makeToken(label: string, expiresInMs: number): McpToken {
  serial += 1;
  return { id: serial.toString(16).padStart(32, "0"), label, owner: "admin", createdAt: iso(Date.now() - DAY), expiresAt: iso(Date.now() + expiresInMs) };
}

/** Records every relay call; GET answers with `list`, everything else goes to `reply`. */
function serve(list: Response | (() => Response), reply: Reply = () => json(500, { version: 1, error: "internal_error" })): Call[] {
  const calls: Call[] = [];
  vi.stubGlobal(
    "fetch",
    vi.fn(async (url: string, init: RequestInit = {}) => {
      const call: Call = { url, method: init.method ?? "GET", body: typeof init.body === "string" ? (JSON.parse(init.body) as Record<string, unknown>) : undefined };
      calls.push(call);
      if (call.method === "GET") return typeof list === "function" ? list() : list.clone();
      return reply(call);
    }),
  );
  return calls;
}

const listOf = (tokens: McpToken[], mcpEnabled = true): Response => json(200, { version: 1, mcpEnabled, tokens });

async function mount(): Promise<RenderResult> {
  const view = render(
    <SessionProvider initialMe={{ username: "admin", displayName: "admin", email: "", role: "admin" }}>
      <McpAccessCard />
      <Toasts />
    </SessionProvider>,
  );
  await waitFor(() => expect(view.queryByText("Loading…")).toBeNull());
  return view;
}

const row = (view: RenderResult, label: string): HTMLElement => {
  const found = view.getAllByTestId("mcp-token").find((el) => el.firstElementChild?.firstChild?.textContent === label);
  if (found === undefined) throw new Error(`no row ${label}`);
  return found;
};
const rowLabels = (view: RenderResult): string[] => view.queryAllByTestId("mcp-token").map((el) => el.firstElementChild?.firstChild?.textContent ?? "");
const dialog = (view: RenderResult, name: string): HTMLElement => view.getByRole("dialog", { name });

async function openCreate(view: RenderResult, label: string): Promise<HTMLElement> {
  fireEvent.click(view.getByRole("button", { name: "Create token" }));
  const sheet = dialog(view, "Create token");
  fireEvent.change(within(sheet).getByRole("textbox"), { target: { value: label } });
  return sheet;
}

/** The text of every toast added from now on — the toast queue is module state that outlives a render. */
function watchToasts(): () => string[] {
  const added: string[] = [];
  const observer = new MutationObserver((records) => records.forEach((r) => r.addedNodes.forEach((n) => added.push(n.textContent ?? ""))));
  observer.observe(document.querySelector(".toasts") as Element, { childList: true });
  return () => added;
}

const flush = (): Promise<void> => act(async () => new Promise((resolve) => setTimeout(resolve, 0)));

function setClipboard(value: unknown): void {
  Object.defineProperty(navigator, "clipboard", { configurable: true, value });
}

/** A 201 answering the POST with the label it was sent. */
const created: Reply = (call) => json(201, { version: 1, token: { ...makeToken(String(call.body?.label), 30 * DAY), expiresAt: call.body?.expiresAt }, secret: SECRET });

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
  setClipboard(undefined);
});

describe("McpAccessCard", () => {
  // W16-C1 (AC2, AC4; D8, D18, D21) — the endpoint is this page's origin, the on/off line follows
  // `mcpEnabled` (the list loads either way), and each row shows label, owner, both times in local
  // form, and Active or Expired as a word.
  it("W16-C1 — shows the endpoint, the on/off line, and each token with its times and an Active or Expired word", async () => {
    for (const mcpEnabled of [true, false]) {
      const active = makeToken("laptop", 10 * DAY);
      const expired = makeToken("old-pc", -H);
      serve(listOf([active, expired], mcpEnabled));
      const view = await mount();
      expect(view.getByTestId("mcp-endpoint").textContent).toBe(ENDPOINT());
      const status = view.getByTestId("mcp-status").textContent ?? "";
      if (mcpEnabled) expect(status).toBe("On.");
      else expect(status).toBe("Off. Set MCP_ENABLED=true in .env on the central host, then run make up.");
      for (const [token, word] of [
        [active, "Active"],
        [expired, "Expired"],
      ] as const) {
        const text = row(view, token.label).textContent ?? "";
        for (const part of [token.owner, formatDateTime(token.createdAt), formatDateTime(token.expiresAt), word]) expect(text, `${token.label}: ${part}`).toContain(part);
      }
      view.unmount();
    }
  });

  // W16-C2 (AC3, AC4; D5, D6, D16) — Create sends one POST per click: the 30-day default, the
  // 90-day preset clamped to 2159 h, and a date at 23:59 local. Each 201 is merged; no reload.
  it("W16-C2 — create posts the default, the 90-day and a dated expiry, and merges each 201 without a second GET", async () => {
    const calls = serve(listOf([]), created);
    const view = await mount();
    const date = localDate(Date.now() + 10 * DAY);
    const [y, m, d] = date.split("-").map(Number) as [number, number, number];
    const flows: { label: string; pick: (sheet: HTMLElement) => void; expected: () => number; tolerance: number }[] = [
      { label: "default", pick: () => undefined, expected: () => Date.now() + 30 * DAY, tolerance: 5_000 },
      { label: "ninety", pick: (sheet) => fireEvent.click(within(sheet).getByRole("radio", { name: "90 days" })), expected: () => Date.now() + 2159 * H, tolerance: 5_000 },
      {
        label: "dated",
        pick: (sheet) => {
          fireEvent.click(within(sheet).getByRole("radio", { name: "Date" }));
          fireEvent.change(within(sheet).getByLabelText("Expiry date"), { target: { value: date } });
        },
        expected: () => new Date(y, m - 1, d, 23, 59).getTime(),
        tolerance: 0,
      },
    ];
    for (const flow of flows) {
      const sheet = await openCreate(view, flow.label);
      flow.pick(sheet);
      fireEvent.click(within(sheet).getByRole("button", { name: "Create" }));
      await view.findByRole("dialog", { name: "Token created" });
      const posts = calls.filter((c) => c.method === "POST");
      const sent = posts.at(-1)?.body;
      expect(sent?.label, flow.label).toBe(flow.label);
      expect(Math.abs(Date.parse(String(sent?.expiresAt)) - flow.expected()), `${flow.label}: expiresAt`).toBeLessThanOrEqual(flow.tolerance);
      fireEvent.click(view.getByRole("button", { name: "Done" }));
    }
    expect(calls.filter((c) => c.method === "POST")).toHaveLength(3);
    expect(rowLabels(view)).toEqual(["default", "ninety", "dated"]);
    expect(calls.filter((c) => c.method === "GET"), "merged, never reloaded").toHaveLength(1);
  });

  // W16-C3 (AC5; D12, D20, design §6.6) — the secret is on screen only in the reveal, which Escape
  // and the scrim cannot close; Done removes it. No console call, Storage write, history entry,
  // URL or toast ever carries it.
  it("W16-C3 — the secret is shown once: Escape and the scrim leave it, Done removes it, and nothing stores or logs it", async () => {
    const text = (arg: unknown): string => {
      try {
        return typeof arg === "string" ? arg : (JSON.stringify(arg) ?? "");
      } catch {
        return String(arg);
      }
    };
    const carries = (calls: unknown[][]): boolean => calls.some((args) => args.some((arg) => text(arg).includes(SECRET)));
    const spies = [...(["log", "info", "warn", "error", "debug"] as const).map((m) => vi.spyOn(console, m)), vi.spyOn(Storage.prototype, "setItem"), vi.spyOn(history, "pushState"), vi.spyOn(history, "replaceState")];
    setClipboard({ writeText: () => Promise.resolve() });
    serve(listOf([]), created);
    const view = await mount();
    const toasts = watchToasts();

    fireEvent.click(within(await openCreate(view, "pc")).getByRole("button", { name: "Create" }));
    const reveal = await view.findByRole("dialog", { name: "Token created" });
    expect(reveal.textContent).toContain(SECRET);
    expect(document.querySelector(".group")?.textContent, "never in the card itself").not.toContain(SECRET);

    fireEvent.keyDown(window, { key: "Escape" });
    fireEvent.mouseDown(document.querySelector(".scrim") as Element);
    expect(view.getByRole("dialog", { name: "Token created" }).textContent, "Escape and the scrim do nothing").toContain(SECRET);

    fireEvent.click(within(reveal).getByRole("button", { name: "Copy token" }));
    await waitFor(() => expect(toasts()).toEqual(["Copied"]));
    expect(window.location.href).not.toContain(SECRET);

    fireEvent.click(view.getByRole("button", { name: "Done" }));
    expect(view.queryByRole("dialog", { name: "Token created" })).toBeNull();
    expect(document.body.textContent).not.toContain(SECRET);
    expect(window.location.href).not.toContain(SECRET);
    for (const spy of spies) expect(carries(spy.mock.calls as unknown[][]), spy.getMockName()).toBe(false);
    expect(toasts().some((text) => text.includes(SECRET))).toBe(false);
  });

  // W16-C4 (AC6; D9) — one tab per confirmed client; each shows an inline and a placeholder block,
  // both with this origin's endpoint, the secret in the first only.
  it("W16-C4 — the reveal has four client tabs, each with an inline and a placeholder block carrying the endpoint", async () => {
    serve(listOf([]), created);
    const view = await mount();
    fireEvent.click(within(await openCreate(view, "pc")).getByRole("button", { name: "Create" }));
    const reveal = await view.findByRole("dialog", { name: "Token created" });
    const tabs = within(within(reveal).getByRole("radiogroup", { name: "Client" })).getAllByRole("radio");
    expect(tabs.map((tab) => tab.textContent)).toEqual(["Claude Code", "VS Code", "Codex", "Kilo Code"]);
    for (const tab of tabs) {
      fireEvent.click(tab);
      // The token block first, then the tab's two.
      const [, inline, placeholder] = [...reveal.querySelectorAll(".codeblock")].map((block) => block.textContent ?? "");
      for (const block of [inline, placeholder]) expect(block, tab.textContent ?? "").toContain(ENDPOINT());
      expect(inline, tab.textContent ?? "").toContain(SECRET);
      expect(placeholder, tab.textContent ?? "").not.toContain(SECRET);
    }
  });

  // W16-C5 (AC7; D11) — "Copied" only when the clipboard took the text; with no clipboard (plain
  // HTTP) there is no toast, the note says why, and the secret stays on screen to copy by hand.
  it("W16-C5 — copy toasts Copied only when it worked; without a clipboard it shows the note and keeps the text", async () => {
    serve(listOf([]), created);
    const view = await mount();
    const toasts = watchToasts();
    fireEvent.click(within(await openCreate(view, "pc")).getByRole("button", { name: "Create" }));
    const reveal = await view.findByRole("dialog", { name: "Token created" });

    fireEvent.click(within(reveal).getByRole("button", { name: "Copy token" }));
    await within(reveal).findByText(COPY_UNAVAILABLE);
    await flush();
    expect(toasts(), "no clipboard, no Copied").toEqual([]);
    expect(reveal.textContent).toContain(SECRET);

    const written: string[] = [];
    setClipboard({ writeText: (text: string) => (written.push(text), Promise.resolve()) });
    fireEvent.click(within(reveal).getByRole("button", { name: "Copy token" }));
    await waitFor(() => expect(toasts()).toEqual(["Copied"]));
    expect(written).toEqual([SECRET]);
  });

  // W16-C6 (AC3, AC4; D7, D16, B21 D7) — an expired row's sheet says a new date re-enables it; the
  // PATCH goes to the encoded id with a camelCase expiry measured from now; the 200 is merged.
  it("W16-C6 — change expiry on an expired token patches now + 7 days and lists it Active", async () => {
    const expired = makeToken("old-pc", -H);
    const calls = serve(listOf([expired]), (call) => json(200, { version: 1, token: { ...expired, expiresAt: call.body?.expiresAt } }));
    const view = await mount();
    fireEvent.click(within(row(view, "old-pc")).getByRole("button", { name: "Change expiry" }));
    const sheet = dialog(view, "Change expiry");
    expect(sheet.textContent).toContain("This token has expired. A new date turns it back on.");
    fireEvent.click(within(sheet).getByRole("radio", { name: "7 days" }));
    fireEvent.click(within(sheet).getByRole("button", { name: "Save" }));
    await waitFor(() => expect(view.queryByRole("dialog", { name: "Change expiry" })).toBeNull());

    const patches = calls.filter((c) => c.method === "PATCH");
    expect(patches.map((c) => [c.url, Object.keys(c.body ?? {})])).toEqual([[`/api/admin/mcp-tokens/${expired.id}`, ["expiresAt"]]]);
    const sent = String(patches[0]?.body?.expiresAt);
    expect(Math.abs(Date.parse(sent) - (Date.now() + 7 * DAY))).toBeLessThanOrEqual(5_000);
    const text = row(view, "old-pc").textContent ?? "";
    expect(text).toContain(formatDateTime(sent));
    expect(text).toContain("Active");
  });

  // W16-C7 (AC8; D13, D16) — Delete sends nothing until confirmed; the row is pending until the
  // reply, a 204 removes it, and a 404 `token_not_found` removes it with a note.
  it("W16-C7 — delete is confirmed, pending until the reply, and removes the row on 204 or 404", async () => {
    let answer: (response: Response) => void = () => undefined;
    const first = makeToken("first", DAY);
    const calls = serve(listOf([first, makeToken("second", DAY)]), (call) => (call.url.endsWith(first.id) ? new Promise<Response>((resolve) => (answer = resolve)) : json(404, { version: 1, error: "token_not_found" })));
    const view = await mount();

    fireEvent.click(within(row(view, "first")).getByRole("button", { name: "Delete" }));
    expect(calls.filter((c) => c.method === "DELETE"), "nothing before Confirm").toHaveLength(0);
    fireEvent.click(within(dialog(view, "Delete “first”?")).getByRole("button", { name: "Delete" }));
    expect(calls.filter((c) => c.method === "DELETE")).toHaveLength(1);
    const pendingRow = row(view, "first");
    expect(within(pendingRow).getByRole("button", { name: "Deleting…" }).hasAttribute("disabled")).toBe(true);
    expect(within(pendingRow).getByRole("button", { name: "Change expiry" }).hasAttribute("disabled")).toBe(true);
    await act(async () => answer(new Response(null, { status: 204 })));
    await waitFor(() => expect(rowLabels(view)).toEqual(["second"]));

    fireEvent.click(within(row(view, "second")).getByRole("button", { name: "Delete" }));
    fireEvent.click(within(dialog(view, "Delete “second”?")).getByRole("button", { name: "Delete" }));
    await waitFor(() => expect(rowLabels(view)).toEqual([]));
    expect(view.getByText("That token no longer exists.")).toBeTruthy();
  });

  // W16-C8 (AC8; D14, D15, §6.4) — each error code renders its own text inside the Create sheet;
  // a 401 offers Sign in, which signs out; a 403 is one line with no list and no actions.
  it("W16-C8 — create errors render their texts; 401 offers Sign in, 403 is one line", async () => {
    let next = json(500, {});
    serve(listOf([]), () => next);
    let view = await mount();
    const sheet = await openCreate(view, "pc");
    const rows: [Response, string][] = [
      [json(400, { version: 1, error: "invalid_label" }), LABEL_RULE],
      [json(400, { version: 1, error: "invalid_expiry" }), "The expiry must be 1 hour to 90 days from now. Check this computer’s clock."],
      [json(409, { version: 1, error: "too_many_tokens" }), LIMIT],
      [json(400, { version: 1, error: "bad_request" }), "The server could not read that request."],
      [json(500, { version: 1, error: "internal_error" }), "The server could not complete that. Try again."],
    ];
    for (const [reply, text] of rows) {
      next = reply;
      fireEvent.click(within(sheet).getByRole("button", { name: "Create" }));
      await waitFor(() => expect(within(sheet).getByRole("alert").textContent).toBe(text));
    }
    view.unmount();

    const calls = serve(json(401, { version: 1, error: "unauthenticated" }), () => json(200, {}));
    view = await mount();
    expect(view.getByRole("alert").textContent).toBe("Your session has ended. Sign in again to manage MCP tokens.");
    fireEvent.click(view.getByRole("button", { name: "Sign in" }));
    await waitFor(() => expect(calls.map((c) => `${c.method} ${c.url}`)).toContain("POST /api/auth/logout"));
    view.unmount();

    serve(json(403, { version: 1, error: "forbidden" }));
    view = await mount();
    expect(view.getByRole("alert").textContent).toBe("Only an administrator can manage MCP tokens.");
    expect(view.queryByTestId("mcp-endpoint")).toBeNull();
    expect(view.queryByRole("button", { name: "Create token" })).toBeNull();
  });

  // W16-C9 (AC8; D17) — the cap counts expired records, so Create is off at 20 with the reason.
  it("W16-C9 — Create is disabled with the limit note at 20 tokens and enabled at 19", async () => {
    for (const count of [20, 19]) {
      serve(listOf(Array.from({ length: count }, (_, i) => makeToken(`t${i}`, i % 2 === 0 ? DAY : -H))));
      const view = await mount();
      expect(view.getByRole("button", { name: "Create token" }).hasAttribute("disabled"), `${count}`).toBe(count === 20);
      expect(view.queryByText(LIMIT) !== null, `${count}`).toBe(count === 20);
      view.unmount();
    }
  });

  // W16-C10 (AC8; D23) — an invalid label is refused in the browser: the rule shows, nothing is sent.
  it("W16-C10 — a label outside the rule disables Create, shows the rule, and sends nothing", async () => {
    const calls = serve(listOf([]), created);
    const view = await mount();
    const sheet = await openCreate(view, "a/b");
    const create = within(sheet).getByRole("button", { name: "Create" });
    expect(create.hasAttribute("disabled")).toBe(true);
    expect(sheet.textContent).toContain(LABEL_RULE);
    fireEvent.click(create);
    await flush();
    expect(calls.filter((c) => c.method === "POST")).toHaveLength(0);
  });

  // W12-R10 (L2-M3-W12 AC2, AC3; D1, D15; invariant 5) — the list's quiet loading row, its error row on
  // the :has() edge's hook with Try again (one more GET, no more), and Copy URL's unavailable row.
  it("W12-R10 — loading, a failed list with Try again, and the copy-unavailable row", async () => {
    let gets = 0;
    const calls = serve(() => (++gets === 1 ? json(500, { version: 1, error: "internal_error" }) : listOf([])));
    const view = render(
      <SessionProvider initialMe={{ username: "admin", displayName: "admin", email: "", role: "admin" }}>
        <McpAccessCard />
        <Toasts />
      </SessionProvider>,
    );
    expect(view.getByText("Loading…").classList.contains("group__label") && view.getByText("Loading…").classList.contains("t-secondary")).toBe(true);
    const alert = await view.findByRole("alert");
    const row = alert.parentElement;
    expect([alert.textContent, alert.classList.contains("group__label"), row?.classList.contains("group__row")]).toEqual(["The server could not complete that. Try again.", true, true]);
    expect([row?.querySelector("button")?.textContent, view.queryByTestId("mcp-endpoint") !== null]).toEqual(["Try again", true]);
    fireEvent.click(within(row as HTMLElement).getByRole("button", { name: "Try again" }));
    expect(view.getByText("Loading…")).toBeTruthy();
    await view.findByText("No tokens yet.");
    expect(calls.filter((c) => c.method === "GET")).toHaveLength(2);

    const toasts = watchToasts();
    fireEvent.click(view.getByRole("button", { name: "Copy URL" }));
    await flush();
    const hint = view.container.querySelector(".group__row > .group__label.adm-hint--error");
    expect([hint?.textContent, toasts()]).toEqual([COPY_UNAVAILABLE, []]);
  });
});
