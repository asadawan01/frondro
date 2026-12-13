import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import { act, fireEvent, render } from "@testing-library/react";
import { hydrateRoot, type Root } from "react-dom/client";
import { renderToString } from "react-dom/server";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { clampSidebarWidth, SIDEBAR_WIDTH, SIDEBAR_WIDTH_KEY, SIDEBAR_WIDTH_PREPAINT } from "@/lib/sidebarWidth";
import { sidebarPrefs } from "@/lib/store";

import { SidebarResizer } from "./SidebarResizer";

const here = dirname(fileURLToPath(import.meta.url));
const html = document.documentElement;

/** jsdom's `innerWidth` is a replaceable property (spec §7 F7); its default is 1024. */
const setViewport = (px: number): void => {
  Object.defineProperty(window, "innerWidth", { configurable: true, writable: true, value: px });
};
const applied = (): string => html.style.getPropertyValue("--sidebar-w");
const stored = (): string | null => localStorage.getItem(SIDEBAR_WIDTH_KEY);

function mount(): { handle: HTMLElement; read: () => { now: string | null; stored: string | null; applied: string } } {
  const view = render(<SidebarResizer />);
  const handle = view.getByRole("separator", { name: "Resize sidebar" });
  return { handle, read: () => ({ now: handle.getAttribute("aria-valuenow"), stored: stored(), applied: applied() }) };
}

// The store and the custom property are module and document state shared across cases (§7).
beforeEach(() => {
  sidebarPrefs.set({ width: SIDEBAR_WIDTH.default });
  localStorage.clear();
  html.style.removeProperty("--sidebar-w");
  setViewport(1440);
});

afterEach(() => {
  setViewport(1024);
  vi.restoreAllMocks();
});

describe("the sidebar's resize handle", () => {
  // W07-R1 (AC5; D12, D13; APG window splitter, §7 F1) — the separator is labelled and focusable;
  // every key result is clamped to [240, min(480, ⌊0.4·innerWidth⌋)] and committed to the value,
  // the store and the custom property together; a narrower window clamps the value without
  // rewriting the stored preference; and the numbers mirror the tokens CSS reads.
  it("W07-R1 — a labelled, focusable separator whose keys clamp to [240, min(480, 40 % of the window)], follows a resize without rewriting storage, and mirrors tokens.css", () => {
    const table: [viewport: number, input: unknown, out: number][] = [
      [1440, 300, 300],
      [1440, 1000, 480],
      [1000, 480, 400],
      [1440, 100, 240],
      [1440, 301.6, 302],
      [1440, "x", 300],
      [1440, NaN, 300],
      [1440, null, 300],
      [1440, undefined, 300],
      [500, 300, 240],
    ];
    for (const [viewport, input, out] of table) expect(clampSidebarWidth(input, viewport), `${String(input)} at ${String(viewport)}`).toBe(out);

    const { handle, read } = mount();
    expect([handle.getAttribute("aria-orientation"), handle.getAttribute("aria-controls"), handle.tabIndex, handle.getAttribute("aria-valuemin"), handle.getAttribute("aria-valuemax")]).toEqual(["vertical", "sidebar", 0, "240", "480"]);
    expect(read()).toEqual({ now: "300", stored: null, applied: "" });

    const steps: [key: string, px: number][] = [
      ["ArrowRight", 316],
      ["ArrowLeft", 300],
      ["Home", 240],
      ["ArrowLeft", 240],
      ["End", 480],
      ["ArrowRight", 480],
    ];
    for (const [key, px] of steps) {
      expect(fireEvent.keyDown(handle, { key }), `${key} is handled`).toBe(false);
      expect(read(), key).toEqual({ now: String(px), stored: JSON.stringify({ width: px }), applied: `${String(px)}px` });
    }
    expect(["ArrowUp", "Enter", "Tab"].map((key) => fireEvent.keyDown(handle, { key })), "unbound keys keep their default").toEqual([true, true, true]);
    expect(read().now).toBe("480");

    setViewport(1000);
    act(() => {
      window.dispatchEvent(new Event("resize"));
    });
    expect([handle.getAttribute("aria-valuemax"), read()]).toEqual(["400", { now: "400", stored: JSON.stringify({ width: 480 }), applied: "480px" }]);

    // D12's drift guard: jsdom loads no stylesheet, so the tokens are read as text (B7's approach).
    const tokens = readFileSync(join(here, "..", "styles", "tokens.css"), "utf8");
    const token = (name: string): string | undefined => new RegExp(`--sidebar-w-${name}:\\s*([^;]+);`).exec(tokens)?.[1]?.trim();
    expect([token("min"), token("default"), token("max"), token("cap")]).toEqual([`${String(SIDEBAR_WIDTH.min)}px`, `${String(SIDEBAR_WIDTH.default)}px`, `${String(SIDEBAR_WIDTH.max)}px`, `${String(Math.round(SIDEBAR_WIDTH.cap * 100))}vw`]);
  });

  // W07-R2 (AC5, AC6; D14, D15) — a drag applies the custom property on every move, clamped, and
  // writes the store exactly once when it ends; a second end changes nothing; double-click resets.
  it("W07-R2 — a drag applies each move, clamps, and stores once when it ends; a second end is inert; double-click resets", () => {
    const { handle, read } = mount();
    const writes = vi.spyOn(Storage.prototype, "setItem");

    fireEvent.pointerDown(handle, { button: 0, pointerId: 1, clientX: 300 });
    expect(html.hasAttribute("data-sidebar-resizing"), "the column transition is off for the drag").toBe(true);
    fireEvent.pointerMove(handle, { pointerId: 1, clientX: 400 });
    expect(read()).toEqual({ now: "400", stored: null, applied: "400px" });
    fireEvent.pointerMove(handle, { pointerId: 1, clientX: 900 });
    expect(read()).toEqual({ now: "480", stored: null, applied: "480px" });
    expect(writes, "no store write while dragging").not.toHaveBeenCalled();

    fireEvent.pointerUp(handle, { pointerId: 1, clientX: 900 });
    expect([read(), html.hasAttribute("data-sidebar-resizing"), writes.mock.calls.length]).toEqual([{ now: "480", stored: JSON.stringify({ width: 480 }), applied: "480px" }, false, 1]);
    fireEvent.pointerUp(handle, { pointerId: 1 });
    fireEvent.lostPointerCapture(handle, { pointerId: 1 });
    expect(writes.mock.calls.length, "ending is idempotent").toBe(1);

    fireEvent.doubleClick(handle);
    expect(read()).toEqual({ now: "300", stored: JSON.stringify({ width: 300 }), applied: "300px" });
  });

  // W07-R3 (AC6; D11, §6.4, §7 F2/F3) — whatever is stored, the server render says 300 and
  // hydrating it logs no mismatch; then the stored, clamped width shows. The pre-paint script sets
  // the custom property only from a valid stored width. `createStore` reads storage at module load,
  // so each row imports the store and the handle fresh.
  it("W07-R3 — the server render says 300 whatever is stored, hydration is clean and then shows the stored width; the pre-paint script applies only a valid one", async () => {
    for (const row of [
      { raw: JSON.stringify({ width: 400 }), after: "400", prepaint: "400px" },
      { raw: JSON.stringify({ width: "x" }), after: "300", prepaint: "" },
      { raw: "not json", after: "300", prepaint: "" },
    ]) {
      localStorage.setItem(SIDEBAR_WIDTH_KEY, row.raw);
      vi.resetModules();
      const { SidebarResizer: Fresh } = await import("./SidebarResizer");

      const markup = renderToString(<Fresh />);
      expect(markup, row.raw).toContain('aria-valuenow="300"');
      const host = document.createElement("div");
      host.innerHTML = markup;
      document.body.appendChild(host);
      const errors = vi.spyOn(console, "error");
      let root: Root | undefined;
      await act(async () => {
        root = hydrateRoot(host, <Fresh />);
        await Promise.resolve();
      });
      expect(errors, `${row.raw}: no hydration mismatch`).not.toHaveBeenCalled();
      expect(host.querySelector('[role="separator"]')?.getAttribute("aria-valuenow"), row.raw).toBe(row.after);
      act(() => root?.unmount());
      host.remove();
      errors.mockRestore();

      html.style.removeProperty("--sidebar-w");
      // The inline script, run as the browser runs it.
      new Function(SIDEBAR_WIDTH_PREPAINT)();
      expect(applied(), `${row.raw}: pre-paint`).toBe(row.prepaint);
    }
  });
});
