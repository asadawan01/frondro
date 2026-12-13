import { act, cleanup, fireEvent, render } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it } from "vitest";

import { clampThread, threadMax, threadPrefs, ThreadResizer, THREAD_WIDTH } from "./ThreadResizer";

// The owner's change of 2026-11-29 (HOTFIX: sre-thread-column-width): the thread column is resizable, within
// [280 px, min(720 px, the chat − 360 px)], by drag and by keys, and the width is kept per browser.
// jsdom lays nothing out, so the handle reads the column as 340 px and the chat as `innerWidth` (1024).

const KEY = "porthole.sre.thread";

function mount(): { handle: HTMLElement; chat: HTMLElement } {
  const { container } = render(
    <div className="sre-chat">
      <div className="sre-chat__case" />
      <ThreadResizer controls="sre-thread-column" />
      <aside id="sre-thread-column" className="sre-chat__side" />
    </div>,
  );
  const handle = container.querySelector<HTMLElement>('[role="separator"]');
  const chat = container.querySelector<HTMLElement>(".sre-chat");
  if (handle === null || chat === null) throw new Error("not rendered");
  return { handle, chat };
}

const width = (chat: HTMLElement): string => chat.style.getPropertyValue("--sre-thread-w");
const stored = (): unknown => JSON.parse(localStorage.getItem(KEY) ?? "null");

beforeEach(() => {
  localStorage.clear();
  act(() => threadPrefs.set({ width: null }));
  localStorage.clear();
});
afterEach(cleanup);

describe("ThreadResizer", () => {
  it("R1 — bounds: at least 280 px, at most 720 px, and the case keeps 360 px", () => {
    expect([threadMax(1600), threadMax(1024), threadMax(500)]).toEqual([720, 664, THREAD_WIDTH.min]);
    expect([clampThread(100, 1600), clampThread(500, 1600), clampThread(900, 1600), clampThread(700, 1024)]).toEqual([280, 500, 720, 664]);
  });

  it("R2 — a labelled vertical separator for the thread column, with its bounds and width", () => {
    const { handle } = mount();
    expect(["role", "aria-orientation", "aria-label", "aria-controls", "aria-valuemin", "aria-valuemax", "aria-valuenow", "tabindex"].map((a) => handle.getAttribute(a))).toEqual([
      "separator",
      "vertical",
      "Resize the thread",
      "sre-thread-column",
      "280",
      "664",
      "340",
      "0",
    ]);
  });

  it("R3 — keys: ArrowLeft widens, ArrowRight narrows, Home and End are the bounds; each is kept", () => {
    const { handle, chat } = mount();
    const after = (key: string): [string, unknown] => {
      act(() => {
        fireEvent.keyDown(handle, { key });
      });
      return [width(chat), stored()];
    };
    expect(after("ArrowLeft")).toEqual(["356px", { width: 356 }]);
    expect(after("ArrowRight")).toEqual(["324px", { width: 324 }]);
    expect(after("Home")).toEqual(["280px", { width: 280 }]);
    expect(after("End")).toEqual(["664px", { width: 664 }]);
    expect(fireEvent.keyDown(handle, { key: "ArrowUp" }), "unbound keys keep their default").toBe(true);
  });

  it("R4 — a drag follows the pointer within the bounds and is kept once, when it ends; a double-click resets", () => {
    const { handle, chat } = mount();
    fireEvent.pointerDown(handle, { button: 0, pointerId: 1, clientX: 500 });
    expect(chat.dataset.resizing).toBe("");
    fireEvent.pointerMove(handle, { pointerId: 1, clientX: 400 });
    expect([width(chat), stored()]).toEqual(["440px", null]);
    fireEvent.pointerMove(handle, { pointerId: 1, clientX: -500 });
    expect(width(chat)).toBe("664px");
    act(() => {
      fireEvent.pointerUp(handle, { pointerId: 1 });
    });
    expect([stored(), chat.dataset.resizing]).toEqual([{ width: 664 }, undefined]);
    act(() => {
      fireEvent.doubleClick(handle);
    });
    expect([width(chat), stored()]).toEqual(["", { width: null }]);
  });

  it("R5 — a kept width reaches the layout on mount", () => {
    act(() => threadPrefs.set({ width: 420 }));
    const { chat } = mount();
    expect(width(chat)).toBe("420px");
  });
});
