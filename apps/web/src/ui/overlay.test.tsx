import { act, fireEvent, render, screen } from "@testing-library/react";
import { useRef, useState } from "react";
import { describe, expect, it, vi } from "vitest";

import { useHotkey } from "@/lib/hooks";

import { Menu, MenuItem, Sheet, SidePanel } from "./overlay";

function Focus({ open, withRef }: { open: boolean; withRef: boolean }): React.JSX.Element {
  const trigger = useRef<HTMLButtonElement>(null);
  return (
    <>
      <button ref={trigger}>Trigger</button>
      <button>Outside</button>
      <SidePanel open={open} onClose={() => {}} label="Panel" returnFocusRef={withRef ? trigger : undefined}>
        <button>First</button>
        <button>Middle</button>
        <button disabled>Disabled</button>
        <div hidden>
          <button>Hidden</button>
        </div>
      </SidePanel>
    </>
  );
}

const button = (name: string): HTMLElement => screen.getByRole("button", { name, hidden: true });

describe("the side panel and the overlay stack (L2-M3-W14)", () => {
  // W14-O1 (AC2; D9) — a modal dialog that takes focus, wraps Tab past disabled and hidden controls,
  // pulls stray focus back while it is the top layer, and gives focus back to its trigger on close.
  it("W14-O1 — focus moves in, wraps, is guarded and returns to the trigger", () => {
    const { rerender } = render(<Focus open={false} withRef />);
    button("Trigger").focus();
    rerender(<Focus open withRef />);
    const dialog = screen.getByRole("dialog", { name: "Panel" });
    expect([dialog.getAttribute("aria-modal"), document.activeElement]).toEqual(["true", dialog]);

    button("Middle").focus();
    fireEvent.keyDown(button("Middle"), { key: "Tab" });
    expect(document.activeElement).toBe(button("First"));
    fireEvent.keyDown(button("First"), { key: "Tab", shiftKey: true });
    expect(document.activeElement).toBe(button("Middle"));

    button("Outside").focus();
    expect(document.activeElement).toBe(button("Middle"));

    rerender(<Focus open={false} withRef />);
    expect([screen.queryByRole("dialog"), document.activeElement]).toEqual([null, button("Trigger")]);

    // With no returnFocusRef, focus goes back where it was when the panel opened.
    button("Outside").focus();
    rerender(<Focus open withRef={false} />);
    rerender(<Focus open={false} withRef={false} />);
    expect(document.activeElement).toBe(button("Outside"));
  });

  // W14-O2 (AC2; D8, D9) — Escape closes only the top layer, the panel takes focus back when a sheet
  // over it closes, and the scrim (never the panel) closes it; a lone Sheet still closes on Escape.
  it("W14-O2 — Escape closes the top layer first; the scrim closes the panel", () => {
    const closePanel = vi.fn();
    const closeSheet = vi.fn();
    function Stack(): React.JSX.Element {
      const [sheet, setSheet] = useState(false);
      return (
        <SidePanel open onClose={closePanel} label="Panel">
          <button onClick={() => setSheet(true)}>Open sheet</button>
          <Sheet
            open={sheet}
            onClose={() => {
              closeSheet();
              setSheet(false);
            }}
            title="Over"
          >
            <button>In sheet</button>
          </Sheet>
        </SidePanel>
      );
    }
    const { unmount } = render(<Stack />);
    button("Open sheet").focus();
    fireEvent.click(button("Open sheet"));
    button("In sheet").focus();
    expect(document.activeElement).toBe(button("In sheet"));

    act(() => {
      fireEvent.keyDown(window, { key: "Escape" });
    });
    expect([closeSheet.mock.calls.length, closePanel.mock.calls.length]).toEqual([1, 0]);
    expect(screen.queryByRole("dialog", { name: "Over" })).toBeNull();
    expect(document.activeElement).toBe(button("Open sheet"));

    fireEvent.keyDown(window, { key: "Escape" });
    expect([closeSheet.mock.calls.length, closePanel.mock.calls.length]).toEqual([1, 1]);

    fireEvent.mouseDown(screen.getByRole("dialog", { name: "Panel" }));
    expect(closePanel).toHaveBeenCalledTimes(1);
    const scrim = document.querySelector(".scrim--side");
    expect(scrim).not.toBeNull();
    if (scrim !== null) fireEvent.mouseDown(scrim);
    expect(closePanel).toHaveBeenCalledTimes(2);
    unmount();

    const lone = vi.fn();
    render(
      <Sheet open onClose={lone} title="Lone">
        <p>Body</p>
      </Sheet>,
    );
    fireEvent.keyDown(window, { key: "Escape" });
    expect(lone).toHaveBeenCalledTimes(1);
  });

  // W14-O3 (AC2; D10) — the page's shortcuts neither fire nor prevent the key while a panel is open.
  it("W14-O3 — page hotkeys pause while the panel is open", () => {
    const onK = vi.fn();
    const onEnd = vi.fn();
    function Keys({ open }: { open: boolean }): React.JSX.Element {
      useHotkey((e) => e.ctrlKey && e.key === "k", onK);
      useHotkey((e) => e.key === "End", onEnd);
      return (
        <SidePanel open={open} onClose={() => {}} label="Panel">
          <textarea aria-label="Message" />
        </SidePanel>
      );
    }
    const press = (): boolean[] => [fireEvent.keyDown(window, { key: "k", ctrlKey: true }), fireEvent.keyDown(window, { key: "End" })];
    const { rerender } = render(<Keys open={false} />);
    expect(press()).toEqual([false, false]);
    expect([onK.mock.calls.length, onEnd.mock.calls.length]).toEqual([1, 1]);

    rerender(<Keys open />);
    expect(press()).toEqual([true, true]);
    expect([onK.mock.calls.length, onEnd.mock.calls.length]).toEqual([1, 1]);

    rerender(<Keys open={false} />);
    expect(press()).toEqual([false, false]);
    expect([onK.mock.calls.length, onEnd.mock.calls.length]).toEqual([2, 2]);
  });
});

/** jsdom runs no animations. This stands in: each element has one running animation until `finish`. */
function stubAnimations(): { finish: () => Promise<void>; restore: () => void } {
  const pending: (() => void)[] = [];
  Object.defineProperty(Element.prototype, "getAnimations", {
    configurable: true,
    value: () => {
      let done = (): void => {};
      const finished = new Promise<void>((resolve) => {
        done = resolve;
      });
      pending.push(done);
      return [{ finished } as unknown as Animation];
    },
  });
  return {
    finish: () =>
      act(async () => {
        pending.splice(0).forEach((done) => done());
        await new Promise((resolve) => setTimeout(resolve, 0));
      }),
    restore: () => {
      Reflect.deleteProperty(Element.prototype, "getAnimations");
    },
  };
}

describe("owner hotfix 2026-12-01: a closed side panel slides out before it goes", () => {
  // HOTFIX-slide — the panel slid in from the right, but on close (its X, Escape, a press on the
  // scrim) it vanished at once. SidePanel returned null as soon as `open` turned false, so nothing
  // was left to animate. Now it stays, inert and marked as leaving, until the scrim's fade-out and
  // the panel's slide-out both finish. Focus is back on the trigger from the start of the slide.
  it("HOTFIX-slide — closed, it stays inert and leaving until both animations finish; a reopen mid-slide keeps it", async () => {
    const animations = stubAnimations();
    try {
      const state = (): unknown[] => {
        const scrim = document.querySelector(".scrim--side");
        return [scrim?.className, scrim?.hasAttribute("inert"), scrim?.querySelector(".side-panel")?.className];
      };
      const { rerender } = render(<Focus open={false} withRef />);
      rerender(<Focus open withRef />);
      expect(state()).toEqual(["scrim scrim--side", false, "side-panel"]);

      rerender(<Focus open={false} withRef />);
      expect([...state(), document.activeElement]).toEqual(["scrim scrim--side scrim--leaving", true, "side-panel side-panel--leaving", button("Trigger")]);

      // A reopen mid-slide takes the same panel back; the cancelled slide-out's end does not remove it.
      rerender(<Focus open withRef />);
      await animations.finish();
      expect(state()).toEqual(["scrim scrim--side", false, "side-panel"]);

      rerender(<Focus open={false} withRef />);
      expect(state()[2]).toBe("side-panel side-panel--leaving");
      await animations.finish();
      expect(state()).toEqual([undefined, undefined, undefined]);
    } finally {
      animations.restore();
    }
  });
});

describe("owner hotfix 2026-11-30: a Menu opens on any press of its trigger, and the trigger toggles it", () => {
  // HOTFIX-menu — `Menu` read `e.currentTarget` inside its `setAnchor` updater. React runs an
  // updater during the click only while the menu has no pending update; on a fresh mount, or after
  // any close (the trigger's own press, Escape, a press elsewhere, an item chosen), it runs at
  // render, after React has set `currentTarget` back to null. The TypeError took the whole app down
  // to Next's "This page couldn't load". The capture-phase outside press also fired for the trigger,
  // so a press on an open menu's trigger closed it and the click reopened it.
  // `docs/issues/menu-trigger-current-target.md`.
  function Host({ tick, onSelect }: { tick: number; onSelect: () => void }): React.JSX.Element {
    return (
      <div data-tick={tick}>
        <button type="button">Elsewhere</button>
        <Menu
          placement="above"
          trigger={(props) => (
            <button type="button" {...props}>
              Admin
            </button>
          )}
        >
          <MenuItem onSelect={onSelect}>Light</MenuItem>
        </Menu>
      </div>
    );
  }
  /** A pointer press as a browser sends it: the window's capture listener sees the mousedown first. */
  const press = (el: HTMLElement): void => {
    fireEvent.mouseDown(el);
    fireEvent.mouseUp(el);
    fireEvent.click(el);
  };
  const trigger = (): HTMLElement => screen.getByRole("button", { name: "Admin" });

  it("HOTFIX-menu — no press of the trigger throws, whatever closed the menu; a press on the open menu's trigger closes it", () => {
    const rows: { name: string; settled: boolean; steps: () => void; open: boolean }[] = [
      { name: "the first press after mounting", settled: false, steps: () => press(trigger()), open: true },
      { name: "a second press on the trigger", settled: true, steps: () => [1, 2].forEach(() => press(trigger())), open: false },
      { name: "a third press on the trigger", settled: true, steps: () => [1, 2, 3].forEach(() => press(trigger())), open: true },
      { name: "two clicks with no press (Enter, Space)", settled: true, steps: () => [1, 2].forEach(() => fireEvent.click(trigger())), open: false },
      {
        name: "Escape, then the trigger",
        settled: true,
        steps: () => {
          press(trigger());
          fireEvent.keyDown(window, { key: "Escape" });
          press(trigger());
        },
        open: true,
      },
      {
        name: "a press elsewhere, then the trigger",
        settled: true,
        steps: () => {
          press(trigger());
          press(screen.getByRole("button", { name: "Elsewhere" }));
          press(trigger());
        },
        open: true,
      },
      {
        name: "an item chosen, then the trigger",
        settled: true,
        steps: () => {
          press(trigger());
          press(screen.getByRole("menuitem", { name: "Light" }));
          press(trigger());
        },
        open: true,
      },
    ];
    const errors: string[] = [];
    const onError = (e: ErrorEvent): void => {
      errors.push(String(e.error));
      e.preventDefault();
    };
    const seen: [string, boolean, string | null][] = [];
    const onSelect = vi.fn();
    window.addEventListener("error", onError);
    try {
      for (const row of rows) {
        const { rerender, unmount } = render(<Host tick={0} onSelect={onSelect} />);
        // "Settled": the menu has re-rendered with its parent since mounting, as the shell's do.
        if (row.settled) rerender(<Host tick={1} onSelect={onSelect} />);
        row.steps();
        seen.push([row.name, screen.queryByRole("menu") !== null, trigger().getAttribute("aria-expanded")]);
        unmount();
      }
    } finally {
      window.removeEventListener("error", onError);
    }
    expect(errors).toEqual([]);
    expect(seen).toEqual(rows.map((row) => [row.name, row.open, String(row.open)]));
    expect(onSelect).toHaveBeenCalledTimes(1);
  });
});
