"use client";

/**
 * The sidebar's resize handle (`L1-M5-W07`, 🔶15 option (a)): a hand-rolled, focusable window
 * splitter on the sidebar's right edge — no component library (design §6.8).
 *
 * APG window splitter (spec §7 F1): `role="separator"`, vertical, labelled, `aria-controls` the
 * sidebar, with `aria-valuemin/-max/-now` in px. ArrowLeft/ArrowRight step 16 px, Home is the
 * minimum and End the effective maximum; Up/Down and Enter are not bound — `Ctrl/Cmd+\` already
 * owns collapse (D13). Double-click resets to the default. Every result is clamped to
 * [240, min(480, ⌊0.4·innerWidth⌋)], and narrowing the window never rewrites the stored value:
 * rendering clamps it, so widening the window again restores the preference (D13).
 *
 * D11: the markup never carries the width as layout — the column reads `--sidebar-w` on `<html>`,
 * written here imperatively and by the pre-paint script. The only width-bearing markup is
 * `aria-value*`, read through `useStore`'s server snapshot so that the server and hydration
 * renders both say 300 and the stored value arrives right after hydration (§7 F2).
 *
 * D15: keys and double-click write the store and the property at once; a drag writes only the
 * property on each move and the store once when it ends — `pointerup`, `pointercancel` or
 * `lostpointercapture`, idempotently. During a drag `html[data-sidebar-resizing]` turns the
 * column transition off (D14). Invariant 5: one in-flight pointer record and one `resize`
 * listener per mounted handle, removed on unmount — nothing grows per event.
 */

import { useEffect, useRef, useState, useSyncExternalStore, type KeyboardEvent, type PointerEvent } from "react";

import { applySidebarWidth, clampSidebarWidth, SIDEBAR_WIDTH, sidebarMaxWidth } from "@/lib/sidebarWidth";
import { SIDEBAR_DEFAULTS, sidebarPrefs, useStore } from "@/lib/store";

const subscribeResize = (onChange: () => void): (() => void) => {
  window.addEventListener("resize", onChange);
  return () => window.removeEventListener("resize", onChange);
};
const viewportWidth = (): number => window.innerWidth;
/** The server knows no window: `null` renders the default and the 480 px ceiling. */
const noViewport = (): null => null;

function commit(px: number): void {
  sidebarPrefs.set({ width: px });
  applySidebarWidth(px);
}

const endResizing = (): void => {
  delete document.documentElement.dataset.sidebarResizing;
};

type Drag = { x: number; width: number; last: number };

export function SidebarResizer(): React.JSX.Element {
  const viewport = useSyncExternalStore(subscribeResize, viewportWidth, noViewport);
  const stored = useStore(sidebarPrefs, SIDEBAR_DEFAULTS).width;
  // The drag's latest width, for `aria-valuenow`; the ref is what the handlers read.
  const [dragging, setDragging] = useState<number | null>(null);
  const drag = useRef<Drag | null>(null);

  const max = viewport === null ? SIDEBAR_WIDTH.max : sidebarMaxWidth(viewport);
  const now = dragging ?? (viewport === null ? SIDEBAR_WIDTH.default : clampSidebarWidth(stored, viewport));

  // Unmounted mid-drag (the hotkey collapses the sidebar): the transition must not stay off.
  useEffect(() => endResizing, []);

  const onPointerDown = (e: PointerEvent<HTMLDivElement>): void => {
    if (e.button !== 0) return;
    e.preventDefault();
    // jsdom has no pointer capture (§7 F7).
    e.currentTarget.setPointerCapture?.(e.pointerId);
    drag.current = { x: e.clientX, width: now, last: now };
    document.documentElement.dataset.sidebarResizing = "";
  };

  const onPointerMove = (e: PointerEvent<HTMLDivElement>): void => {
    const d = drag.current;
    if (d === null) return;
    d.last = clampSidebarWidth(d.width + e.clientX - d.x, window.innerWidth);
    setDragging(d.last);
    applySidebarWidth(d.last);
  };

  const onPointerEnd = (): void => {
    const d = drag.current;
    if (d === null) return;
    drag.current = null;
    commit(d.last);
    setDragging(null);
    endResizing();
  };

  const onKeyDown = (e: KeyboardEvent<HTMLDivElement>): void => {
    const vw = window.innerWidth;
    let next: number;
    switch (e.key) {
      case "ArrowRight":
        next = clampSidebarWidth(now + SIDEBAR_WIDTH.step, vw);
        break;
      case "ArrowLeft":
        next = clampSidebarWidth(now - SIDEBAR_WIDTH.step, vw);
        break;
      case "Home":
        next = SIDEBAR_WIDTH.min;
        break;
      case "End":
        next = sidebarMaxWidth(vw);
        break;
      default:
        return;
    }
    e.preventDefault();
    commit(next);
  };

  return (
    <div
      className="sidebar__resize"
      role="separator"
      aria-orientation="vertical"
      aria-label="Resize sidebar"
      aria-controls="sidebar"
      aria-valuemin={SIDEBAR_WIDTH.min}
      aria-valuemax={max}
      aria-valuenow={now}
      tabIndex={0}
      onPointerDown={onPointerDown}
      onPointerMove={onPointerMove}
      onPointerUp={onPointerEnd}
      onPointerCancel={onPointerEnd}
      onLostPointerCapture={onPointerEnd}
      onKeyDown={onKeyDown}
      onDoubleClick={() => commit(clampSidebarWidth(SIDEBAR_WIDTH.default, window.innerWidth))}
    />
  );
}
