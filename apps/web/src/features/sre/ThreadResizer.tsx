"use client";

/**
 * The thread column's resize handle (the owner's change of 2026-11-29, `HOTFIX: sre-thread-column-width`). It is a
 * focusable window splitter on the column's left edge, built like the sidebar's (`shell/SidebarResizer.tsx`), with no
 * component library.
 *
 * - **Accessibility:** `role="separator"`, vertical, labelled, `aria-controls` the thread column, and
 *   `aria-valuemin/-max/-now` in px.
 * - **Keys:** the handle sits on the column's left edge, so ArrowLeft widens the column and ArrowRight narrows it, by
 *   16 px. Home is the minimum and End the maximum. A double-click resets to the default (300 px below a 980 px chat,
 *   340 px from it, v0 — a 1280 px window at the default sidebar; `L2-M3-W14` D19).
 * - **Clamping at render:** the width is the viewer's preference, kept per browser (`porthole.sre.thread`), and is
 *   written imperatively as `--sre-thread-w` on `.sre-chat`. `sre.css` clamps it at render to
 *   [280 px, min(720 px, the chat's width − 360 px)], so the case column always keeps 360 px. Narrowing the window
 *   never rewrites the preference.
 * - **Dragging:** a drag writes the property on every move and the preference once, when it ends.
 *   `.sre-chat[data-resizing]` stops text selection during the drag.
 * - **Narrow chats:** below a 724 px chat (a 1024 px window at the default sidebar) the columns stack, and the handle
 *   is hidden (`sre.css`'s `sre-frame` container queries, `L2-M3-W14` D13, D19).
 */

import { useEffect, useRef, useState, type KeyboardEvent, type PointerEvent } from "react";

import { createStore, useStore } from "@/lib/store";

export const THREAD_WIDTH = { min: 280, max: 720, caseMin: 360, step: 16 } as const;

type ThreadPrefs = { width: number | null };
const NO_PREFERENCE: ThreadPrefs = { width: null };
export const threadPrefs = createStore<ThreadPrefs>("porthole.sre.thread", NO_PREFERENCE);

/** The widest the column may be in a chat this wide: 720 px, or less so that the case keeps 360 px. */
export const threadMax = (chatWidth: number): number => Math.max(THREAD_WIDTH.min, Math.min(THREAD_WIDTH.max, Math.floor(chatWidth - THREAD_WIDTH.caseMin)));
export const clampThread = (px: number, chatWidth: number): number => Math.round(Math.min(Math.max(px, THREAD_WIDTH.min), threadMax(chatWidth)));

function applyWidth(chat: HTMLElement | null, px: number | null): void {
  if (chat === null) return;
  if (px === null) chat.style.removeProperty("--sre-thread-w");
  else chat.style.setProperty("--sre-thread-w", `${String(px)}px`);
}

/** The chat (`.sre-chat`) is the handle's parent; the column is the handle's next sibling. */
const chatOf = (handle: HTMLElement | null): HTMLElement | null => handle?.parentElement ?? null;

/** What is drawn now: the column's width and the chat's, never 0 (jsdom lays nothing out). */
function measure(handle: HTMLElement | null): { side: number; chat: number } {
  const side = handle?.nextElementSibling?.getBoundingClientRect().width ?? 0;
  const chat = chatOf(handle)?.getBoundingClientRect().width ?? 0;
  return { side: side > 0 ? Math.round(side) : 340, chat: chat > 0 ? chat : window.innerWidth };
}

type Drag = { x: number; width: number; chat: number; last: number };

export function ThreadResizer({ controls }: { controls: string }): React.JSX.Element {
  const stored = useStore(threadPrefs, NO_PREFERENCE).width;
  const ref = useRef<HTMLDivElement>(null);
  const drag = useRef<Drag | null>(null);
  const [aria, setAria] = useState<{ now: number; max: number }>({ now: 340, max: THREAD_WIDTH.max });

  const chatEl = (): HTMLElement | null => chatOf(ref.current);

  // The stored preference reaches the layout, and the aria values follow what is drawn.
  useEffect(() => {
    applyWidth(chatOf(ref.current), stored);
    const { side, chat } = measure(ref.current);
    setAria({ now: side, max: threadMax(chat) });
  }, [stored]);

  // Unmounted mid-drag: text selection must not stay off.
  useEffect(() => {
    const handle = ref.current;
    return () => {
      const chat = chatOf(handle);
      if (chat !== null) delete chat.dataset.resizing;
    };
  }, []);

  const commit = (px: number | null): void => {
    threadPrefs.set({ width: px });
    applyWidth(chatEl(), px);
  };

  const onPointerDown = (e: PointerEvent<HTMLDivElement>): void => {
    if (e.button !== 0) return;
    e.preventDefault();
    // jsdom has no pointer capture.
    e.currentTarget.setPointerCapture?.(e.pointerId);
    const { side, chat } = measure(ref.current);
    drag.current = { x: e.clientX, width: side, chat, last: side };
    const el = chatEl();
    if (el !== null) el.dataset.resizing = "";
  };

  const onPointerMove = (e: PointerEvent<HTMLDivElement>): void => {
    const d = drag.current;
    if (d === null) return;
    d.last = clampThread(d.width + d.x - e.clientX, d.chat);
    applyWidth(chatEl(), d.last);
    setAria({ now: d.last, max: threadMax(d.chat) });
  };

  const onPointerEnd = (): void => {
    const d = drag.current;
    if (d === null) return;
    drag.current = null;
    commit(d.last);
    const el = chatEl();
    if (el !== null) delete el.dataset.resizing;
  };

  const onKeyDown = (e: KeyboardEvent<HTMLDivElement>): void => {
    const { side, chat } = measure(ref.current);
    let next: number;
    switch (e.key) {
      case "ArrowLeft":
        next = clampThread(side + THREAD_WIDTH.step, chat);
        break;
      case "ArrowRight":
        next = clampThread(side - THREAD_WIDTH.step, chat);
        break;
      case "Home":
        next = THREAD_WIDTH.min;
        break;
      case "End":
        next = threadMax(chat);
        break;
      default:
        return;
    }
    e.preventDefault();
    commit(next);
  };

  return (
    <div
      ref={ref}
      className="sre-chat__resize"
      role="separator"
      aria-orientation="vertical"
      aria-label="Resize the thread"
      aria-controls={controls}
      aria-valuemin={THREAD_WIDTH.min}
      aria-valuemax={aria.max}
      aria-valuenow={aria.now}
      tabIndex={0}
      onPointerDown={onPointerDown}
      onPointerMove={onPointerMove}
      onPointerUp={onPointerEnd}
      onPointerCancel={onPointerEnd}
      onLostPointerCapture={onPointerEnd}
      onKeyDown={onKeyDown}
      onDoubleClick={() => commit(null)}
    />
  );
}
