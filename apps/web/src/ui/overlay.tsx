"use client";

/**
 * Popover menus, sheets, alerts and the side panel. Portalled to <body>, dismissed by Escape or an
 * outside click.
 *
 * `L2-M3-W14` (🔶13; D8–D12): a `Sheet` (and so a `Confirm`) and the `SidePanel` join one stack of
 * layers while open, newest last, and Escape closes only the top one — so a `Confirm` or the
 * reasoning map's `Sheet` opened from the panel closes before the panel. `Menu` keeps its own
 * Escape listener and stays out of the stack. The side panel is a modal dialog: focus moves in,
 * wraps with Tab, comes back while it is the top layer, and returns to its trigger on close; the
 * page's shortcuts pause while it is open (D10).
 */

import { Check, type LucideIcon } from "lucide-react";
import { createContext, useCallback, useContext, useEffect, useLayoutEffect, useRef, useState, type ReactNode, type RefObject } from "react";
import { createPortal } from "react-dom";

import { suspendHotkeys } from "@/lib/hooks";

/**
 * MVP-M4-W03 D5(c): `document` does not exist during the server prerender, and `"use client"`
 * does not remove that prerender. Every portal here renders nothing until the first effect has
 * run on the client. No markup changes — the overlay simply has no server-rendered form, which
 * is already true of a popover nobody has opened.
 */
function useMounted(): boolean {
  const [mounted, setMounted] = useState(false);
  // "Has the client taken over?" is not derivable from props, only from the effect running.
  // eslint-disable-next-line react-hooks/set-state-in-effect
  useEffect(() => setMounted(true), []);
  return mounted;
}

// ---------------------------------------------------------------- Menu
const MenuClose = createContext<() => void>(() => {});

type MenuProps = {
  trigger: (props: { onClick: (e: React.MouseEvent) => void; "aria-expanded": boolean; "aria-haspopup": "menu" }) => ReactNode;
  children: ReactNode;
  align?: "left" | "right";
  placement?: "below" | "above";
  width?: number;
};

/**
 * A popover menu opened by `trigger`. Owner hotfix 2026-11-30 (`docs/issues/menu-trigger-current-target.md`):
 *
 *  - The click handler reads the trigger and its rect while the event is live. React sets an event's
 *    `currentTarget` back to null once the handler returns. It runs a state updater during the click
 *    only while the menu has no pending update. On a fresh mount, or after any close, the updater runs
 *    at render instead. An updater that read the event threw there and took the whole app down.
 *  - A press on the trigger is not an outside press. The capture-phase listener used to close the menu
 *    on the trigger's own mousedown, so the click reopened it. Now a press on an open menu's trigger
 *    closes it. The open menu's anchor holds its trigger beside the rect, in state, because a ref
 *    written by a handler that `trigger()` receives during render fails `react-hooks/refs`.
 */
export function Menu({ trigger, children, align = "left", placement = "below", width }: MenuProps): React.JSX.Element {
  const [anchor, setAnchor] = useState<{ rect: DOMRect; button: HTMLElement } | null>(null);
  const popRef = useRef<HTMLDivElement | null>(null);
  const [pos, setPos] = useState<{ top: number; left: number } | null>(null);
  const close = useCallback(() => setAnchor(null), []);
  const mounted = useMounted();

  useLayoutEffect(() => {
    if (!anchor || !popRef.current) return;
    const { rect } = anchor;
    const pop = popRef.current.getBoundingClientRect();
    const gap = 6;
    let left = align === "right" ? rect.right - pop.width : rect.left;
    let top = placement === "above" ? rect.top - pop.height - gap : rect.bottom + gap;
    left = Math.max(8, Math.min(left, window.innerWidth - pop.width - 8));
    if (top + pop.height > window.innerHeight - 8) top = Math.max(8, rect.top - pop.height - gap);
    setPos({ top, left });
  }, [anchor, align, placement]);

  useEffect(() => {
    if (!anchor) return;
    const onDown = (e: MouseEvent): void => {
      const target = e.target as Node;
      // The trigger's own press is left to its click, which toggles.
      if (popRef.current?.contains(target) || anchor.button.contains(target)) return;
      close();
    };
    const onKey = (e: KeyboardEvent): void => {
      if (e.key === "Escape") close();
    };
    window.addEventListener("mousedown", onDown, true);
    window.addEventListener("keydown", onKey);
    window.addEventListener("resize", close);
    return () => {
      window.removeEventListener("mousedown", onDown, true);
      window.removeEventListener("keydown", onKey);
      window.removeEventListener("resize", close);
    };
  }, [anchor, close]);

  return (
    <>
      {trigger({
        onClick: (e) => {
          // Read now: the updater below may run after React has nulled `currentTarget`.
          const button = e.currentTarget as HTMLElement;
          const rect = button.getBoundingClientRect();
          setAnchor((current) => (current ? null : { rect, button }));
        },
        "aria-expanded": anchor !== null,
        "aria-haspopup": "menu",
      })}
      {mounted &&
        anchor &&
        createPortal(
          <div ref={popRef} role="menu" className={`popover ${align === "right" ? "popover--right" : ""}`} style={{ top: pos?.top ?? -9999, left: pos?.left ?? -9999, width, visibility: pos ? "visible" : "hidden" }}>
            <MenuClose.Provider value={close}>{children}</MenuClose.Provider>
          </div>,
          document.body,
        )}
    </>
  );
}

type MenuItemProps = { icon?: LucideIcon; children: ReactNode; onSelect: () => void; checked?: boolean; hint?: string; danger?: boolean; disabled?: boolean; keepOpen?: boolean };

export function MenuItem({ icon: Icon, children, onSelect, checked, hint, danger, disabled, keepOpen }: MenuItemProps): React.JSX.Element {
  const close = useContext(MenuClose);
  return (
    <button
      type="button"
      role={checked === undefined ? "menuitem" : "menuitemcheckbox"}
      aria-checked={checked}
      className={`menu__item ${danger ? "menu__item--danger" : ""}`}
      disabled={disabled}
      onClick={() => {
        onSelect();
        if (!keepOpen) close();
      }}
    >
      {checked !== undefined && <span className="menu__check">{checked && <Check />}</span>}
      {Icon && <Icon />}
      <span>{children}</span>
      {hint && <span className="menu__hint">{hint}</span>}
    </button>
  );
}

export const MenuSeparator = (): React.JSX.Element => <div className="menu__sep" role="separator" />;
export const MenuTitle = ({ children }: { children: ReactNode }): React.JSX.Element => <div className="menu__title">{children}</div>;

// ---------------------------------------------------------------- The layer stack
/** One open Sheet or SidePanel (🔶13; `L2-M3-W14` D8). Newest last; Escape closes only the last. */
type Layer = { close: () => void; onTop: () => void };
const layers: Layer[] = [];

function onLayerKey(e: KeyboardEvent): void {
  if (e.key === "Escape") layers.at(-1)?.close();
}

/**
 * Registers while `open`, once per open: `onClose`/`onTop` are read through refs so a re-render
 * never re-registers (and so never reorders, G2). The first layer adds the one `window` keydown
 * listener; the last to leave removes it. When the top layer leaves, the new top's `onTop` runs.
 */
function useLayer(open: boolean, onClose: () => void, onTop?: () => void): RefObject<Layer | null> {
  const closeRef = useRef(onClose);
  const topRef = useRef(onTop);
  const layerRef = useRef<Layer | null>(null);
  useEffect(() => {
    closeRef.current = onClose;
    topRef.current = onTop;
  });
  useEffect(() => {
    if (!open) return;
    const layer: Layer = { close: () => closeRef.current(), onTop: () => topRef.current?.() };
    layers.push(layer);
    layerRef.current = layer;
    if (layers.length === 1) window.addEventListener("keydown", onLayerKey);
    return () => {
      const index = layers.indexOf(layer);
      const wasTop = index !== -1 && index === layers.length - 1;
      if (index !== -1) layers.splice(index, 1);
      layerRef.current = null;
      if (layers.length === 0) window.removeEventListener("keydown", onLayerKey);
      else if (wasTop) layers.at(-1)?.onTop();
    };
  }, [open]);
  return layerRef;
}

const isTop = (layer: Layer | null): boolean => layer !== null && layers.at(-1) === layer;

// ---------------------------------------------------------------- Sheet
type SheetProps = { open: boolean; onClose: () => void; title?: string; subtitle?: string; icon?: ReactNode; children: ReactNode; footer?: ReactNode; size?: "regular" | "wide" | "alert" };

export function Sheet({ open, onClose, title, subtitle, icon, children, footer, size = "regular" }: SheetProps): React.JSX.Element | null {
  const mounted = useMounted();
  useLayer(open, onClose);

  if (!open || !mounted) return null;
  return createPortal(
    <div className="scrim" onMouseDown={(e) => e.target === e.currentTarget && onClose()}>
      <div className={`sheet ${size === "wide" ? "sheet--wide" : size === "alert" ? "sheet--alert" : ""}`} role="dialog" aria-modal="true" aria-label={title}>
        {title && size !== "alert" && (
          <div className="sheet__header">
            {icon}
            <div className="col">
              <h2 className="t-title3">{title}</h2>
              {subtitle && <p className="t-secondary">{subtitle}</p>}
            </div>
          </div>
        )}
        <div className="sheet__body">{children}</div>
        {footer && <div className="sheet__footer">{footer}</div>}
      </div>
    </div>,
    document.body,
  );
}

type ConfirmProps = { open: boolean; onClose: () => void; onConfirm: () => void; icon: ReactNode; title: string; body: ReactNode; confirmLabel: string; destructive?: boolean; dismissLabel?: string };

/** The compact, centred alert: icon, one sentence, two stacked buttons. `dismissLabel` is for a `confirmLabel` that is itself a "Cancel …". */
export function Confirm({ open, onClose, onConfirm, icon, title, body, confirmLabel, destructive, dismissLabel = "Cancel" }: ConfirmProps): React.JSX.Element | null {
  return (
    <Sheet
      open={open}
      onClose={onClose}
      size="alert"
      title={title}
      footer={
        <>
          <button type="button" className="btn" onClick={onClose}>
            {dismissLabel}
          </button>
          <button
            type="button"
            autoFocus
            className={`btn ${destructive ? "btn--danger-solid" : "btn--primary"}`}
            onClick={() => {
              onConfirm();
              onClose();
            }}
          >
            {confirmLabel}
          </button>
        </>
      }
    >
      <div className="col" style={{ alignItems: "center", gap: 10 }}>
        {icon}
        <h2 className="t-headline">{title}</h2>
        <p className="t-secondary t-footnote">{body}</p>
      </div>
    </Sheet>
  );
}

// ---------------------------------------------------------------- SidePanel
export type SidePanelProps = {
  open: boolean;
  onClose: () => void;
  /** The dialog's accessible name, e.g. "Investigate web". */
  label: string;
  /** Where focus returns on close (D9); else the element focused when it opened. */
  returnFocusRef?: RefObject<HTMLElement | null>;
  children: ReactNode;
};

const TABBABLE = 'a[href], button, input, select, textarea, [tabindex]:not([tabindex="-1"])';

/** D9: what Tab reaches inside the panel — never a disabled control or anything under `[hidden]`. */
function tabbables(root: HTMLElement): HTMLElement[] {
  return Array.from(root.querySelectorAll<HTMLElement>(TABBABLE)).filter((el) => !el.matches(":disabled") && el.closest("[hidden]") === null);
}

/**
 * The right-side modal panel (🔶13 ruling 1; `L2-M3-W14` D8–D12): full height over the dimmed page,
 * which stays mounted behind it. While open it is a layer of the stack, holds the page's shortcuts
 * (D10), and keeps focus: Tab wraps at its ends, and focus that lands outside it — and outside any
 * other dialog, such as a `Confirm` opened from it (F9) — comes back while it is the top layer, and
 * again when it becomes the top layer. No `inert` (R7): `aria-modal` carries the semantics.
 *
 * Owner hotfix 2026-12-01: a closed panel leaves the way it came. It has already left the stack,
 * handed focus back and resumed the shortcuts. It stays in the document, inert, until its slide-out
 * and the scrim's fade-out finish. So a caller keeps passing its body after `open` turns false.
 * Where no animation runs (jsdom, or a panel never shown) it goes at once.
 */
export function SidePanel({ open, onClose, label, returnFocusRef, children }: SidePanelProps): React.JSX.Element | null {
  const mounted = useMounted();
  const scrimRef = useRef<HTMLDivElement | null>(null);
  const panelRef = useRef<HTMLDivElement | null>(null);
  const [present, setPresent] = useState(open);
  if (open && !present) setPresent(true);
  const leaving = present && !open;
  const lastInside = useRef<HTMLElement | null>(null);
  const refocus = useCallback((): void => {
    const panel = panelRef.current;
    if (panel === null || panel.contains(document.activeElement)) return;
    const last = lastInside.current;
    (last !== null && last.isConnected && panel.contains(last) ? last : panel).focus();
  }, []);
  const layer = useLayer(open, onClose, refocus);

  useEffect(() => {
    if (!open) return;
    return suspendHotkeys();
  }, [open]);

  useEffect(() => {
    const panel = panelRef.current;
    if (!open || !mounted || panel === null) return;
    // §6.1 step 3: the trigger, else the element focused at open; whichever is still connected on close.
    const returnTo = returnFocusRef?.current ?? null;
    const openedFrom = document.activeElement instanceof HTMLElement ? document.activeElement : null;
    if (!panel.contains(document.activeElement)) panel.focus();
    return () => {
      lastInside.current = null;
      if (returnTo?.isConnected) returnTo.focus();
      else if (openedFrom?.isConnected) openedFrom.focus();
    };
  }, [open, mounted, returnFocusRef]);

  useEffect(() => {
    if (!open) return;
    const onFocusIn = (e: FocusEvent): void => {
      const panel = panelRef.current;
      const target = e.target;
      if (panel === null || !(target instanceof HTMLElement)) return;
      if (panel.contains(target)) lastInside.current = target;
      else if (isTop(layer.current) && target.closest('[role="dialog"]') === null) refocus();
    };
    document.addEventListener("focusin", onFocusIn);
    return () => document.removeEventListener("focusin", onFocusIn);
  }, [open, layer, refocus]);

  useEffect(() => {
    if (!leaving) return;
    // The element's own animations only: a spinner inside the panel never holds it open.
    const running = [scrimRef.current, panelRef.current].flatMap((el) => (el !== null && "getAnimations" in el ? el.getAnimations() : []));
    if (running.length === 0) {
      // Nothing to wait for, so the panel leaves in this commit, as it did before the slide-out.
      setPresent(false);
      return;
    }
    let live = true;
    // A reopen cancels the slide-out (the class goes), and `live` keeps that from unmounting it.
    void Promise.allSettled(running.map((a) => a.finished)).then(() => {
      if (live) setPresent(false);
    });
    return () => {
      live = false;
    };
  }, [leaving]);

  const onKeyDown = (e: React.KeyboardEvent<HTMLDivElement>): void => {
    const panel = panelRef.current;
    // F8: a portal's synthetic events bubble through the React tree, so a Confirm's Tab reaches here.
    if (e.key !== "Tab" || panel === null || !panel.contains(e.target as Node)) return;
    const items = tabbables(panel);
    const first = items[0];
    const last = items.at(-1);
    if (first === undefined || last === undefined) {
      e.preventDefault();
      panel.focus();
    } else if (e.shiftKey && (e.target === first || e.target === panel)) {
      e.preventDefault();
      last.focus();
    } else if (!e.shiftKey && e.target === last) {
      e.preventDefault();
      first.focus();
    }
  };

  if (!present || !mounted) return null;
  return createPortal(
    <div ref={scrimRef} className={leaving ? "scrim scrim--side scrim--leaving" : "scrim scrim--side"} inert={leaving} onMouseDown={(e) => e.target === e.currentTarget && onClose()}>
      <div ref={panelRef} className={leaving ? "side-panel side-panel--leaving" : "side-panel"} role="dialog" aria-modal="true" aria-label={label} tabIndex={-1} onKeyDown={onKeyDown}>
        {children}
      </div>
    </div>,
    document.body,
  );
}
