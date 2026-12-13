"use client";

/**
 * The window frame: sidebar, routed content, command palette.
 *
 * Adapted from the prototype for the App Router (`MVP_MILESTONE_4_TASK_LIST.md` §4.0 :82-96):
 * `<Outlet/>` becomes `children`, `useLocation` becomes `usePathname`, and the session the
 * prototype resolved from `localStorage` during render arrives as the plain `initialMe` prop
 * that `app/(app)/layout.tsx` resolved with `requireSession()` (D4). The client-side
 * `<Navigate to="/login">` guard is gone with it: the server layout redirects before any child
 * renders, so a second, weaker copy of that decision in the browser would only be able to
 * disagree with it.
 *
 * `MVP-M4-W03` D5(b): the collapsed-sidebar default reads `window.innerWidth`, which does not
 * exist during the server prerender. It starts `false` and the mount effect — which already did
 * exactly this measurement on every navigation — applies the real value.
 *
 * `L1-M5-W07` D9: on a narrow window the sidebar is an overlay that closes on navigation — except
 * an arrival at a host's own page from another pathname, which keeps it open on that host's
 * container column, since the sidebar now drills down (🔶15). It still collapses on mount. D10:
 * with no column toolbar beside the host pages any more, every page toolbar shows its own
 * "Toggle sidebar" (the `bare` variant is gone).
 *
 * The prototype panel is **not** mounted here. It drives `simulate.*` against the mock world,
 * and no wired surface may import the mock layer in either position (`MVP_SCOPE.md:383`); it
 * stays in the tree as a roadmap module and runs in the prototype app itself.
 */

import { ChevronRight, PanelLeft, RefreshCw, TriangleAlert } from "lucide-react";
import Link from "next/link";
import { usePathname } from "next/navigation";
import { createContext, useContext, useEffect, useMemo, useRef, useState, type ReactNode } from "react";

import { SreSwitch } from "@/features/sre/switch";
import { StatsProvider } from "@/features/stats/StatsProvider";
import { CONNECTION_TEXT } from "@/lib/centrifuge/state";
import { useConnectionState } from "@/lib/connection";
import { FleetProvider } from "@/lib/fleet/FleetProvider";
import { useHotkey } from "@/lib/hooks";
import { SessionProvider } from "@/lib/session";
import type { Host } from "@/lib/api/types";
import type { Me } from "@/types/api";
import { IconButton } from "@/ui/controls";
import { Toasts } from "@/ui/feedback";

import { CommandPalette } from "./CommandPalette";
import { routeHost, Sidebar } from "./Sidebar";

type Shell = { collapsed: boolean; toggleSidebar: () => void; openPalette: () => void };
const ShellContext = createContext<Shell>({ collapsed: false, toggleSidebar: () => {}, openPalette: () => {} });
export const useShell = (): Shell => useContext(ShellContext);

const NARROW = 860;

/**
 * `L1-M4-W01` D13: the one place the fleet status provider is mounted — once, inside the
 * authenticated layout, around every screen. `L1-M5-W11` D1: the one stats owner is mounted here
 * too, beside it (design §6.8); since `L1-M5-W13` (🔶19) it reads nothing from the fleet store — a
 * subscription is open only while stats are on screen, and each open fetches the agent's 5-minute
 * window, so stats start full on any open, reload or new tab.
 * `centrifugoUrl` is the server-only browser URL the layout read; absent or `""`, neither provider
 * opens anything.
 *
 * `L2-M3-W05` D24: `sreEnabled` is the SRE switch the layout read; it reaches the sidebar, Quick Open
 * and **Investigate** through `SreSwitch`. The layout passes it only when on (D19).
 */
export function AppShell({ initialMe, hosts, centrifugoUrl, sreEnabled, children }: { initialMe: Me | null; hosts: Host[]; centrifugoUrl?: string; sreEnabled?: boolean; children: ReactNode }): React.JSX.Element {
  return (
    <SessionProvider initialMe={initialMe}>
      <SreSwitch value={sreEnabled === true}>
        <FleetProvider hosts={hosts} centrifugoUrl={centrifugoUrl}>
          <StatsProvider centrifugoUrl={centrifugoUrl}>
            <AppFrame>{children}</AppFrame>
          </StatsProvider>
        </FleetProvider>
      </SreSwitch>
    </SessionProvider>
  );
}

function AppFrame({ children }: { children: ReactNode }): React.JSX.Element {
  const pathname = usePathname();
  const [collapsed, setCollapsed] = useState(false);
  const [paletteOpen, setPaletteOpen] = useState(false);

  useHotkey(
    (e) => (e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k",
    () => setPaletteOpen((open) => !open),
  );
  useHotkey(
    (e) => (e.metaKey || e.ctrlKey) && e.key === "\\",
    () => setCollapsed((c) => !c),
  );

  // On a narrow window the sidebar is an overlay: choosing a destination dismisses it. The
  // window width is a platform API, not derivable state, and D5(b) requires it be read here
  // rather than in a `useState` initializer that also runs during the server prerender.
  // W07 D9: arriving at `/hosts/<id>` from another pathname keeps it open on that host's column.
  // The previous pathname is a ref, so StrictMode's second mount run still collapses.
  const previous = useRef<string | null>(null);
  useEffect(() => {
    const from = previous.current;
    previous.current = pathname;
    if (window.innerWidth >= NARROW) return;
    const toHostPage = from !== null && from !== pathname && routeHost(pathname)?.isRoot === true;
    if (!toHostPage) setCollapsed(true);
  }, [pathname]);

  const shell = useMemo<Shell>(() => ({ collapsed, toggleSidebar: () => setCollapsed((c) => !c), openPalette: () => setPaletteOpen(true) }), [collapsed]);

  return (
    <ShellContext.Provider value={shell}>
      <div className={`app ${collapsed ? "is-collapsed" : ""}`}>
        <Sidebar />
        <main className="main">{children}</main>
      </div>
      <CommandPalette open={paletteOpen} onClose={() => setPaletteOpen(false)} />
      <Toasts />
    </ShellContext.Provider>
  );
}

export type Crumb = { label: string; to?: string };

type ToolbarProps = {
  title?: string;
  subtitle?: string;
  crumbs?: Crumb[];
  lead?: ReactNode;
  children?: ReactNode;
  /** A narrow column: it leaves the connection pill to the wider toolbar beside it. */
  quiet?: boolean;
};

/**
 * Every screen renders its own toolbar, so its actions live with the content they act on.
 *
 * The connection pill uses the pane's own words (`CONNECTION_TEXT`, `MVP-M4-W10` D1) and appears
 * only when something is in progress or wrong (D7): `idle` (no log view mounted) and `connected`
 * show nothing, the in-progress states spin, and `disconnected` — terminal — does not.
 */
export function Toolbar({ title, subtitle, crumbs, lead, children, quiet = false }: ToolbarProps): React.JSX.Element {
  const { toggleSidebar } = useShell();
  const connection = useConnectionState();
  const pill = quiet || connection === "idle" || connection === "connected" ? null : connection === "disconnected" ? "error-static" : connection === "degraded" ? "error" : "warn";
  return (
    <header className="toolbar">
      <IconButton label="Toggle sidebar" onClick={toggleSidebar}>
        <PanelLeft />
      </IconButton>
      {lead}
      {crumbs ? (
        <nav className="crumbs" aria-label="Breadcrumb">
          {crumbs.map((crumb, i) => (
            <span key={crumb.label} className="row" style={{ gap: 4 }}>
              {i > 0 && <ChevronRight />}
              {crumb.to ? <Link href={crumb.to}>{crumb.label}</Link> : <strong className="t-truncate">{crumb.label}</strong>}
            </span>
          ))}
        </nav>
      ) : (
        <div className="col" style={{ marginLeft: 4 }}>
          <span className="toolbar__title t-truncate">{title}</span>
          {subtitle && <span className="toolbar__subtitle t-truncate">{subtitle}</span>}
        </div>
      )}
      <span className="spacer" />
      {pill !== null && (
        <span className={`conn ${pill === "warn" ? "conn--warn" : "conn--error"}`} role="status">
          {pill === "error-static" ? <TriangleAlert /> : <RefreshCw className="spin" />}
          {CONNECTION_TEXT[connection]}
        </span>
      )}
      {children}
    </header>
  );
}
