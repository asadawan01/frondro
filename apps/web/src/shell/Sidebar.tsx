"use client";

/**
 * Source list. Hosts are first-class entries here, which is the multi-host model made visible (§2.6).
 *
 * The host list reads the fleet status provider (`L1-M4-W02`, scope §3.5.2): `useFleet().hosts`
 * is its membership, in REST order, so a host a reconcile drops leaves the sidebar too (D10). Each
 * row shows its status dot **and** its words — a degraded host's reasons as text, through the
 * shared `hostStatusText` (design §6.8, D3) — and its own host's running count: `running` only
 * (D1), and only while that inventory is known and the host is not offline; otherwise no number,
 * never `0` (D2). The dot and count are wired, so they no longer sit behind `<Roadmap>`. Above
 * eight hosts a filter field matches name or `hostId` (D8). The sidebar opens no client, fetches
 * nothing and sets no timer: every change arrives as a provider re-render.
 *
 * Every navigation entry whose route is roadmap-gated stays wrapped in `<Roadmap>` — hidden, not
 * disabled — so the sidebar never offers a link that answers not-found.
 *
 * `L1-M5-W07` (🔶15 option (a), design §6.8): **one sidebar that drills down.** The URL decides
 * the level (D4): under `/hosts/<host_id>/…`, for a host `useFleet()` lists, the whole middle
 * `nav` gives way to that host's container column (`HostColumn`, keyed per host, D16); every other
 * path, an unlisted route host included, shows the list — whose page is a 404 with its own way
 * back. The Overview entry is not shown at the host level (D7): `Hosts` leads to the list, whose
 * first entry it is. Brand, Quick Open and the user menu stay at both levels, and the brand links to
 * the Overview from every page (the owner's amendment to D7, 2026-12-26).
 *
 * D5: `Hosts` is a button, so it shows the list without navigating by construction. Browsing is
 * derived from the pathname it was chosen at, and any pathname change ends it — no effect, no
 * flash of the old host's column while a navigation is pending. A host row navigates, except the
 * one whose href is the current URL: its unmodified click returns to the column instead. D6: the
 * page crumb "Hosts" is a link inside the breadcrumb `nav`; this one is a button in the aside.
 * The width handle (`SidebarResizer`) is mounted only while the sidebar is expanded.
 *
 * `L2-M3-W05` D24 (🔶10): **SRE agent** follows History while the SRE switch is on, and is absent
 * — not disabled — while `SRE_AGENT_ADDR` is blank (D-308).
 */

import { Activity, Bot, ChevronsUpDown, HeartPulse, History, Layers, LayoutGrid, LogOut, Monitor, Moon, ScrollText, Search, Server, Settings, Sun, Users } from "lucide-react";
import Link from "next/link";
import { usePathname, useRouter } from "next/navigation";
import { useState } from "react";

import { HostColumn } from "@/features/hosts/HostColumn";
import { isKnown } from "@/features/hosts/liveInventory";
import { useSreEnabled } from "@/features/sre/switch";
import type { Host } from "@/lib/api/types";
import { useFleet } from "@/lib/fleet/FleetProvider";
import type { FleetHost } from "@/lib/fleet/fleetStore";
import { initials } from "@/lib/format";
import { modKey } from "@/lib/hooks";
import { Roadmap } from "@/lib/roadmap";
import { useSession } from "@/lib/session";
import { applyAppearance, prefs, useStore, type Appearance } from "@/lib/store";
import { SearchField } from "@/ui/controls";
import { HostDot, hostStatusText, ScopeTag } from "@/ui/feedback";
import { Menu, MenuItem, MenuSeparator, MenuTitle } from "@/ui/overlay";

import { AppIcon, APP_NAME } from "./AppIcon";
import { useShell } from "./AppShell";
import { SidebarResizer } from "./SidebarResizer";

const ROLE_LABEL = { admin: "Administrator", operator: "Operator", viewer: "Viewer" } as const;

/** D8(a): the filter field shows above this many hosts. A layout constant, not configuration. */
const HOST_FILTER_THRESHOLD = 8;

/** D1/D2: that host's own `running` containers, or null when the count is not known. */
function runningCount({ host, inventory }: FleetHost): number | null {
  if (host.status === "offline" || inventory === null) return null;
  const { view } = inventory;
  if (!isKnown(view)) return null;
  return view.kind === "list" ? view.containers.filter((c) => c.state === "running").length : 0;
}

/** D8(b): `needle` is trimmed and lower-cased; "" matches all. */
const matches = (host: Host, needle: string): boolean => needle === "" || host.name.toLowerCase().includes(needle) || host.hostId.toLowerCase().includes(needle);

const ROUTE_HOST = /^\/hosts\/([^/]+)(\/.*)?$/;

/** `L1-M5-W07` D4, D9: the host a pathname is under, and whether it is that host's own page. */
export function routeHost(pathname: string): { hostId: string; isRoot: boolean } | null {
  const match = ROUTE_HOST.exec(pathname);
  if (match === null) return null;
  const raw = match[1] ?? "";
  let hostId = raw;
  try {
    hostId = decodeURIComponent(raw);
  } catch {
    /* a malformed escape (URIError): keep the raw segment */
  }
  const rest = match[2];
  return { hostId, isRoot: rest === undefined || rest === "/" };
}

/** D5: an unmodified primary click — the only one a host row turns back into the column. */
const plainClick = (e: React.MouseEvent): boolean => e.button === 0 && !(e.metaKey || e.ctrlKey || e.shiftKey || e.altKey);

export function Sidebar(): React.JSX.Element {
  const { me, role, can, signOut } = useSession();
  const { collapsed, openPalette } = useShell();
  const { hosts } = useFleet();
  const sre = useSreEnabled();
  const router = useRouter();
  const pathname = usePathname();
  const p = useStore(prefs);
  const [query, setQuery] = useState("");
  // D5: the pathname `Hosts` was chosen at. Leaving it ends browsing; dropping the stale value
  // while rendering (React's "adjust state on a prop change") keeps a later return to the same
  // URL on the column, with no effect.
  const [browsedAt, setBrowsedAt] = useState<string | null>(null);
  if (browsedAt !== null && browsedAt !== pathname) setBrowsedAt(null);

  // D4: the URL decides the level; a route host the fleet does not list shows the list.
  const route = routeHost(pathname);
  const atHost = route !== null && browsedAt !== pathname && hosts.some((entry) => entry.host.hostId === route.hostId) ? route.hostId : null;

  // D8(e): the query applies only while the field is shown, so a fleet back at ≤ 8 lists every row.
  const filtering = hosts.length > HOST_FILTER_THRESHOLD;
  const needle = filtering ? query.trim().toLowerCase() : "";
  const shown = hosts.filter((entry) => matches(entry.host, needle));

  const setAppearance = (appearance: Appearance): void => {
    prefs.set({ appearance });
    applyAppearance({ ...p, appearance });
  };

  const item = (href: string): string => `nav-item ${pathname === href || pathname.startsWith(`${href}/`) ? "is-active" : ""}`;

  return (
    <aside className="sidebar" id="sidebar" aria-label="Navigation">
      <div className="sidebar__inner">
        <div className="sidebar__brand">
          <Link href="/overview" className="sidebar__home" aria-label={`${APP_NAME}, go to Overview`}>
            <AppIcon />
            <span className="sidebar__brand-name">{APP_NAME}</span>
          </Link>
        </div>

        <button type="button" className="sidebar__search" onClick={openPalette}>
          <Search />
          <span className="grow" style={{ textAlign: "left" }}>
            Quick Open
          </span>
          <kbd>{modKey}</kbd>
          <kbd>K</kbd>
        </button>

        {atHost !== null ? (
          <HostColumn key={atHost} hostId={atHost} onHosts={() => setBrowsedAt(pathname)} />
        ) : (
          <nav className="sidebar__scroll" data-testid="sidebar-nav">
            {/* Wired since `L1-M4-W03` (🔶7): offered with the switch off. */}
            <Link href="/overview" className={item("/overview")}>
              <LayoutGrid />
              Overview
            </Link>
  
            <div className="sidebar__section t-section">Hosts</div>
            {hosts.length === 0 && (
              <p className="nav-item is-muted" role="alert" data-testid="sidebar-hosts-empty">
                No hosts are authorized for this account.
              </p>
            )}
            {filtering && (
              <div className="sidebar__filter">
                <SearchField value={query} onChange={setQuery} placeholder="Filter hosts" />
              </div>
            )}
            {shown.map((entry) => {
              const { host } = entry;
              const id = host.hostId;
              const href = `/hosts/${id}`;
              const count = runningCount(entry);
              return (
                <Link
                  key={id}
                  href={href}
                  className={`${item(href)}${host.status === "offline" ? " is-muted" : ""}`}
                  title={host.description}
                  onClick={(e) => {
                    // D5: choosing a host navigates; choosing the page already shown returns to its column.
                    if (href !== pathname || !plainClick(e)) return;
                    e.preventDefault();
                    setBrowsedAt(null);
                  }}
                >
                  <Server />
                  <span className="t-truncate">{host.name}</span>
                  <span className="nav-item__meta" data-testid="host-count">
                    {count === null ? null : (
                      <>
                        {count}
                        <span className="sr-only"> running</span>
                      </>
                    )}
                  </span>
                  <HostDot status={host.status} reasons={host.reasons} />
                  <span className="nav-item__status t-truncate" data-testid="host-status">
                    {hostStatusText(host)}
                  </span>
                </Link>
              );
            })}
            {filtering && shown.length === 0 && (
              <p className="nav-item is-muted" role="status" data-testid="sidebar-hosts-nomatch">
                No hosts match “{query.trim()}”.
              </p>
            )}
  
            {/* `/history` is wired (🔶22, `L1-M9-W22`), so the heading and its link show with the switch off. */}
            <div className="sidebar__section t-section">Views</div>
            <Roadmap>
              <Link href="/combined" className={item("/combined")}>
                <Layers />
                Combined Logs
                <span className="spacer" />
                <ScopeTag scope="later" section="§26" />
              </Link>
              <Link href="/events" className={item("/events")}>
                <Activity />
                Events
              </Link>
            </Roadmap>
            <Link href="/history" className={item("/history")}>
              <History />
              History
            </Link>
            {sre && (
              <Link href="/sre" className={item("/sre")}>
                <Bot />
                SRE agent
              </Link>
            )}
  
            {can("admin") && (
              <>
                <div className="sidebar__section t-section">Administration</div>
                <Link href="/admin/hosts" className={item("/admin/hosts")}>
                  <Server />
                  Hosts &amp; Agents
                </Link>
                <Roadmap>
                  <Link href="/admin/users" className={item("/admin/users")}>
                    <Users />
                    Users &amp; Access
                  </Link>
                  <Link href="/admin/audit" className={item("/admin/audit")}>
                    <ScrollText />
                    Audit Log
                  </Link>
                  <Link href="/admin/health" className={item("/admin/health")}>
                    <HeartPulse />
                    System Health
                  </Link>
                </Roadmap>
              </>
            )}
          </nav>
        )}

        <div className="sidebar__footer">
          <Menu
            placement="above"
            width={220}
            trigger={(props) => (
              <button type="button" className="user-chip" {...props}>
                <span className="avatar">
                  {initials(me?.displayName ?? "?")}
                </span>
                <span className="col grow">
                  <span className="user-chip__name t-truncate">{me?.displayName}</span>
                  <span className="user-chip__role">{ROLE_LABEL[role]}</span>
                </span>
                <ChevronsUpDown style={{ width: 14, height: 14, color: "var(--label-3)" }} />
              </button>
            )}
          >
            <MenuItem icon={Settings} onSelect={() => router.push("/settings")} hint={`${modKey},`}>
              Settings…
            </MenuItem>
            <MenuSeparator />
            <MenuTitle>Appearance</MenuTitle>
            <MenuItem icon={Monitor} checked={p.appearance === "auto"} onSelect={() => setAppearance("auto")}>
              Automatic
            </MenuItem>
            <MenuItem icon={Sun} checked={p.appearance === "light"} onSelect={() => setAppearance("light")}>
              Light
            </MenuItem>
            <MenuItem icon={Moon} checked={p.appearance === "dark"} onSelect={() => setAppearance("dark")}>
              Dark
            </MenuItem>
            <MenuSeparator />
            <MenuItem
              icon={LogOut}
              onSelect={() => {
                void signOut();
              }}
            >
              Sign Out
            </MenuItem>
          </Menu>
        </div>
      </div>
      {!collapsed && <SidebarResizer />}
    </aside>
  );
}
