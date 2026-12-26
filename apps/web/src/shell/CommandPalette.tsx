"use client";

/**
 * Quick Open: type a few letters of a host or screen and press Return.
 *
 * The host rows read the fleet status provider (`L1-M4-W06`, scope §3.5.6): `useFleet().hosts`
 * is their membership, in REST order, so a host the provider drops leaves an open palette too
 * (D3). Each row shows its status dot **and** its words through the shared `hostStatusText`
 * (design §6.8, D-117, D2). The palette opens no client, fetches nothing and sets no timer: every
 * change arrives as a provider re-render. It indexes hosts and screens only — search across
 * hosts' containers is L3 (scope §4), so the placeholder no longer promises it (D4). Roadmap
 * destinations are listed only when the switch is on, because a result that answers not-found is
 * worse than no result. `L2-M3-W05` D10: "SRE agent" follows History while the SRE switch is on.
 */

import { Activity, Bot, CornerDownLeft, HeartPulse, History, Layers, LayoutGrid, ScrollText, Search, Server, Settings, Users, type LucideIcon } from "lucide-react";
import { useRouter } from "next/navigation";
import { useEffect, useMemo, useRef, useState } from "react";
import { createPortal } from "react-dom";

import { useSreEnabled } from "@/features/sre/switch";
import { useFleet } from "@/lib/fleet/FleetProvider";
import { isRoadmapEnabled } from "@/lib/roadmap";
import { useSession } from "@/lib/session";
import { HostDot, hostStatusText } from "@/ui/feedback";

type Item = { id: string; group: string; label: string; detail?: string; icon: LucideIcon; tile: string; to: string; trailing?: React.ReactNode };

export function CommandPalette({ open, onClose }: { open: boolean; onClose: () => void }): React.JSX.Element | null {
  const router = useRouter();
  const { can } = useSession();
  const { hosts } = useFleet();
  const sre = useSreEnabled();
  const [mounted, setMounted] = useState(false);
  // eslint-disable-next-line react-hooks/set-state-in-effect
  useEffect(() => setMounted(true), []);
  const [query, setQuery] = useState("");
  const [active, setActive] = useState(0);
  const listRef = useRef<HTMLDivElement | null>(null);

  // Reopening the palette clears it: the query is transient input, not derived state.
  useEffect(() => {
    if (open) {
      // eslint-disable-next-line react-hooks/set-state-in-effect
      setQuery("");
      setActive(0);
    }
  }, [open]);

  const items = useMemo<Item[]>(() => {
    if (!open) return [];
    // D7: `:` is outside the hostId alphabet, so a host's key never collides with a screen's.
    const hostItems: Item[] = hosts.map(({ host }) => ({
      id: `host:${host.hostId}`,
      group: "Hosts",
      label: host.name,
      detail: host.description,
      icon: Server,
      tile: "tile--ink",
      to: `/hosts/${host.hostId}`,
      trailing: (
        <>
          <HostDot status={host.status} reasons={host.reasons} />
          <span className="palette__status t-secondary t-truncate" data-testid="host-status">
            {hostStatusText(host)}
          </span>
        </>
      ),
    }));
    // Wired since `L1-M4-W03` (🔶7), so offered with the switch off.
    const overview: Item = { id: "overview", group: "Go to", label: "Overview", icon: LayoutGrid, tile: "tile--purple", to: "/overview" };
    const roadmapViews: Item[] = isRoadmapEnabled()
      ? [
          { id: "combined", group: "Go to", label: "Combined Logs", icon: Layers, tile: "tile--purple", to: "/combined" },
          { id: "events", group: "Go to", label: "Events", icon: Activity, tile: "tile--purple", to: "/events" },
        ]
      : [];
    // Wired since `L1-M9-W22` (🔶22), so offered with the switch off, in its old place.
    const history: Item = { id: "history", group: "Go to", label: "History", icon: History, tile: "tile--purple", to: "/history" };
    // `L2-M3-W05` D10: under the SRE switch only, so with `SRE_AGENT_ADDR` blank no entry point renders.
    const sreAgent: Item[] = sre ? [{ id: "sre", group: "Go to", label: "SRE agent", icon: Bot, tile: "tile--purple", to: "/sre" }] : [];
    // Wired since `L2-M5-W23` (L2 🔶19), so offered to admins with the switch off, in its old place.
    const admin: Item[] = can("admin") ? [{ id: "a-hosts", group: "Go to", label: "Hosts & Agents", icon: Server, tile: "tile--orange", to: "/admin/hosts" }] : [];
    const roadmapAdmin: Item[] =
      isRoadmapEnabled() && can("admin")
        ? [
            { id: "a-users", group: "Go to", label: "Users & Access", icon: Users, tile: "tile--orange", to: "/admin/users" },
            { id: "a-audit", group: "Go to", label: "Audit Log", icon: ScrollText, tile: "tile--orange", to: "/admin/audit" },
            { id: "a-health", group: "Go to", label: "System Health", icon: HeartPulse, tile: "tile--orange", to: "/admin/health" },
          ]
        : [];
    const screens: Item[] = [overview, ...roadmapViews, history, ...sreAgent, ...admin, ...roadmapAdmin, { id: "settings", group: "Go to", label: "Settings", icon: Settings, tile: "", to: "/settings" }];
    const all = [...hostItems, ...screens];
    const q = query.trim().toLowerCase();
    // An admin has one live screen more, and Settings must stay in the list (`L2-M5-W23` D29).
    if (!q) return [...hostItems, ...screens.slice(0, can("admin") ? 5 : 4)];
    return all.filter((i) => `${i.label} ${i.detail ?? ""}`.toLowerCase().includes(q)).slice(0, 12);
  }, [open, query, can, hosts, sre]);

  // eslint-disable-next-line react-hooks/set-state-in-effect
  useEffect(() => setActive(0), [query]);
  useEffect(() => {
    listRef.current?.querySelector(".is-active")?.scrollIntoView({ block: "nearest" });
  }, [active]);

  if (!open || !mounted) return null;

  const go = (item: Item | undefined): void => {
    if (!item) return;
    router.push(item.to);
    onClose();
  };

  let lastGroup = "";
  return createPortal(
    <div className="palette-scrim" onMouseDown={(e) => e.target === e.currentTarget && onClose()}>
      <div className="palette" role="dialog" aria-label="Quick Open">
        <div className="palette__input">
          <Search />
          <input
            autoFocus
            value={query}
            placeholder="Search hosts and screens"
            spellCheck={false}
            onChange={(e) => setQuery(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === "ArrowDown") {
                e.preventDefault();
                setActive((i) => Math.min(items.length - 1, i + 1));
              } else if (e.key === "ArrowUp") {
                e.preventDefault();
                setActive((i) => Math.max(0, i - 1));
              } else if (e.key === "Enter") {
                go(items[active]);
              } else if (e.key === "Escape") {
                onClose();
              }
            }}
          />
        </div>
        <div className="palette__list" ref={listRef}>
          {items.length === 0 && <div className="empty" style={{ minHeight: 120 }}>No matches for “{query}”</div>}
          {items.map((item, i) => {
            const header = item.group !== lastGroup ? item.group : null;
            lastGroup = item.group;
            return (
              <div key={item.id}>
                {header && <div className="palette__group t-section">{header}</div>}
                <button type="button" className={`palette__item ${i === active ? "is-active" : ""}`} onMouseMove={() => setActive(i)} onClick={() => go(item)}>
                  <span className={`tile ${item.tile}`}>
                    <item.icon />
                  </span>
                  <span className="t-body-strong">{item.label}</span>
                  {item.detail && <span className="t-secondary t-truncate grow">{item.detail}</span>}
                  {!item.detail && <span className="grow" />}
                  {item.trailing}
                </button>
              </div>
            );
          })}
        </div>
        <div className="palette__foot">
          <span>
            <kbd>↑</kbd>
            <kbd>↓</kbd> to move
          </span>
          <span>
            <kbd>
              <CornerDownLeft style={{ width: 10, height: 10 }} />
            </kbd>
            to open
          </span>
          <span>
            <kbd>esc</kbd> to close
          </span>
        </div>
      </div>
    </div>,
    document.body,
  );
}
