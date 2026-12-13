"use client";

/**
 * Combined logs (§26): several containers, one stream. Every subscription rides the same
 * connection; each line says where it came from with a name and a colour that follows the
 * container, never its position in the list. Ordering across containers is by arrival and the
 * screen says so — the architecture is explicit that nobody should claim a global order (§44).
 */

import { Layers, Plus, X } from "lucide-react";
import { useMemo, useState } from "react";

import { useWorldVersion } from "@/mock/hooks";
import { world } from "@/mock/world";
import { Toolbar } from "@/shell/AppShell";
import { Empty, ScopeTag, StateDot } from "@/ui/feedback";
import { Menu, MenuItem, MenuTitle } from "@/ui/overlay";

import { LogViewer } from "./LogViewer";

const MAX_SOURCES = 6;
const SERIES = ["var(--series-1)", "var(--series-2)", "var(--series-3)", "var(--series-4)", "var(--series-5)", "var(--series-6)"];

export function CombinedLogsPage(): React.JSX.Element {
  useWorldVersion();
  // Each container keeps the colour slot it was given when added; removing a neighbour never repaints it.
  const [picked, setPicked] = useState<{ key: string; slot: number }[]>(() =>
    world
      .containers("host_01")
      .filter((c) => ["api", "web", "worker"].includes(c.name))
      .map((c, slot) => ({ key: `${c.hostId}:${c.containerId}`, slot })),
  );
  const selected = picked.map((item) => item.key);

  // The mock world is mutable, so the compiler cannot prove this memo still holds; roadmap
  // code is left alone beyond "still compiles" (§4.0 rule 4).
  // eslint-disable-next-line react-hooks/preserve-manual-memoization
  const sources = useMemo(
    () =>
      picked.flatMap(({ key, slot }) => {
        const [hostId, containerId] = key.split(":") as [string, string];
        const c = world.container(hostId, containerId);
        return c ? [{ hostId, containerId, name: c.name, hostName: world.host(hostId)?.name ?? hostId, color: SERIES[slot] }] : [];
      }),
    [picked],
  );

  const toggle = (key: string): void =>
    setPicked((current) => {
      if (current.some((item) => item.key === key)) return current.filter((item) => item.key !== key);
      if (current.length >= MAX_SOURCES) return current;
      const slot = SERIES.findIndex((_, i) => !current.some((item) => item.slot === i));
      return [...current, { key, slot }];
    });

  return (
    <>
      <Toolbar title="Combined Logs" subtitle={`${sources.length} of ${MAX_SOURCES} containers`}>
        <ScopeTag scope="later" section="§26" />
        <Menu
          align="right"
          width={280}
          trigger={(props) => (
            <button type="button" className="btn" {...props}>
              <Plus /> Add Container
            </button>
          )}
        >
          {world
            .hosts()
            .filter((h) => h.status !== "offline")
            .map((host) => (
              <div key={host.hostId}>
                <MenuTitle>{host.name}</MenuTitle>
                {world.containers(host.hostId).map((c) => {
                  const key = `${c.hostId}:${c.containerId}`;
                  const on = selected.includes(key);
                  return (
                    <MenuItem key={key} checked={on} keepOpen disabled={!on && selected.length >= MAX_SOURCES} onSelect={() => toggle(key)}>
                      <span className="row" style={{ gap: 6 }}>
                        <StateDot state={c.state} /> {c.name}
                      </span>
                    </MenuItem>
                  );
                })}
              </div>
            ))}
        </Menu>
      </Toolbar>

      {sources.length === 0 ? (
        <Empty icon={Layers} title="Choose containers to watch together">
          Pick up to {MAX_SOURCES} containers from any host. Their lines interleave as they arrive, each marked with where it came from.
        </Empty>
      ) : (
        <>
          <div className="chips" aria-label="Containers in this view">
            {sources.map((s) => (
              <span key={`${s.hostId}:${s.containerId}`} className="chip">
                <i className="dot" style={{ background: s.color }} />
                {s.name} <small>{s.hostName}</small>
                <button type="button" aria-label={`Remove ${s.name}`} onClick={() => toggle(`${s.hostId}:${s.containerId}`)}>
                  <X />
                </button>
              </span>
            ))}
            <span className="spacer" />
            <span className="t-caption t-tertiary">Interleaved by arrival · order across containers is approximate</span>
          </div>
          <LogViewer sources={sources} combined />
        </>
      )}
    </>
  );
}
