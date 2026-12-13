"use client";

/**
 * Docker lifecycle events (§20, §5.4): what `events:<host_id>` carries, as a timeline. New events
 * arrive over the channel and rise in at the top; nothing here polls.
 *
 * Roadmap until `MVP-M4-W11` wires it to the real `events:<hostId>` channel (D8). `EventRow`
 * moved to its own module so wired surfaces can draw a row without reaching the mock layer.
 */

import { Activity } from "lucide-react";
import { useMemo, useState, useSyncExternalStore } from "react";

import { formatDay } from "@/lib/format";
import { useWorldVersion } from "@/mock/hooks";
import { realtime } from "@/mock/realtime";
import { world } from "@/mock/world";
import { Toolbar } from "@/shell/AppShell";
import { Segmented, Select } from "@/ui/controls";
import { Empty, ScopeTag } from "@/ui/feedback";
import type { DockerAction, DockerEvent } from "@/types/envelopes";

import { EventRow } from "./EventRow";

type Kind = "all" | "starts" | "stops" | "failures";

const STARTS: DockerAction[] = ["create", "start", "restart"];
const STOPS: DockerAction[] = ["stop", "die", "destroy"];

function matches(kind: Kind, e: DockerEvent): boolean {
  if (kind === "starts") return STARTS.includes(e.action);
  if (kind === "stops") return STOPS.includes(e.action);
  // The authoritative envelope carries no exit code (MVP-M3-B13 D3), so "failure" is exactly
  // "the container died" until the wire says more.
  if (kind === "failures") return e.action === "die";
  return true;
}

export function EventsPage(): React.JSX.Element {
  useWorldVersion();
  const count = useSyncExternalStore(realtime.onEvent, () => realtime.events().length);
  const [hostId, setHostId] = useState<string>("all");
  const [kind, setKind] = useState<Kind>("all");

  const forHost = useMemo(
    () => realtime.events().filter((e) => hostId === "all" || e.hostId === hostId),
    // `count` is the change signal: the log array is appended to in place.
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [hostId, count],
  );

  const days = useMemo(() => {
    const groups: { day: string; events: DockerEvent[] }[] = [];
    for (let i = forHost.length - 1; i >= 0; i--) {
      const event = forHost[i]!;
      if (!matches(kind, event)) continue;
      const day = formatDay(event.timestamp);
      const last = groups[groups.length - 1];
      if (last && last.day === day) last.events.push(event);
      else groups.push({ day, events: [event] });
    }
    return groups;
  }, [forHost, kind]);

  const countOf = (k: Kind): number => forHost.filter((e) => matches(k, e)).length;

  return (
    <>
      <Toolbar title="Events" subtitle="Container lifecycle, as it happens">
        <Select
          label="Host"
          value={hostId}
          onChange={setHostId}
          style={{ width: 170 }}
          options={[{ value: "all", label: "All hosts" }, ...world.hosts().map((h) => ({ value: h.hostId, label: h.name }))]}
        />
        <Segmented<Kind>
          label="Event type"
          value={kind}
          onChange={setKind}
          options={[
            { value: "all", label: "All", count: countOf("all") },
            { value: "starts", label: "Starts", count: countOf("starts") },
            { value: "stops", label: "Stops", count: countOf("stops") },
            { value: "failures", label: "Failures", count: countOf("failures") },
          ]}
        />
        <span className="ins-live" role="status">
          <span className="dot dot--green dot--pulse" />
          Live
        </span>
      </Toolbar>
      <div className="page">
        <div className="page__inner page__inner--narrow page-enter">
          <div className="page__head">
            <div className="col grow">
              <div className="row">
                <h1 className="t-title1">Events</h1>
                <ScopeTag scope="mvp" section="§20" />
              </div>
              <p className="page__lede">Starts, stops, restarts and exits from every host you can see. New events appear here the moment Docker reports them.</p>
            </div>
          </div>

          {days.length === 0 ? (
            <Empty icon={Activity} title="No events match">
              Nothing of this kind has happened on {hostId === "all" ? "any host" : (world.host(hostId)?.name ?? "this host")} recently. Try another filter.
            </Empty>
          ) : (
            days.map((group) => (
              <section key={group.day}>
                <div className="ins-day">
                  <h2 className="t-section">{group.day.toUpperCase()}</h2>
                  <span className="t-caption t-tertiary">
                    {group.events.length} {group.events.length === 1 ? "event" : "events"}
                  </span>
                </div>
                <div className="group">
                  {group.events.map((event) => (
                    <EventRow key={event.eventId} event={event} />
                  ))}
                </div>
              </section>
            ))
          )}

          <p className="group-note">
            Events are held briefly by the platform, so a short backend interruption is replayed rather than lost. The container list also reconciles directly with each agent, so it never depends on events alone.
          </p>
        </div>
      </div>
    </>
  );
}
