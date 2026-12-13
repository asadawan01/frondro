"use client";

/**
 * One Docker lifecycle event (§20, §5.4), as the timeline and the "recent events" panels draw
 * it. Moved out of `EventsPage.tsx` by `MVP-M4-W03` so that wired surfaces (the host summary,
 * the container events tab) can render a row without importing the page that still reads the
 * mock world — the D3 shape: a declaration moves, it is not rewritten.
 *
 * It renders the real `docker_event` envelope (`@/types/envelopes`), which is authoritative
 * (§4.0 :98-102). That is **seven** actions, not the prototype's nine, and it carries `image`
 * and no `exitCode` (`MVP-M3-B13` D3/D4) — so there is no exit-code badge to draw and no
 * "exited unexpectedly" variant to derive.
 */

import { CircleX, PencilLine, Play, Plus, RotateCw, Square, Trash2, type LucideIcon } from "lucide-react";
import Link from "next/link";

import { formatClock, formatDay } from "@/lib/format";
import type { DockerAction, DockerEvent } from "@/types/envelopes";

type Tone = "green" | "orange" | "red" | "yellow" | "blue" | "gray";
export type Look = { icon: LucideIcon; tone: Tone; verb: string };

export const LOOK: Record<DockerAction, Look> = {
  create: { icon: Plus, tone: "blue", verb: "was created" },
  start: { icon: Play, tone: "green", verb: "started" },
  stop: { icon: Square, tone: "gray", verb: "stopped" },
  die: { icon: CircleX, tone: "gray", verb: "exited" },
  destroy: { icon: Trash2, tone: "gray", verb: "was removed" },
  restart: { icon: RotateCw, tone: "orange", verb: "restarted" },
  rename: { icon: PencilLine, tone: "gray", verb: "was renamed" },
};

/** One event. Shared with the host summary's "Recent events" so the two never drift apart. */
export function EventRow({ event, showDay }: { event: DockerEvent; showDay?: boolean }): React.JSX.Element {
  const look = LOOK[event.action];
  // "Arrived just now" is a property of the moment it is drawn, so it is read at draw time.
  // eslint-disable-next-line react-hooks/purity
  const fresh = Date.now() - Date.parse(event.timestamp) < 3000;
  const day = showDay ? formatDay(event.timestamp) : null;
  return (
    <Link href={`/hosts/${event.hostId}/containers/${event.containerId}`} className={`group__row ins-row-link ins-event ${fresh ? "is-new" : ""}`}>
      <span className={`tile ins-tint ${look.tone === "gray" ? "" : `ins-tint--${look.tone}`}`}>
        <look.icon />
      </span>
      <span className="group__label">
        <span>
          <strong className="t-body-strong">{event.containerName}</strong> {look.verb}
        </span>
        <small>{event.hostId}</small>
      </span>
      <span className="ins-event__time">
        {day && day !== "Today" ? `${day}, ` : ""}
        {formatClock(event.timestamp)}
      </span>
    </Link>
  );
}
