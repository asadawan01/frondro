"use client";

/**
 * NOT product UI. A reviewer's remote control for the states a static mock can never show:
 * connection loss, dropped messages, redelivery, restarts, an agent going dark, other roles.
 * Each button drives the mock the same way the real system would drive the browser.
 */

import { CopyPlus, FlaskConical, Play, Power, RotateCw, ServerOff, Square, Tags, TriangleAlert, Unplug, WifiOff, X, Zap } from "lucide-react";
import { usePathname } from "next/navigation";
import { useEffect } from "react";

import { useWorldVersion } from "@/mock/hooks";
import { useSession } from "@/lib/session";
import { protoFlags, useStore } from "@/lib/store";
import { simulate } from "@/mock/realtime";
import { world } from "@/mock/world";
import { Segmented, Switch } from "@/ui/controls";
import { toast } from "@/ui/feedback";
import type { Role } from "@/types/api";

export function PrototypePanel(): React.JSX.Element {
  useWorldVersion();
  const flags = useStore(protoFlags);
  const { role, me, viewAs } = useSession();
  // `useMatch` has no App Router twin; the path is parsed from `usePathname()` instead.
  const pathname = usePathname();
  const segments = pathname.split("/").filter(Boolean);
  const hostId = segments[0] === "hosts" ? segments[1] : undefined;
  const containerId = segments[0] === "hosts" && segments[2] === "containers" ? segments[3] : undefined;
  const host = hostId ? world.host(hostId) : undefined;
  const container = hostId && containerId ? world.container(hostId, containerId) : undefined;
  const noContainer = !container;

  // Review links: ?demo=drop|drop-fail|backpressure|redeliver|burst|restart|stop|offline|scope
  // fires that scenario once the stream has had a moment to open.
  useEffect(() => {
    const demo = new URLSearchParams(window.location.search).get("demo");
    if (!demo) return;
    const timer = window.setTimeout(() => {
      if (demo === "scope") protoFlags.set({ showScope: true });
      else if (demo === "drop") simulate.dropConnection(5000, true);
      else if (demo === "drop-fail") simulate.dropConnection(5000, false);
      else if (demo === "offline" && hostId) simulate.hostOffline(hostId);
      else if (hostId && containerId) {
        if (demo === "backpressure") simulate.backpressure(hostId, containerId);
        else if (demo === "redeliver") simulate.redeliver(hostId, containerId);
        else if (demo === "burst") simulate.burst(hostId, containerId);
        else if (demo === "restart") simulate.restartContainer(hostId, containerId);
        else if (demo === "stop") simulate.stopContainer(hostId, containerId);
      }
    }, 1500);
    return () => window.clearTimeout(timer);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  const run = (label: string, action: () => void) => () => {
    action();
    toast(label);
  };

  if (!flags.panelOpen) {
    return (
      <button type="button" className="proto-fab" onClick={() => protoFlags.set({ panelOpen: true })}>
        <FlaskConical />
        Prototype
      </button>
    );
  }

  return (
    <>
      <button type="button" className="proto-fab" onClick={() => protoFlags.set({ panelOpen: false })}>
        <X />
        Close
      </button>
      <section className="proto" aria-label="Prototype controls">
        <div className="proto__head">
          <h2 className="t-headline">Prototype controls</h2>
          <p>Not part of the app. Trigger the states the design has to handle.</p>
        </div>
        <div className="proto__body">
          <div className="proto__group">CONNECTION · §12.2</div>
          <button type="button" className="proto__item" onClick={run("Connection dropped for 5 s", () => simulate.dropConnection(5000, true))}>
            <Unplug />
            <span>
              Drop WebSocket, then recover
              <small>Centrifugo history replays the gap</small>
            </span>
          </button>
          <button type="button" className="proto__item" onClick={run("Connection dropped; recovery will fail", () => simulate.dropConnection(5000, false))}>
            <WifiOff />
            <span>
              Drop WebSocket, recovery fails
              <small>Gap too large → “lines may be missing”</small>
            </span>
          </button>

          <div className="proto__group">THIS LOG STREAM · §11, §6.10 {noContainer && "— open a container"}</div>
          <button type="button" className="proto__item" disabled={noContainer} onClick={run("Agent dropped 1,842 lines", () => simulate.backpressure(hostId!, containerId!))}>
            <TriangleAlert />
            <span>
              Backpressure: drop 1,842 lines
              <small>stream_warning + a sequence gap</small>
            </span>
          </button>
          <button type="button" className="proto__item" disabled={noContainer} onClick={run("Last batch redelivered", () => simulate.redeliver(hostId!, containerId!))}>
            <CopyPlus />
            <span>
              Redeliver the last batch
              <small>Dedupe should swallow it silently</small>
            </span>
          </button>
          <button type="button" className="proto__item" disabled={noContainer} onClick={run("Burst started", () => simulate.burst(hostId!, containerId!))}>
            <Zap />
            <span>
              Burst: ~1,600 lines/s for 6 s
              <small>Virtualisation and the buffer cap</small>
            </span>
          </button>

          <div className="proto__group">THIS CONTAINER · §29.1–29.2</div>
          <button type="button" className="proto__item" disabled={noContainer} onClick={run("Restarting container", () => simulate.restartContainer(hostId!, containerId!))}>
            <RotateCw />
            <span>
              Restart
              <small>New stream generation, sequence back to 0</small>
            </span>
          </button>
          {container?.state === "running" || container?.state === "paused" ? (
            <button type="button" className="proto__item" onClick={run("Container stopped", () => simulate.stopContainer(hostId!, containerId!))}>
              <Square />
              <span>
                Stop
                <small>stream_status: container_stopped</small>
              </span>
            </button>
          ) : (
            <button type="button" className="proto__item" disabled={noContainer} onClick={run("Container started", () => simulate.startContainer(hostId!, containerId!))}>
              <Play />
              <span>Start</span>
            </button>
          )}

          <div className="proto__group">THIS HOST · §29.3 {!host && "— open a host"}</div>
          {host?.status === "online" ? (
            <button type="button" className="proto__item" onClick={run("Agent heartbeats stopped", () => simulate.hostOffline(host.hostId))}>
              <ServerOff />
              <span>
                Agent loses NATS
                <small>Degraded, then offline after heartbeat expiry</small>
              </span>
            </button>
          ) : (
            <button type="button" className="proto__item" disabled={!host} onClick={run("Agent reconnected", () => simulate.hostOnline(host!.hostId))}>
              <Power />
              <span>
                Agent reconnects
                <small>Streams reopen under a new generation</small>
              </span>
            </button>
          )}

          <div className="proto__group">VIEW AS · §16</div>
          <Segmented<Role>
            label="View as role"
            value={role}
            onChange={(next) => viewAs(next === me?.role ? null : next)}
            options={[
              { value: "admin", label: "Admin" },
              { value: "operator", label: "Operator" },
              { value: "viewer", label: "Viewer" },
            ]}
          />

          <div className="proto__group">REVIEW</div>
          <div className="proto__item" style={{ cursor: "default" }}>
            <Tags />
            <span className="grow">
              Scope badges
              <small>Mark what is MVP and what comes later</small>
            </span>
            <Switch label="Scope badges" checked={flags.showScope} onChange={(showScope) => protoFlags.set({ showScope })} />
          </div>
        </div>
      </section>
    </>
  );
}
