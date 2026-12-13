/**
 * The browser side of the Centrifugo channel names.
 *
 * The authority is `apps/backend/internal/centrifugo/channel.go:33-43` — `LogsChannel` and
 * `StatsChannel` build the strings the backend publishes to, and these build the strings the
 * browser subscribes to.
 * They must produce the same bytes or the subscribe silently receives nothing.
 *
 * **Constructed, never quoted (D16).** Invariant 4's rule is that a transport name is built
 * from parts, so the two spellings cannot drift behind a literal. No full channel literal
 * exists anywhere in `apps/web`.
 *
 * These are Centrifugo channels, **not** NATS subjects (`channel.go:24-25`): they carry no NATS
 * subject prefix at all, and `packages/subjects` is untouched by this module. (Writing that
 * prefix here, even inside this comment, trips the `no-subject-literals` gate — as it should.)
 *
 * Centrifugo takes a channel's namespace from the text before the **first** `:`
 * (`channel.go:7-9`), so `logs:<hostId>:<containerId>` lands in the `logs` namespace of
 * `deploy/centrifugo/config.json` and the second colon is ordinary channel text.
 *
 * The Go/TypeScript duplication is deliberate and recorded as **R1**: there is no shared
 * source and no cross-language test. A generated constant is unowned — flagged for
 * `MVP-M3-B10`.
 */

/** `channel.go:28` — the namespace, the one place `"logs"` is written on this side. */
const LOGS_NAMESPACE = "logs";

/**
 * `logs:<hostId>:<containerId>` — the channel one container's log batches are published to.
 *
 * Total, like its Go twin: validating the two ids belongs to the caller. `containerId` is the
 * **full 64-hex id**, never truncated (`channel.go:11-13` D11) — a truncation here makes the
 * subscribe miss with no error anywhere.
 */
export function logsChannel(hostId: string, containerId: string): string {
  return LOGS_NAMESPACE + ":" + hostId + ":" + containerId;
}

/** `channel.go:29` — the one place `"stats"` is written on this side (`MVP-M4-W09` D2). */
const STATS_NAMESPACE = "stats";

/**
 * `stats:<hostId>:<containerId>` — the channel one container's stats samples are published to
 * (`channel.go:39-43`). Total, and the full 64-hex id, never truncated, for the same reason as
 * `logsChannel`. The `stats` namespace keeps no history and offers no recovery
 * (`deploy/centrifugo/config.json`), so a subscriber on it asks for neither.
 */
export function statsChannel(hostId: string, containerId: string): string {
  return STATS_NAMESPACE + ":" + hostId + ":" + containerId;
}

/** `channel.go:28-30,45-50` — the one place `"events"` is written on this side (`MVP-M4-W11`). */
const EVENTS_NAMESPACE = "events";

/**
 * `events:<hostId>` — one host's container lifecycle events (`channel.go:48-50`). Total, like its
 * Go twin. The `events` namespace keeps history for recovery on reconnect but grants no
 * `history()` call to a subscriber, so a subscriber on it never asks for one (W11 D14).
 */
export function eventsChannel(hostId: string): string {
  return EVENTS_NAMESPACE + ":" + hostId;
}
