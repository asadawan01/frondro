/**
 * The connect-node gRPC transport to `sre-agent` (`L2-M3-W04` D24), and the only importer of
 * `@connectrpc/connect-node`. Server-only: it is reached from `agent.ts`, which no Client Component
 * imports, so the agent address never enters a client bundle (invariant 2).
 *
 * One transport per address, cached, so every request shares one HTTP/2 session. No
 * `pingIntervalMs`: grpc core allows a ping without data at most every 5 min and answers a second
 * strike with `GOAWAY ENHANCE_YOUR_CALM` (spec §7 F8), which would surface as `RESOURCE_EXHAUSTED`
 * and, by D8, as an endless SSE close-and-reconnect. No `defaultTimeoutMs`: deadlines are per call
 * (spec §6.6). `readMaxBytes` stays at its default (D24). This module is the routes' test seam.
 */

import type { Transport } from "@connectrpc/connect";
import { createGrpcTransport } from "@connectrpc/connect-node";

/** Invariant 5: the HTTP/2 connect bound, below `SRE_UNARY_TIMEOUT_MS`, so a dead address is `UNAVAILABLE`, not a deadline. */
export const SRE_CONNECT_TIMEOUT_MS = 5_000;

const transports = new Map<string, Transport>();

/** The cached transport for `addr` (`host:port`, plaintext inside the compose network, invariant 10). */
export function agentTransport(addr: string): Transport {
  let transport = transports.get(addr);
  if (transport === undefined) {
    transport = createGrpcTransport({ baseUrl: `http://${addr}`, connectTimeoutMs: SRE_CONNECT_TIMEOUT_MS });
    transports.set(addr, transport);
  }
  return transport;
}
