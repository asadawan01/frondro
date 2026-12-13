import type { HostStatusReasonType, HostStatusValueType } from "@/types/envelopes";
import { HostStatusValue } from "@/types/envelopes";

import type { Host, HostStatusFields } from "./types";

/**
 * Total narrowing of the host status fields, shared by the REST list and the `host_status`
 * envelope (`L1-M4-W01` D14). **No `"use client"` directive**: the authenticated server layout
 * calls `hostsFromBody` before it hands plain props to the shell.
 *
 * Nothing here throws. A status outside the closed domain reads `"unknown"` with no reasons, an
 * unknown reason is dropped (order kept), and a record field of the wrong type reads `null` — so a
 * newer backend degrades to less detail rather than a frozen status. Membership is tested with
 * `Object.hasOwn`, never `in`, because `"toString" in {}` is true.
 */

const STATUSES: Readonly<Record<HostStatusValueType, true>> = { unknown: true, online: true, degraded: true, offline: true };

const REASONS: Readonly<Record<HostStatusReasonType, true>> = {
  heartbeat_late: true,
  heartbeat_expired: true,
  docker_unreachable: true,
  duplicate_agent: true,
  clock_skew: true,
  publish_errors: true,
};

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

const nonEmpty = (value: unknown): value is string => typeof value === "string" && value !== "";
const isStatus = (value: unknown): value is HostStatusValueType => typeof value === "string" && Object.hasOwn(STATUSES, value);
const isReason = (value: unknown): value is HostStatusReasonType => typeof value === "string" && Object.hasOwn(REASONS, value);
const stringOrNull = (value: unknown): string | null => (typeof value === "string" ? value : null);

/** The six status fields of one record, as a fresh object with exactly those keys. */
export function hostStatusFieldsOf(record: Record<string, unknown>): HostStatusFields {
  const { status, reasons, lastSeenAt, agentId, agentVersion, clockOffsetMs } = record;
  const known = isStatus(status);
  return {
    status: known ? status : HostStatusValue.Unknown,
    reasons: known && Array.isArray(reasons) ? reasons.filter(isReason) : [],
    lastSeenAt: stringOrNull(lastSeenAt),
    agentId: stringOrNull(agentId),
    agentVersion: stringOrNull(agentVersion),
    clockOffsetMs: typeof clockOffsetMs === "number" && Number.isFinite(clockOffsetMs) ? clockOffsetMs : null,
  };
}

/** One `GET /api/v1/hosts` item, or `null` when it has no usable `hostId`. Exactly nine keys. */
export function asHost(item: unknown): Host | null {
  if (!isRecord(item) || !nonEmpty(item.hostId)) {
    return null;
  }
  return {
    hostId: item.hostId,
    name: typeof item.name === "string" ? item.name : item.hostId,
    description: typeof item.description === "string" ? item.description : "",
    ...hostStatusFieldsOf(item),
  };
}

/**
 * A `GET /api/v1/hosts` body, or `null` with no `hosts` array. Items that do not narrow are
 * dropped, and a repeated `hostId` loses to its first occurrence (D6).
 */
export function hostsFromBody(body: unknown): Host[] | null {
  if (!isRecord(body) || !Array.isArray(body.hosts)) {
    return null;
  }
  const seen = new Set<string>();
  const hosts: Host[] = [];
  for (const item of body.hosts as unknown[]) {
    const host = asHost(item);
    if (host === null || seen.has(host.hostId)) continue;
    seen.add(host.hostId);
    hosts.push(host);
  }
  return hosts;
}
