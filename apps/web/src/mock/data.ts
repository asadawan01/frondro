/** Seed records for the screens beyond the MVP: people, permissions, the audit trail (§16, §47). */

import type { AuditEvent, Me, User } from "@/types/api";

const MIN = 60_000;
const HOUR = 60 * MIN;
const DAY = 24 * HOUR;
const ago = (ms: number): string => new Date(Date.now() - ms).toISOString();

/** Sign-in accounts. Any password works except the literal word "wrong". */
export const ACCOUNTS: Record<string, Me> = {
  admin: { username: "admin", displayName: "Alex Morgan", email: "alex@example.com", role: "admin" },
  operator: { username: "operator", displayName: "Maya Lindqvist", email: "maya@example.com", role: "operator" },
  viewer: { username: "viewer", displayName: "Tomás Reyes", email: "tomas@example.com", role: "viewer" },
};

export const users: User[] = [
  { userId: "usr_01", displayName: "Alex Morgan", email: "alex@example.com", role: "admin", lastActiveAt: ago(2 * MIN), status: "active", identity: "oidc", access: "all" },
  { userId: "usr_02", displayName: "Maya Lindqvist", email: "maya@example.com", role: "operator", lastActiveAt: ago(26 * MIN), status: "active", identity: "oidc", access: [{ hostId: "host_01", containers: "all" }, { hostId: "host_prod_eu_02", containers: "all" }] },
  { userId: "usr_03", displayName: "Tomás Reyes", email: "tomas@example.com", role: "viewer", lastActiveAt: ago(3 * HOUR), status: "active", identity: "oidc", access: [{ hostId: "host_01", containers: ["api", "web"] }] },
  { userId: "usr_04", displayName: "Priya Natarajan", email: "priya@example.com", role: "operator", lastActiveAt: ago(1 * DAY), status: "active", identity: "password", access: [{ hostId: "host_stg_01", containers: "all" }] },
  { userId: "usr_05", displayName: "Jonas Weber", email: "jonas@example.com", role: "viewer", lastActiveAt: ago(9 * DAY), status: "suspended", identity: "password", access: [{ hostId: "host_stg_01", containers: ["api"] }] },
  { userId: "usr_06", displayName: "Lena Fischer", email: "lena@example.com", role: "viewer", lastActiveAt: null, status: "invited", identity: "oidc", access: [{ hostId: "host_prod_eu_02", containers: ["worker"] }] },
];

export const auditEvents: AuditEvent[] = [
  { auditId: "aud_1042", timestamp: ago(2 * MIN), actor: "alex@example.com", category: "auth", action: "user.login", target: "session", detail: "Signed in with SSO", ip: "203.0.113.24", outcome: "success" },
  { auditId: "aud_1041", timestamp: ago(14 * MIN), actor: "tomas@example.com", category: "access", action: "channel.subscribe", target: "logs · production-01 / postgres", detail: "Not permitted to view this container", ip: "198.51.100.7", outcome: "denied" },
  { auditId: "aud_1040", timestamp: ago(26 * MIN), actor: "maya@example.com", category: "container", action: "container.restart", target: "production-01 / worker", detail: "Restart requested", ip: "203.0.113.88", outcome: "success" },
  { auditId: "aud_1039", timestamp: ago(3 * HOUR), actor: "alex@example.com", category: "permission", action: "access.grant", target: "tomas@example.com", detail: "Granted production-01: api, web", ip: "203.0.113.24", outcome: "success" },
  { auditId: "aud_1038", timestamp: ago(5 * HOUR), actor: "alex@example.com", category: "permission", action: "role.change", target: "maya@example.com", detail: "viewer → operator", ip: "203.0.113.24", outcome: "success" },
  { auditId: "aud_1037", timestamp: ago(1 * DAY), actor: "system", category: "agent", action: "agent.heartbeat_expired", target: "lab-03", detail: "No heartbeat for 45 s; host marked offline", ip: "—", outcome: "success" },
  { auditId: "aud_1036", timestamp: ago(1 * DAY + 2 * HOUR), actor: "priya@example.com", category: "auth", action: "user.login", target: "session", detail: "Wrong password (3rd attempt)", ip: "192.0.2.61", outcome: "denied" },
  { auditId: "aud_1035", timestamp: ago(2 * DAY), actor: "alex@example.com", category: "agent", action: "agent.credentials_rotated", target: "staging-01", detail: "New NATS identity issued; previous revoked", ip: "203.0.113.24", outcome: "success" },
  { auditId: "aud_1034", timestamp: ago(9 * DAY), actor: "alex@example.com", category: "permission", action: "user.suspend", target: "jonas@example.com", detail: "Account suspended", ip: "203.0.113.24", outcome: "success" },
  { auditId: "aud_1033", timestamp: ago(40 * DAY), actor: "alex@example.com", category: "host", action: "host.register", target: "lab-03", detail: "Host created; enrollment token issued", ip: "203.0.113.24", outcome: "success" },
  { auditId: "aud_1032", timestamp: ago(40 * DAY - 4 * MIN), actor: "agent_02fd4e", category: "agent", action: "agent.enroll", target: "lab-03", detail: "Enrollment token redeemed; agent bound to host", ip: "10.0.4.19", outcome: "success" },
  { auditId: "aud_1031", timestamp: ago(41 * DAY), actor: "alex@example.com", category: "permission", action: "user.invite", target: "lena@example.com", detail: "Invited as viewer", ip: "203.0.113.24", outcome: "success" },
];
