/**
 * `/admin/hosts` without React (`L2-M5-W23` §6.6): the join of the issuer's list with the fleet, and
 * every sentence a state, a failure or a central problem gets.
 *
 * The admin list decides which hosts exist and what they are called; the fleet supplies status,
 * version, last seen and agent id (D32). What a host allows is the issuer's answer alone (D-400).
 */

import { mayHaveChanged, type HostFailure } from "@/lib/api/adminHosts";
import { ErrorCode, type AdminHost, type EnrollmentProblem, type Host } from "@/lib/api/types";

/** `admin` is `null` when the list could not be loaded, `live` when the fleet does not know the host or it is pending. */
export type HostRow = { hostId: string; name: string; description: string; admin: AdminHost | null; live: Host | null };

/** The issuer's order, or the fleet's when there is no admin list (D24). */
export function rowsOf(admin: readonly AdminHost[] | null, fleet: readonly Host[]): HostRow[] {
  if (admin === null) return fleet.map((host) => ({ hostId: host.hostId, name: host.name, description: host.description, admin: null, live: host }));
  const byId = new Map(fleet.map((host) => [host.hostId, host]));
  return admin.map((host) => ({
    hostId: host.hostId,
    name: host.name,
    description: host.description,
    admin: host,
    // A pending host has no agent. A host removed a moment ago can still be in the fleet under the same id.
    live: host.state === "pending" ? null : (byId.get(host.hostId) ?? null),
  }));
}

export const isPending = (row: HostRow): boolean => row.admin?.state === "pending";
/** The agent answers, with or without problems. */
export const isReporting = (row: HostRow): boolean => row.live?.status === "online" || row.live?.status === "degraded";
/** `make up` manages these two; they have no directory of their own to upgrade (D7). */
export const isManagedByCentral = (host: AdminHost): boolean => host.protected === "central_agent" || host.protected === "multihost_agent";
/** D1: on a registered host the same action starts a rotation, which needs a **Finish** that is not here yet. */
export const offersNewToken = (host: AdminHost): boolean => host.state === "pending" && host.actions.includes("new_token");

/** The word beside the status, for whatever is unfinished; `null` when nothing is. */
export function stateBadge(host: AdminHost): string | null {
  switch (host.state) {
    case "pending":
      return host.token === null ? "No token" : host.token.expired ? "Token expired" : null;
    case "active":
      return null;
    case "rotation_waiting":
      return "Rotation waiting for Finish";
    case "rotation_interrupted":
      return "Rotation interrupted";
    case "removal_interrupted":
      return "Removal interrupted";
    case "needs_cli":
      return "Needs hostctl";
  }
}

const NEEDS_CLI = "This host needs a command on the central server:";
const NEVER_REPORTED =
  "This host has an identity, but it has not reported since the backend started. If the installation did not finish there, give the host a new identity from the central server: runbook §4.";
const MANAGED = "`make up` on the central server manages and upgrades this host. Only its name and description can be changed here.";

/** The sentences under a host's status, in order. A backtick pair marks code; `code` is a command as the issuer sent it. */
export type Note = { text: string; code?: string };

export function notesOf({ admin, live }: HostRow): Note[] {
  if (admin === null) return [];
  const notes: Note[] = [];
  switch (admin.state) {
    case "pending":
      notes.push({
        text:
          admin.token === null || admin.token.expired
            ? "The host has no usable token. Use New token to get a new command, or Cancel."
            : "Waiting for the command to run on the host. Closed the window with the command? Use New token.",
      });
      break;
    case "active":
      if (live !== null && live.lastSeenAt === null && !isManagedByCentral(admin)) notes.push({ text: NEVER_REPORTED });
      break;
    case "rotation_waiting":
      notes.push({
        text: "This host has a new identity beside its old one, and both work. Finishing the rotation revokes the old one. Until then nothing is cut off. Finish it on the central server: runbook §4.",
      });
      break;
    case "rotation_interrupted":
      notes.push({ text: "A rotation was cut off. The old identity is revoked and a newer one is valid. Check the host on the central server: runbook §6." });
      break;
    case "removal_interrupted":
      notes.push({ text: "This host’s identity is revoked, but the host is still listed. Removing it again completes the removal: runbook §5." });
      break;
    case "needs_cli":
      notes.push({ text: NEEDS_CLI, code: admin.cliHint });
      break;
  }
  if (isManagedByCentral(admin)) notes.push({ text: MANAGED });
  return notes;
}

/** D25: why no token is handed out now. The list carries only the code. */
export const PROBLEM_TEXT: Readonly<Record<Exclude<EnrollmentProblem, "">, string>> = {
  loopback:
    "New hosts cannot connect yet: NATS_PUBLISH_ADDR is a loopback address, so only this machine reaches the central server. Set it as in the operator runbook §1, then run make up.",
  not_on_certificate:
    "New hosts cannot connect yet: NATS_PUBLISH_ADDR is not on the server’s certificate. Add it to NATS_TLS_SERVER_NAMES as in the operator runbook §1, then run make up.",
};

/** D27: shown at the top of the page and again above the command. */
export const PLAIN_HTTP_TEXT =
  "This page is open over plain HTTP. Someone on the network could read the token, or change the command you paste. Open the dashboard over HTTPS, or through localhost (an SSH tunnel), before you add a host.";

export const ADMINS_ONLY = "Only an administrator can manage hosts.";

function ownSentence(code: string): string {
  switch (code) {
    case ErrorCode.Unauthenticated:
      return "Your session has ended. Sign in again to manage hosts.";
    case ErrorCode.Forbidden:
      return ADMINS_ONLY;
    case "timeout":
    case "unavailable":
    case ErrorCode.BadGateway:
      return "The server did not answer.";
    case "bad_body":
      return "The server’s answer could not be read.";
    default:
      return "The server could not complete that. Try again.";
  }
}

/** D22: the backend's message when there is one, else this page's sentence for the code. */
export const failureText = (failure: HostFailure): string => failure.message ?? ownSentence(failure.code);

/** D23: the same for a change, which may have been made although it failed. The caller reloads the list then. */
export function changeFailureText(failure: HostFailure, adding = false): string {
  if (!mayHaveChanged(failure)) return failureText(failure);
  return `${failureText(failure)} The change may have been made. The list was loaded again: check it before you repeat this.${adding ? " If the host is listed, use New token on it." : ""}`;
}

/** D31: a 401 or 403 from any call turns the page into one line. */
export const losesAccess = (failure: HostFailure): boolean => failure.code === ErrorCode.Unauthenticated || failure.code === ErrorCode.Forbidden;

const HOST_ID_MAX = 64;
/** A new id's form (`L1_SCOPE.md` §5 N3), the one rule the page checks itself (D17). Whether an id is free or reserved is the server's answer. */
export const NEW_HOST_ID = /^[a-z0-9_-]{1,64}$/;

/** An id from a name: "Web server 1" → `host_web_server_1`. Empty while the name gives nothing to build on. */
export function suggestHostId(name: string): string {
  const slug = name
    .toLowerCase()
    .replace(/[^a-z0-9_-]+/g, "_")
    .replace(/^_+|_+$/g, "");
  return slug === "" ? "" : `host_${slug}`.slice(0, HOST_ID_MAX);
}
