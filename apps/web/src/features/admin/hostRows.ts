/**
 * `/admin/hosts` without React (`L2-M5-W23` §6.6, `L2-M5-W24` §6.4): the join of the issuer's list with
 * the fleet, which buttons a host gets, and every sentence a state, a failure or a central problem gets.
 *
 * The admin list decides which hosts exist and what they are called; the fleet supplies status,
 * version, last seen and agent id (D32). What a host allows is the issuer's answer alone (D-400).
 */

import { mayHaveChanged, type HostFailure } from "@/lib/api/adminHosts";
import { ErrorCode, type AdminHost, type EnrollmentProblem, type Host } from "@/lib/api/types";
import { formatDateTime } from "@/lib/format";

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

/** `off` is a button that is shown disabled, with its reason in the host's notes; `absent` is no button (`L2-M5-W24` D8). */
export type ButtonState = "absent" | "off" | "on";
export type HostButtons = {
  /** `restart`: the token starts a waiting or interrupted rotation again (D20). */
  token: { state: ButtonState; label: "Rotate" | "New token"; restart: boolean };
  finish: ButtonState;
  remove: ButtonState;
};

/**
 * `L2-M5-W24` D4, D5: the issuer allows **Finish**, and the page holds it back, because nobody has seen
 * the agent restart since the new identity was issued. A Finish that has begun is never held back. This
 * only ever withholds; it offers nothing that `actions` lacks (D6).
 */
export const finishHeldBack = (host: AdminHost): boolean =>
  host.actions.includes("finish") && !(host.rotation !== null && (host.rotation.previousRevoked || host.rotation.restartedAt !== null));

function tokenButton(host: AdminHost): HostButtons["token"] {
  if (isManagedByCentral(host)) return { state: "off", label: "Rotate", restart: false };
  // D9: "New token" wherever a token or a rotation already exists, which is the name `agent enroll` uses (D-413).
  if (host.actions.includes("new_token")) return { state: "on", label: host.state !== "pending" && host.token === null ? "Rotate" : "New token", restart: false };
  if (host.actions.includes("restart_rotation")) return { state: "on", label: "New token", restart: true };
  return { state: "absent", label: "New token", restart: false };
}

/** `L2-M5-W24` §6.4: what of Rotate, Finish and Remove the host shows. The issuer's `actions` decide (D-400). */
export function buttonsOf(host: AdminHost): HostButtons {
  const token = tokenButton(host);
  if (host.state === "pending") return { token, finish: "absent", remove: "absent" };
  if (isManagedByCentral(host)) return { token, finish: "absent", remove: "off" };
  return {
    token,
    finish: !host.actions.includes("finish") ? "absent" : finishHeldBack(host) ? "off" : "on",
    remove: host.actions.includes("remove") ? "on" : host.protected === "last_host" ? "off" : "absent",
  };
}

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
  "This host has an identity, but it has not reported since the backend started. If the installation did not finish there, use Rotate to get a new command.";
const MANAGED = "`make up` on the central server manages and upgrades this host. It cannot be rotated or removed here. Only its name and description can be changed.";
const LAST_HOST = "This is the last registered host, and one is always needed. Add another host before you remove this one.";

/** D2–D5: no sentence here says that a restart proves which identity the agent uses, because it does not. */
function rotationNote(host: AdminHost): string {
  if (isManagedByCentral(host)) return "This host has a new identity beside its old one, and both work. Finish the rotation on the central server: runbook §4.";
  if (host.rotation?.previousRevoked) return "Finishing this rotation was cut off. The old identity is already revoked. Choose Finish again to complete it.";
  if (host.rotation !== null && host.rotation.restartedAt !== null) {
    return `The agent restarted on ${formatDateTime(host.rotation.restartedAt)}, after its new identity was issued. That alone does not show which identity it uses. Finish when the command on the host has ended with \`host ${host.hostId} is connected\`.`;
  }
  const held =
    "This host has a new identity beside its old one, and both work. Finish revokes the old one. It is not offered yet, because the backend has not seen the agent restart since the new identity was issued. After a restart of the central server it cannot know about earlier restarts. Paste the command below on the host: it restarts the agent with the identity stored there. Then reload the list.";
  return host.holdsOwnKey ? held : `${held} \`hostctl\` started this rotation: copy the new \`.creds\` file to the host first (runbook §4).`;
}

function interruptedNote(host: AdminHost): string {
  const what = "A new token for this host was cut off halfway. The newer identity is revoked and the older one is valid.";
  return host.actions.includes("restart_rotation") ? `${what} Use New token to complete it and get a new command.` : `${what} Check the host on the central server: runbook §6.`;
}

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
      notes.push({ text: rotationNote(admin) });
      break;
    case "rotation_interrupted":
      notes.push({ text: interruptedNote(admin) });
      break;
    case "removal_interrupted":
      notes.push({ text: "This host’s identity is revoked, but the host is still listed. Remove it again to complete the removal." });
      break;
    case "needs_cli":
      notes.push({ text: NEEDS_CLI, code: admin.cliHint });
      break;
  }
  if (isManagedByCentral(admin)) notes.push({ text: MANAGED });
  if (admin.protected === "last_host") notes.push({ text: LAST_HOST });
  return notes;
}

/** D25: why no token is handed out now. The list carries only the code. */
export const PROBLEM_TEXT: Readonly<Record<Exclude<EnrollmentProblem, "">, string>> = {
  loopback:
    "New hosts cannot connect yet, and no host can get a new token: NATS_PUBLISH_ADDR is a loopback address, so only this machine reaches the central server. Set it as in the operator runbook §1, then run make up.",
  not_on_certificate:
    "New hosts cannot connect yet, and no host can get a new token: NATS_PUBLISH_ADDR is not on the server’s certificate. Add it to NATS_TLS_SERVER_NAMES as in the operator runbook §1, then run make up.",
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

/** The issuer's messages end without a full stop; what follows one here is another sentence. */
const sentence = (text: string): string => (/[.!?]$/.test(text) ? text : `${text}.`);

/** D23: the same for a change, which may have been made although it failed. The caller reloads the list then. */
export function changeFailureText(failure: HostFailure, adding = false): string {
  if (!mayHaveChanged(failure)) return failureText(failure);
  return `${sentence(failureText(failure))} The change may have been made. The list was loaded again: check it before you repeat this.${adding ? " If the host is listed, use New token on it." : ""}`;
}

/**
 * `L2-M5-W24` D24: for Finish, Remove and a restarted rotation. A change that was made in part comes with
 * the issuer's own way on ("Repeat this…"), which "check it before you repeat this" would contradict.
 */
export const actionFailureText = (failure: HostFailure): string =>
  failure.changed === true && failure.message !== null ? `${sentence(failure.message)} The list was loaded again.` : changeFailureText(failure);

/** `L2-M5-W24` D28: after a Finish or a Remove whose answer named a retired file. Its path is not shown. */
export const RETIRED_FILE_TEXT = "The old key is revoked. Its file on the central server is deleted at the next `make up`.";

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
