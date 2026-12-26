/**
 * The one install command's pinned lines, and the lines that clean up a removed host's machine
 * (`L2-M5-W23` D5, `L2-M5-W24` D16, D-415). They live once, in
 * `apps/backend/internal/install/command.txt`; the web cannot read that file at runtime, so this is
 * a mirror held equal to it by `installCommand.test.ts`. Never add, join or reorder a line here.
 * Pure and React-free.
 */

export type InstallUse = "enroll" | "rotate" | "upgrade" | "cleanup";

export const INSTALL_COMMAND: Readonly<Record<InstallUse, readonly string[]>> = {
  enroll: [
    "T=<token>",
    "P=<pin>",
    "U=<url>/install",
    "H=<host_id>",
    "L=<limit>",
    '{ curl -fsSk --pinnedpubkey "$P" "$U" || echo ":;exit 1"; } | T=$T H=$H L=$L sh',
  ],
  rotate: ["T=<token>", "P=<pin>", "U=<url>/install", "H=<host_id>", '{ curl -fsSk --pinnedpubkey "$P" "$U" || echo ":;exit 1"; } | T=$T H=$H sh'],
  upgrade: ["P=<pin>", "U=<url>/install", "H=<host_id>", '{ curl -fsSk --pinnedpubkey "$P" "$U" || echo ":;exit 1"; } | H=$H sh'],
  cleanup: [
    "H=<host_id>",
    "cd ~/${H:?} && docker compose --env-file agent.env down &&",
    "cd ~ && rm -rf ~/$H &&",
    "docker image rm docker-observability-agent docker-observability-agent:previous",
  ],
};

/** Q10: how much of Docker's existing log history a new host sends. Part of the command, never of the API (D-407). */
export const LOG_HISTORY = { days30: "720h", everything: "0" } as const;

/** Every value but `limit` must already have passed `adminHosts.ts`'s closed patterns (D26). */
export type EnrollValues = { token: string; pin: string; url: string; hostId: string; limit: string };

/** One use's lines, filled in one pass and joined with "\n", without a trailing newline. */
function fill(use: InstallUse, values: Partial<EnrollValues>): string {
  const by: Readonly<Record<string, string | undefined>> = { "<token>": values.token, "<pin>": values.pin, "<url>": values.url, "<host_id>": values.hostId, "<limit>": values.limit };
  return INSTALL_COMMAND[use].map((line) => line.replace(/<token>|<pin>|<url>|<host_id>|<limit>/g, (placeholder) => by[placeholder] ?? placeholder)).join("\n");
}

export const enrollCommand = (values: EnrollValues): string => fill("enroll", values);
export const rotateCommand = (values: { token: string; pin: string; url: string; hostId: string }): string => fill("rotate", values);
export const upgradeCommand = (values: { pin: string; url: string; hostId: string }): string => fill("upgrade", values);
export const cleanupCommand = (hostId: string): string => fill("cleanup", { hostId });
