/**
 * The one install command's pinned lines (`L2-M5-W23` D5, D-415). They live once, in
 * `apps/backend/internal/install/command.txt`; the web cannot read that file at runtime, so this is
 * a mirror held equal to it by `installCommand.test.ts`. Never add, join or reorder a line here.
 * Pure and React-free. W23 shows only `enroll`; the other two uses wait for their pages.
 */

export type InstallUse = "enroll" | "rotate" | "upgrade";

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
};

/** Q10: how much of Docker's existing log history a new host sends. Part of the command, never of the API (D-407). */
export const LOG_HISTORY = { days30: "720h", everything: "0" } as const;

/** Every value but `limit` must already have passed `adminHosts.ts`'s closed patterns (D26). */
export type EnrollValues = { token: string; pin: string; url: string; hostId: string; limit: string };

/** The six lines, filled in one pass and joined with "\n", without a trailing newline. */
export function enrollCommand(values: EnrollValues): string {
  const fill: Readonly<Record<string, string>> = { "<token>": values.token, "<pin>": values.pin, "<url>": values.url, "<host_id>": values.hostId, "<limit>": values.limit };
  return INSTALL_COMMAND.enroll.map((line) => line.replace(/<token>|<pin>|<url>|<host_id>|<limit>/g, (placeholder) => fill[placeholder] ?? placeholder)).join("\n");
}
