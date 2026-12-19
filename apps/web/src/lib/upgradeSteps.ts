/**
 * The remote upgrade's pinned command lines, for the "Upgrade this host" panel (`L2-M4-W21` D3, D4,
 * D8). D-374: the lines live once, in `scripts/hostctl/upgrade_steps.txt`; the web cannot read
 * `scripts/` at runtime, so this is a mirror held equal to the file by `upgradeSteps.test.ts`. Pure,
 * React-free and total: nothing here parses or throws.
 */

/** The steps file's three groups, in its order. */
export type UpgradeSteps = { readonly central: readonly string[]; readonly remote: readonly string[]; readonly note: string };

/** D-374's single source, mirrored (D3). */
export const UPGRADE_STEPS: UpgradeSteps = {
  central: ["make agent-upgrade-pack", "scp -p <state>/upgrade/<version>/* <remote>:<host_id>/"],
  remote: [
    "cd ~/<host_id>",
    "docker load -i agent-image.tar",
    "docker compose --env-file agent.env up -d",
    "docker compose --env-file agent.env logs --tail 20 agent",
  ],
  note: "Upgrade the central host first: an agent with the log archive on exits 1 while it is newer than the central stack.",
};

/** D4: one pass, `<host_id>` and `<version>` only, as Go's `strings.NewReplacer`; `<state>` and `<remote>` stay. */
export function renderUpgradeSteps(hostId: string, version: string): UpgradeSteps {
  const fill = (line: string): string => line.replace(/<host_id>|<version>/g, (placeholder) => (placeholder === "<host_id>" ? hostId : version));
  return { central: UPGRADE_STEPS.central.map(fill), remote: UPGRADE_STEPS.remote.map(fill), note: UPGRADE_STEPS.note };
}

/** D8: the optional first-start age floor. 720h = 30 days. */
export const BACKFILL_FLOOR = "720h";

/** D8: W21's own lines (not D-374's source): cd, a backup, then the append (runbook §9.5's form). */
export function backfillFloorLines(hostId: string): string[] {
  return [`cd ~/${hostId}`, "cp -p agent.env ~/agent.env.bak", `printf '\\nLOG_ARCHIVE_BACKFILL_MAX_AGE=${BACKFILL_FLOOR}\\n' >> agent.env`];
}
