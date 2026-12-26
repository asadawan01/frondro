/**
 * The machine-readable form of `MVP_MILESTONE_4_TASK_LIST.md` §4.0 :104-122 and
 * `MVP_SCOPE.md` §4.1 :373-399: every copied surface, and which of the three dispositions it
 * ended up in.
 *
 *  - **wired** — runs on the real REST relays and Centrifugo channels; reachable by default.
 *  - **client-only** — needs no data source at all; kept exactly as copied, reachable.
 *  - **roadmap** — would otherwise show mock data; reachable only behind `NEXT_PUBLIC_ROADMAP_UI`.
 *
 * `owner` is the M4 task that owns the surface, or `null` where §4.0 assigns none because the
 * feature is deferred outright. It exists so that a surface gated roadmap **today** because its
 * wiring task has not landed yet (the stats strip, the events tab — `MVP-M4-W03` D8) is
 * distinguishable from one gated roadmap **permanently**. Without that, the exit gate's
 * "no mock-backed surface is reachable" passes while two owned surfaces sit invisible, and
 * nobody can tell which is which (spec R6).
 *
 * Keys are either a **route path** as the URL spells it (`"/overview"`) or a **module path**
 * relative to `src/` (`"features/admin/UsersPage.tsx"`). `disposition.test.ts` walks the real
 * tree, so a copied module with no entry here is a test failure, not an omission.
 */

export type DispositionKind = "wired" | "client-only" | "roadmap";

export type Disposition = { kind: DispositionKind; owner: string | null };

const W03 = "MVP-M4-W03";

export const DISPOSITION: Readonly<Record<string, Disposition>> = {
  // ---------------------------------------------------------------- route segments (§6)
  "/login": { kind: "wired", owner: W03 },
  "/": { kind: "wired", owner: "L1-M4-W04" },
  "/hosts/[hostId]": { kind: "wired", owner: W03 },
  "/hosts/[hostId]/containers/[containerId]": { kind: "wired", owner: W03 },
  // Partly server-fed since 🔶21 (3a): the admin-only MCP access card (`L1-M7-W16` D2).
  "/settings": { kind: "wired", owner: "L1-M7-W16" },
  // Promoted in L1 (🔶7, ruled 2026-09-29): its recent-events and active-streams panels stay `<Roadmap>` inside.
  "/overview": { kind: "wired", owner: "L1-M4-W03" },
  // Promoted in L1 (🔶22 choice 6c): cross-container search over the log store.
  "/history": { kind: "wired", owner: "L1-M9-W22" },
  // L2 🔶10 (choices 1 and 2): the SRE agent chat, over `L2-M3-W04`'s routes; not found while `SRE_AGENT_ADDR` is blank.
  "/sre": { kind: "wired", owner: "L2-M3-W05" },
  "/sre/[conversationId]": { kind: "wired", owner: "L2-M3-W05" },
  // Promoted in L2 (🔶19): the live host list, Add Host, New token, Cancel and Edit, for admins.
  "/admin/hosts": { kind: "wired", owner: "L2-M5-W23" },
  "/combined": { kind: "roadmap", owner: null },
  "/admin/users": { kind: "roadmap", owner: null },
  "/admin/audit": { kind: "roadmap", owner: null },
  "/admin/health": { kind: "roadmap", owner: null },
  // Owner kept: promotion awaits a scope decision (spec MVP-M4-W11 D3/R1).
  "/events": { kind: "roadmap", owner: "MVP-M4-W11" },

  // ---------------------------------------------------------------- copied feature modules
  "features/auth/LoginPage.tsx": { kind: "wired", owner: W03 },
  "features/hosts/HostLayout.tsx": { kind: "wired", owner: W03 },
  "features/hosts/HostSummary.tsx": { kind: "wired", owner: W03 },
  // The sidebar's host level: the container column, read from the fleet provider (🔶15).
  "features/hosts/HostColumn.tsx": { kind: "wired", owner: "L1-M5-W07" },
  // 🔶22 choice 5a: the host page's "Removed — history kept" section, from `archived-containers`.
  "features/hosts/RemovedContainers.tsx": { kind: "wired", owner: "L1-M9-W20" },
  // 🔶17: the admin-only "Upgrade this host" panel of copy-ready commands; the dashboard runs nothing.
  "features/hosts/UpgradePanel.tsx": { kind: "wired", owner: "L2-M4-W21" },
  // The live inventory behind the host list's status badges (`events:<hostId>`, no polling).
  "features/hosts/liveInventory.ts": { kind: "wired", owner: "MVP-M4-W11" },
  "features/hosts/LiveContainers.tsx": { kind: "wired", owner: "MVP-M4-W11" },
  "features/containers/ContainerPage.tsx": { kind: "wired", owner: W03 },
  // 🔶22 choice 5a: the archive-mode page for a removed container (`L1-M9-W20` D2, D10); its
  // history-only Stats tab joined in L2 (`L2-M2-W02` D5, 🔶8).
  "features/containers/ArchivedContainerPage.tsx": { kind: "wired", owner: "L1-M9-W20" },
  // The admin history delete's ask → confirm → poll lifecycle (`L1-M9-B28` D15).
  "features/containers/useHistoryDelete.ts": { kind: "wired", owner: "L1-M9-B28" },
  "features/containers/view.ts": { kind: "wired", owner: "MVP-M2-W01" },
  "features/logs/LogViewer.tsx": { kind: "wired", owner: W03 },
  "features/logs/logStore.ts": { kind: "wired", owner: W03 },
  // The backfill seam the store consults (`MVP-M5-W13` D19).
  "features/logs/seam.ts": { kind: "wired", owner: "MVP-M5-W13" },
  // Scroll-back over the history relays (🔶22): the seam cursor and the page request lifecycle.
  "features/logs/historyCursor.ts": { kind: "wired", owner: "L1-M9-W18" },
  "features/logs/useScrollBack.ts": { kind: "wired", owner: "L1-M9-W18" },
  // Search over all history (🔶22 choice 6): the filter and context windows, counts, find and jump; the two sheets.
  "features/logs/useHistoryView.ts": { kind: "wired", owner: "L1-M9-W19" },
  "features/logs/HistorySheets.tsx": { kind: "wired", owner: "L1-M9-W19" },
  "features/events/EventRow.tsx": { kind: "wired", owner: "MVP-M4-W11" },
  // 🔶21 (3a): mounts the admin-only MCP access card, fed by the admin relays (`L1-M7-W16` D2).
  "features/settings/SettingsPage.tsx": { kind: "wired", owner: "L1-M7-W16" },
  "features/settings/McpAccessCard.tsx": { kind: "wired", owner: "L1-M7-W16" },
  "features/settings/McpTokenReveal.tsx": { kind: "wired", owner: "L1-M7-W16" },
  "features/settings/mcpAccess.ts": { kind: "wired", owner: "L1-M7-W16" },
  // 🔶22 choice 3a: the admin-only Archive status card, fed by the admin archive status relay (`L1-M9-W21` D23).
  "features/settings/ArchiveStatusCard.tsx": { kind: "wired", owner: "L1-M9-W21" },
  // L2 🔶8 choice 9a: the admin-only Metrics status card, fed by the admin metrics status relay (`L2-M2-W03` D1).
  "features/settings/MetricsStatusCard.tsx": { kind: "wired", owner: "L2-M2-W03" },
  // Flipped by its owner (`MVP-M4-W09` D14); its block I/O and process cards stay `<Roadmap>` inside.
  // In L2 `L2-M2-W02` (🔶8) gave its tab the range menu; history ranges render `StatsHistory.tsx`.
  "features/stats/stats.tsx": { kind: "wired", owner: "MVP-M4-W09" },
  // L2 🔶8 (`L2-M2-W02` D9): the ranges' grammar, and the history mode over `…/stats/history`.
  "features/stats/statsRange.ts": { kind: "wired", owner: "L2-M2-W02" },
  "features/stats/StatsHistory.tsx": { kind: "wired", owner: "L2-M2-W02" },
  // L2 🔶18 (`L2-M4-W22` D14): the history chart's redeploy chain — dividers, tooltip names, the stop.
  "features/stats/statsChain.ts": { kind: "wired", owner: "L2-M4-W22" },
  // L1 🔶18 (`L1-M5-W11`): the one stats owner, mounted by AppShell, and its pure model; its
  // registry replaced W11's hold under 🔶19 (`L1-M5-W13` D2, D14).
  "features/stats/series.ts": { kind: "wired", owner: "L1-M5-W11" },
  "features/stats/statsRegistry.ts": { kind: "wired", owner: "L1-M5-W13" },
  // L2 🔶10 (`L2-M3-W05`): the chat, its entry points and the switch they read; no `src/mock` import.
  "features/sre/switch.ts": { kind: "wired", owner: "L2-M3-W05" },
  "features/sre/context.ts": { kind: "wired", owner: "L2-M3-W05" },
  "features/sre/chatState.ts": { kind: "wired", owner: "L2-M3-W05" },
  "features/sre/present.ts": { kind: "wired", owner: "L2-M3-W05" },
  "features/sre/useConversation.ts": { kind: "wired", owner: "L2-M3-W05" },
  "features/sre/chips.tsx": { kind: "wired", owner: "L2-M3-W05" },
  "features/sre/Thread.tsx": { kind: "wired", owner: "L2-M3-W05" },
  "features/sre/InvestigationCard.tsx": { kind: "wired", owner: "L2-M3-W05" },
  "features/sre/CaseFileView.tsx": { kind: "wired", owner: "L2-M3-W05" },
  "features/sre/Composer.tsx": { kind: "wired", owner: "L2-M3-W05" },
  "features/sre/ChatPage.tsx": { kind: "wired", owner: "L2-M3-W05" },
  "features/sre/SrePage.tsx": { kind: "wired", owner: "L2-M3-W05" },
  "features/sre/InvestigateButton.tsx": { kind: "wired", owner: "L2-M3-W05" },
  // L2 🔶9 · 🔶10 (`L2-M3-W07`): the work panel beside the chat, and its pure models; no `src/mock` import.
  "features/sre/panelModel.ts": { kind: "wired", owner: "L2-M3-W07" },
  "features/sre/timelineModel.ts": { kind: "wired", owner: "L2-M3-W07" },
  "features/sre/caseMarkdown.ts": { kind: "wired", owner: "L2-M3-W07" },
  "features/sre/ReasoningMap.tsx": { kind: "wired", owner: "L2-M3-W07" },
  "features/sre/HypothesisBoard.tsx": { kind: "wired", owner: "L2-M3-W07" },
  "features/sre/EvidenceTimeline.tsx": { kind: "wired", owner: "L2-M3-W07" },
  "features/sre/ToolLedger.tsx": { kind: "wired", owner: "L2-M3-W07" },
  // L2 🔶11 (`L2-M3-W09`): the case-first conversation — the case view that replaced W07's work panel, its verdict header, evidence tab and pure model; no `src/mock` import.
  "features/sre/CaseView.tsx": { kind: "wired", owner: "L2-M3-W09" },
  "features/sre/VerdictHeader.tsx": { kind: "wired", owner: "L2-M3-W09" },
  "features/sre/EvidenceList.tsx": { kind: "wired", owner: "L2-M3-W09" },
  "features/sre/caseModel.ts": { kind: "wired", owner: "L2-M3-W09" },
  // The owner's change of 2026-11-29 (`HOTFIX: sre-thread-column-width`): the W09 thread column's resize handle; no `src/mock` import.
  "features/sre/ThreadResizer.tsx": { kind: "wired", owner: "L2-M3-W09" },
  // `L2-M3-W05` R2, answered by the owner's change of 2026-11-29 (`HOTFIX: sre-answer-markdown`): a verified answer's safe Markdown subset; no `src/mock` import.
  "features/sre/answerMarkdown.tsx": { kind: "wired", owner: "L2-M3-W05" },
  // L2 🔶9 · 🔶10 (`L2-M3-W06` D25): the provider chip in the SRE toolbars; no `src/mock` import.
  "features/sre/ProviderChip.tsx": { kind: "wired", owner: "L2-M3-W06" },
  // L2 🔶13 (`L2-M3-W14`): the draft and chat bodies the SRE pages and Investigate's side panel share, and the panel; no `src/mock` import.
  "features/sre/DraftBody.tsx": { kind: "wired", owner: "L2-M3-W14" },
  "features/sre/ChatBody.tsx": { kind: "wired", owner: "L2-M3-W14" },
  "features/sre/SrePanel.tsx": { kind: "wired", owner: "L2-M3-W14" },
  "features/stats/StatsProvider.tsx": { kind: "wired", owner: "L1-M5-W11" },
  // Promoted with its route (🔶7, `L1-M4-W03`): the fleet provider's data, no `src/mock` import.
  "features/overview/OverviewPage.tsx": { kind: "wired", owner: "L1-M4-W03" },
  // 🔶22 choice 6c: wired to the two search relays, no mock import.
  "features/history/HistoryPage.tsx": { kind: "wired", owner: "L1-M9-W22" },
  // Promoted with its route (L2 🔶19, `L2-M5-W23`): the admin host relays and the fleet provider, no `src/mock` import.
  "features/admin/AgentsPage.tsx": { kind: "wired", owner: "L2-M5-W23" },
  "features/admin/EnrollSheet.tsx": { kind: "wired", owner: "L2-M5-W23" },
  "features/admin/hostRows.ts": { kind: "wired", owner: "L2-M5-W23" },
  "features/admin/useFirstHeartbeat.ts": { kind: "wired", owner: "L2-M5-W23" },
  "features/admin/RotateSheet.tsx": { kind: "wired", owner: "L2-M5-W24" },
  "features/admin/useBoundedReads.ts": { kind: "wired", owner: "L2-M5-W24" },
  "features/hosts/HostUpgrade.tsx": { kind: "wired", owner: "L2-M5-W24" },
  // D8: gated today, flipped by the owner named here.
  "features/events/EventsPage.tsx": { kind: "roadmap", owner: "MVP-M4-W11" },
  // Deferred outright by MVP_SCOPE.md §4.
  "features/containers/TerminalTab.tsx": { kind: "roadmap", owner: null },
  "features/logs/CombinedLogsPage.tsx": { kind: "roadmap", owner: null },
  "features/admin/UsersPage.tsx": { kind: "roadmap", owner: null },
  "features/admin/AuditPage.tsx": { kind: "roadmap", owner: null },
  "features/admin/HealthPage.tsx": { kind: "roadmap", owner: null },

  // ---------------------------------------------------------------- shell
  "shell/AppShell.tsx": { kind: "wired", owner: W03 },
  "shell/Sidebar.tsx": { kind: "wired", owner: W03 },
  "shell/AppIcon.tsx": { kind: "client-only", owner: W03 },
  "shell/CommandPalette.tsx": { kind: "wired", owner: W03 },
  "shell/SidebarResizer.tsx": { kind: "wired", owner: "L1-M5-W07" },
  // Review tooling (§4.1). It drives `simulate.*` against the mock world, so a wired shell may
  // not mount it at all; the prototype app itself is where it runs.
  "shell/PrototypePanel.tsx": { kind: "roadmap", owner: null },

  // ---------------------------------------------------------------- presentational layer
  "ui/controls.tsx": { kind: "client-only", owner: W03 },
  "ui/feedback.tsx": { kind: "client-only", owner: W03 },
  "ui/overlay.tsx": { kind: "client-only", owner: W03 },
  // Edited in L1 by `L1-M5-W11` and `L1-M5-W12` (🔶18): samples placed by time, strip hover; in L2 by
  // `L2-M2-W01` (🔶8): the history chart mode, fed by props; still no data source.
  "ui/charts.tsx": { kind: "client-only", owner: W03 },
  // L2 🔶9 (`L2-M3-W07`, D19): the reasoning map and the weight bar, fed by plain props; no data source.
  "ui/diagram.tsx": { kind: "client-only", owner: "L2-M3-W07" },
  // L2 🔶9 (`L2-M3-W06` D13, D25): OpenAI's approved ChatGPT mark, inline; no data source.
  "ui/chatgptMark.tsx": { kind: "client-only", owner: "L2-M3-W06" },
};

/** The entry points a wired-surface import walk starts from (AC5). */
export function wiredModules(): string[] {
  return Object.entries(DISPOSITION)
    .filter(([key, value]) => !key.startsWith("/") && value.kind !== "roadmap")
    .map(([key]) => key);
}
