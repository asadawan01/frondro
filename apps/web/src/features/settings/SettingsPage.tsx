"use client";

/**
 * Viewer preferences, local to this browser and bound straight to the `prefs` store. Every one
 * changes how logs are drawn, at once — except Initial tail, the one preference a log view sends,
 * as the tail relay's `lines`, on its next open (🔶10, `MVP-M6-W14`).
 *
 * The three exceptions to "local to this browser" are MCP ACCESS (🔶21 (3a), `L1-M7-W16`), ARCHIVE
 * STATUS (🔶22 choice 3a, `L1-M9-W21`) and METRICS STATUS (🔶8 choice 9a, `L2-M2-W03`): rendered only
 * when `can("admin")`, and fed by the admin relays after mount, never by this page's server render.
 * The backend judges every one of those calls; hiding the cards is only courtesy (D3).
 */

import { BookOpen, ChevronRight, Keyboard, LogOut } from "lucide-react";
import { useState } from "react";

import { clampBufferMax } from "@/features/logs/logStore";
import { avatarStyle, initials, logTimeParts } from "@/lib/format";
import { modKey, useNow } from "@/lib/hooks";
import { useSession } from "@/lib/session";
import { applyAppearance, prefs, useStore, type Appearance, type LogDensity, type Prefs } from "@/lib/store";
import { Toolbar } from "@/shell/AppShell";
import { Segmented, Select, Switch } from "@/ui/controls";
import { Badge, toast } from "@/ui/feedback";
import { Sheet } from "@/ui/overlay";
import { ENVELOPE_VERSION } from "@/types/envelopes";

import { ArchiveStatusCard } from "./ArchiveStatusCard";
import { McpAccessCard } from "./McpAccessCard";
import { MetricsStatusCard } from "./MetricsStatusCard";

const ROLE_LABEL = { admin: "Administrator", operator: "Operator", viewer: "Viewer" } as const;

function ThumbPane({ variant, half }: { variant: "light" | "dark"; half?: boolean }): React.JSX.Element {
  return (
    <span className={`ins-thumb__pane ins-thumb__pane--${variant} ${half ? "ins-thumb__pane--half" : ""}`}>
      <span className="ins-thumb__side">
        <i />
        <i />
        <i />
        <i />
      </span>
      <span className="ins-thumb__main">
        <i />
        <i />
        <i />
        <i />
        <i />
        <i />
      </span>
    </span>
  );
}

const APPEARANCES: { value: Appearance; label: string }[] = [
  { value: "auto", label: "Automatic" },
  { value: "light", label: "Light" },
  { value: "dark", label: "Dark" },
];

/** The preview's edge follows each sample's level, never a stream (`L1-M5-W08` D8, 🔶16). */
const SAMPLE: { offset: number; level: "info" | "warn" | "error"; word: string; rest: string }[] = [
  { offset: 2140, level: "info", word: "level=info", rest: ' msg="request completed" method=GET path=/api/v1/orders status=200 duration=12.4ms bytes=1532 user_id=4821' },
  { offset: 1320, level: "warn", word: "level=warn", rest: ' msg="slow query" table=orders duration=842ms rows=212' },
  { offset: 310, level: "error", word: "level=error", rest: ' msg="upstream request failed" service=inventory err="context deadline exceeded" attempt=3' },
];

const SHORTCUTS: { label: string; keys: string[] }[] = [
  { label: "Quick Open", keys: [modKey, "K"] },
  { label: "Toggle sidebar", keys: [modKey, "\\"] },
  { label: "Find in logs", keys: [modKey, "F"] },
  { label: "Pause or resume", keys: ["Space"] },
  { label: "Jump to latest", keys: ["End"] },
  { label: "Clear filter", keys: ["Esc"] },
];

/**
 * `defaultBufferMax` is the server-configured `BROWSER_LOG_BUFFER_MAX` (`MVP-M4-W05` D1): the
 * value the control starts from until this browser pins one of its own. Once `p.bufferMax` is a
 * number, a later change to the configured default does not move this browser (R2).
 */
export function SettingsPage({ defaultBufferMax }: { defaultBufferMax: number }): React.JSX.Element {
  const p = useStore(prefs);
  const { me, role, signOut, can } = useSession();
  const isAdmin = can("admin");
  const now = useNow(1000);
  const [shortcutsOpen, setShortcutsOpen] = useState(false);

  const set = (patch: Partial<Prefs>): void => {
    prefs.set(patch);
    if ("appearance" in patch || "logDensity" in patch) applyAppearance(prefs.get());
  };

  return (
    <>
      <Toolbar title="Settings" />
      <div className="page">
        <div className="page__inner page__inner--narrow page-enter">
          <div className="page__head">
            <div className="col grow">
              <h1 className="t-title1">Settings</h1>
              {/* L1-M7-W16 D4: still true for a non-admin; an admin also sees the three server-fed cards (L1-M9-W21 D14, L2-M2-W03 D2). */}
              <p className="page__lede">{isAdmin ? "How this browser shows things. MCP access, the archive status and the metrics status, below, come from the server." : "How this browser shows things. Nothing here changes what other people see."}</p>
            </div>
          </div>

          <section className="ins-settings-section">
            <h2 className="group-title t-section">APPEARANCE</h2>
            <div className="group">
              <div className="ins-appearance" role="radiogroup" aria-label="Appearance">
                {APPEARANCES.map((option) => (
                  <button key={option.value} type="button" role="radio" aria-checked={p.appearance === option.value} className="ins-appearance__option" onClick={() => set({ appearance: option.value })}>
                    <span className="ins-thumb">
                      <ThumbPane variant={option.value === "dark" ? "dark" : "light"} />
                      {option.value === "auto" && <ThumbPane variant="dark" half />}
                    </span>
                    {option.label}
                  </button>
                ))}
              </div>
            </div>
            <p className="group-note">Automatic follows your system’s light and dark appearance.</p>
          </section>

          <section className="ins-settings-section">
            <h2 className="group-title t-section">LOG VIEWER</h2>
            <div className="group">
              <div className="group__row">
                <span className="group__label">Row density</span>
                <Segmented<LogDensity>
                  label="Row density"
                  value={p.logDensity}
                  onChange={(logDensity) => set({ logDensity })}
                  options={[
                    { value: "compact", label: "Compact" },
                    { value: "regular", label: "Regular" },
                    { value: "roomy", label: "Roomy" },
                  ]}
                />
              </div>
              <div className="ins-sample" aria-label="Preview of log rows with these settings">
                {SAMPLE.map((line) => {
                  // The same parts the live row renders, the date its own dimmer run (`L1-M5-W09` D10, D11).
                  const t = logTimeParts(now - line.offset, p);
                  return (
                    <div key={line.offset} className={`ins-sample__row ins-sample__row--${line.level} ${p.wrapLines ? "is-wrapped" : ""}`}>
                      {p.showTimestamps && (
                        <span className="ins-sample__time">
                          {t.date !== null && <span className="ins-sample__date">{`${t.date} `}</span>}
                          {t.time}
                        </span>
                      )}
                      <span className="ins-sample__msg">
                        <span className={p.colorizeLevels ? `ins-level--${line.level}` : undefined}>{line.word}</span>
                        {line.rest}
                      </span>
                    </div>
                  );
                })}
              </div>
              <div className="group__row">
                <span className="group__label">Show timestamps</span>
                <Switch label="Show timestamps" checked={p.showTimestamps} onChange={(showTimestamps) => set({ showTimestamps })} />
              </div>
              {/* L1-M5-W09 (🔶16) D10: the gutter's date, on by default; it governs the live viewer and this preview. */}
              <div className="group__row">
                <span className="group__label">
                  Show date
                  <small>Off shows only the time of day.</small>
                </span>
                <Switch label="Show date" checked={p.showDate} onChange={(showDate) => set({ showDate })} disabled={!p.showTimestamps} />
              </div>
              <div className="group__row">
                <span className="group__label">24-hour time</span>
                <Switch label="24-hour time" checked={!p.hour12} onChange={(on) => set({ hour12: !on })} disabled={!p.showTimestamps} />
              </div>
              <div className="group__row">
                <span className="group__label">
                  Show times in UTC
                  <small>Off shows your local time zone. Logs always travel in UTC.</small>
                </span>
                <Switch label="Show times in UTC" checked={p.utc} onChange={(utc) => set({ utc })} disabled={!p.showTimestamps} />
              </div>
              <div className="group__row">
                <span className="group__label">Wrap long lines</span>
                <Switch label="Wrap long lines" checked={p.wrapLines} onChange={(wrapLines) => set({ wrapLines })} />
              </div>
              <div className="group__row">
                <span className="group__label">
                  Colour log levels
                  <small>Tints level words like info, warn and error. Warning and error lines keep their bar and symbol either way.</small>
                </span>
                <Switch label="Colour log levels" checked={p.colorizeLevels} onChange={(colorizeLevels) => set({ colorizeLevels })} />
              </div>
              <div className="group__row">
                <span className="group__label">Show stats strip above logs</span>
                <Switch label="Show stats strip above logs" checked={p.showStatsStrip} onChange={(showStatsStrip) => set({ showStatsStrip })} />
              </div>
            </div>
          </section>

          <section className="ins-settings-section">
            <h2 className="group-title t-section">HISTORY AND MEMORY</h2>
            <div className="group">
              <div className="group__row">
                <span className="group__label">
                  Initial tail
                  <small>Recent lines shown when you open a container.</small>
                </span>
                <Segmented<"100" | "500" | "1000" | "5000">
                  label="Initial tail"
                  value={String(p.tailLines) as "100" | "500" | "1000" | "5000"}
                  onChange={(v) => set({ tailLines: Number(v) as Prefs["tailLines"] })}
                  options={[
                    { value: "100", label: "100" },
                    { value: "500", label: "500" },
                    { value: "1000", label: "1,000" },
                    { value: "5000", label: "5,000" },
                  ]}
                />
              </div>
              <div className="group__row">
                <span className="group__label">Buffer limit</span>
                <Select
                  label="Buffer limit"
                  value={String(clampBufferMax(p.bufferMax ?? defaultBufferMax))}
                  onChange={(v) => set({ bufferMax: Number(v) })}
                  style={{ width: 150 }}
                  options={[
                    { value: "10000", label: "10,000 lines" },
                    { value: "25000", label: "25,000 lines" },
                    { value: "50000", label: "50,000 lines" },
                  ]}
                />
              </div>
            </div>
            <p className="group-note">Oldest lines are discarded first. The buffer lives in this browser only.</p>
          </section>

          <section className="ins-settings-section">
            <h2 className="group-title t-section">ACCOUNT</h2>
            <div className="group">
              <div className="ins-account">
                <span className="avatar avatar--lg" style={avatarStyle(me?.email ?? "")}>
                  {initials(me?.displayName ?? "?")}
                </span>
                <div className="col grow">
                  <span className="t-title3 t-truncate">{me?.displayName}</span>
                  <span className="t-secondary t-truncate">{me?.email}</span>
                </div>
                <Badge tone={role === "admin" ? "blue" : role === "operator" ? "purple" : "gray"}>{ROLE_LABEL[role]}</Badge>
              </div>
              <div className="group__row">
                <span className="group__label">Username</span>
                <span className="group__value">{me?.username}</span>
              </div>
              <div className="group__row">
                <span className="group__label">Signed in with</span>
                <span className="group__value">Password</span>
              </div>
              <button
                type="button"
                className="group__row group__row--button"
                onClick={() => {
                  void signOut();
                }}
              >
                <span className="tile tile--red">
                  <LogOut />
                </span>
                <span className="group__label">Sign Out</span>
              </button>
            </div>
            <p className="group-note">Your role comes from the server’s user file. In this release only the administrator role changes anything: it manages MCP access and sees the archive and metrics status.</p>
          </section>

          {isAdmin && <McpAccessCard />}
          {isAdmin && <ArchiveStatusCard />}
          {isAdmin && <MetricsStatusCard />}

          <section className="ins-settings-section">
            <h2 className="group-title t-section">ABOUT</h2>
            <div className="group">
              <div className="group__row">
                <span className="group__label">Version</span>
                <span className="group__value">{me?.centralVersion ?? "—"}</span>
              </div>
              <div className="group__row">
                <span className="group__label">Envelope version</span>
                <span className="group__value t-num">{ENVELOPE_VERSION}</span>
              </div>
              <button type="button" className="group__row group__row--button" onClick={() => toast("See docs/overview.md in the repository")}>
                <span className="tile tile--ink">
                  <BookOpen />
                </span>
                <span className="group__label">Architecture</span>
                <ChevronRight className="ins-chevron" />
              </button>
              <button type="button" className="group__row group__row--button" onClick={() => setShortcutsOpen(true)}>
                <span className="tile tile--ink">
                  <Keyboard />
                </span>
                <span className="group__label">Keyboard shortcuts</span>
                <ChevronRight className="ins-chevron" />
              </button>
            </div>
          </section>
        </div>
      </div>

      <Sheet
        open={shortcutsOpen}
        onClose={() => setShortcutsOpen(false)}
        title="Keyboard shortcuts"
        subtitle="Available anywhere in the app"
        footer={
          <button type="button" className="btn btn--primary" onClick={() => setShortcutsOpen(false)}>
            Done
          </button>
        }
      >
        <dl className="ins-shortcuts">
          {SHORTCUTS.map((shortcut) => (
            <div key={shortcut.label}>
              <dt>{shortcut.label}</dt>
              <dd>
                {shortcut.keys.map((key) => (
                  <kbd key={key}>{key}</kbd>
                ))}
              </dd>
            </div>
          ))}
        </dl>
      </Sheet>
    </>
  );
}
