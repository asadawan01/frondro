/** Number and time presentation. Transport is UTC; display is the viewer's local time (§43). */

const UNITS = ["B", "KB", "MB", "GB", "TB"] as const;

export function formatBytes(bytes: number, digits = 1): string {
  if (!Number.isFinite(bytes) || bytes <= 0) return "0 B";
  const i = Math.min(UNITS.length - 1, Math.floor(Math.log(bytes) / Math.log(1024)));
  const value = bytes / 1024 ** i;
  return `${value >= 100 || i === 0 ? Math.round(value) : value.toFixed(digits)} ${UNITS[i]}`;
}

export const formatRate = (bytesPerSecond: number): string => `${formatBytes(bytesPerSecond)}/s`;

/**
 * Unit stability for a live tile (`MVP-M4-W09` D8). `formatBytes` picks its unit per value, so a
 * reading hovering at a boundary flips MB ↔ GB sample to sample; a tile instead keeps a unit and
 * moves it only with hysteresis. `formatBytes`/`formatRate` stay as they are for their other
 * callers.
 */

/** 0 = B … 4 = TB; 0 for non-finite or ≤ 0. The unit `formatBytes` would pick. */
export function naturalByteUnit(bytes: number): number {
  if (!Number.isFinite(bytes) || bytes <= 0) return 0;
  return Math.max(0, Math.min(UNITS.length - 1, Math.floor(Math.log(bytes) / Math.log(1024))));
}

/**
 * The unit to draw `bytes` in, given the tile's `previous` one. It steps **up** as soon as the
 * value reaches the next unit, and steps **down** only once the value falls below 90 % of the
 * current unit's floor — straight to the value's natural unit — so one boundary costs at most one
 * change.
 */
export function stickyByteUnit(previous: number | null, bytes: number): number {
  const natural = naturalByteUnit(bytes);
  if (previous === null || natural > previous) return natural;
  return bytes >= 0.9 * 1024 ** previous ? previous : natural;
}

/** `formatBytes`'s digits rule in a given unit; ≤ 0 or non-finite → `"0 B"`. */
export function formatBytesIn(bytes: number, unit: number, digits = 1): string {
  if (!Number.isFinite(bytes) || bytes <= 0) return "0 B";
  const i = Math.max(0, Math.min(UNITS.length - 1, Math.trunc(unit)));
  const value = bytes / 1024 ** i;
  return `${value >= 100 || i === 0 ? Math.round(value) : value.toFixed(digits)} ${UNITS[i]}`;
}

export const formatRateIn = (bytesPerSecond: number, unit: number): string => `${formatBytesIn(bytesPerSecond, unit)}/s`;

export function formatPercent(value: number): string {
  if (value >= 100) return `${Math.round(value)}%`;
  return `${value.toFixed(value < 10 ? 2 : 1)}%`;
}

export const formatCount = (n: number): string => n.toLocaleString("en-US");

export function formatCompact(n: number): string {
  if (n < 1000) return String(n);
  if (n < 1_000_000) return `${(n / 1000).toFixed(n < 10_000 ? 1 : 0)}K`;
  return `${(n / 1_000_000).toFixed(1)}M`;
}

export type ClockPrefs = { hour12: boolean; utc: boolean; showDate: boolean };

/** The gutter's two runs (`L1-M5-W09` D7): `date` is null when the date is off. For one `prefs`, each run has one width. */
export type LogTimeParts = { date: string | null; time: string };

const pad = (n: number, w = 2): string => String(n).padStart(w, "0");

/** Fixed-width stand-ins for a timestamp Docker never reported, each as wide as the reading it replaces (`L1-M5-W09` D8). */
const NO_LOG_DATE = "----------"; // YYYY-MM-DD
const NO_LOG_TIME = "--:--:--.---"; // HH:mm:ss.SSS
const NO_LOG_TIME_12 = "--:--:--.--- --"; // HH:mm:ss.SSS AM — the meridiem is a placeholder too, never letters

/** `2026-10-17` and `14:57:53.572` (` PM` in 12-hour), viewer-local or UTC. Hand-rolled: Intl is too slow for 50,000 rows. */
export function logTimeParts(ms: number, prefs: ClockPrefs): LogTimeParts {
  // `timestamp_unix_nano = 0` means "Docker gave no timestamp" (D-33), and the backend encodes it
  // as the epoch so the browser mirror keeps a required string (`envelope.go:322-329`). Rendering
  // that as a wall clock ships a 1970 reading as fact, so it gets a placeholder in both clock
  // modes and with no meridiem letters (`MVP-M4-W08` D5). A non-finite `ms` is a malformed
  // `Date.parse` and is the same lie.
  if (ms === 0 || !Number.isFinite(ms)) return { date: prefs.showDate ? NO_LOG_DATE : null, time: prefs.hour12 ? NO_LOG_TIME_12 : NO_LOG_TIME };
  const d = new Date(ms);
  // One zone for both runs, so a UTC time never sits beside a local date.
  let h = prefs.utc ? d.getUTCHours() : d.getHours();
  const m = prefs.utc ? d.getUTCMinutes() : d.getMinutes();
  const s = prefs.utc ? d.getUTCSeconds() : d.getSeconds();
  const millis = prefs.utc ? d.getUTCMilliseconds() : d.getMilliseconds();
  let suffix = "";
  if (prefs.hour12) {
    suffix = h >= 12 ? " PM" : " AM";
    h = h % 12 || 12;
  }
  const date = prefs.showDate ? `${pad(prefs.utc ? d.getUTCFullYear() : d.getFullYear(), 4)}-${pad((prefs.utc ? d.getUTCMonth() : d.getMonth()) + 1)}-${pad(prefs.utc ? d.getUTCDate() : d.getDate())}` : null;
  return { date, time: `${pad(h)}:${pad(m)}:${pad(s)}.${pad(millis, 3)}${suffix}` };
}

/** `2026-10-17 14:57:53.572` — the parts joined by one space; the time alone with the date off. */
export function formatLogTime(ms: number, prefs: ClockPrefs): string {
  const { date, time } = logTimeParts(ms, prefs);
  return date === null ? time : `${date} ${time}`;
}

export function formatDateTime(iso: string | null): string {
  if (!iso) return "—";
  return new Date(iso).toLocaleString(undefined, { month: "short", day: "numeric", year: "numeric", hour: "numeric", minute: "2-digit" });
}

export function formatClock(iso: string): string {
  return new Date(iso).toLocaleTimeString(undefined, { hour: "numeric", minute: "2-digit", second: "2-digit" });
}

export function formatDay(iso: string): string {
  const d = new Date(iso);
  const today = new Date();
  const yesterday = new Date(Date.now() - 86_400_000);
  if (d.toDateString() === today.toDateString()) return "Today";
  if (d.toDateString() === yesterday.toDateString()) return "Yesterday";
  return d.toLocaleDateString(undefined, { weekday: "long", month: "long", day: "numeric" });
}

export function formatRelative(iso: string | null): string {
  if (!iso) return "never";
  const s = Math.max(0, Math.round((Date.now() - Date.parse(iso)) / 1000));
  if (s < 10) return "just now";
  if (s < 60) return `${s}s ago`;
  const m = Math.round(s / 60);
  if (m < 60) return `${m} min ago`;
  const h = Math.round(m / 60);
  if (h < 48) return `${h} hr ago`;
  return `${Math.round(h / 24)} days ago`;
}

export function formatDuration(ms: number): string {
  const s = Math.floor(ms / 1000);
  if (s < 60) return `${s}s`;
  const m = Math.floor(s / 60);
  if (m < 60) return `${m}m ${s % 60}s`;
  const h = Math.floor(m / 60);
  if (h < 48) return `${h}h ${m % 60}m`;
  return `${Math.floor(h / 24)}d ${h % 24}h`;
}

export const shortId = (containerId: string): string => containerId.slice(0, 12);

export function initials(name: string): string {
  return name
    .split(/\s+/)
    .slice(0, 2)
    .map((part) => part[0]?.toUpperCase() ?? "")
    .join("");
}

/** A stable soft gradient per person, so avatars are recognisable without photos. */
export function avatarStyle(seed: string): { background: string } {
  let h = 0;
  for (const ch of seed) h = (h * 31 + ch.charCodeAt(0)) % 360;
  return { background: `linear-gradient(160deg, hsl(${h} 62% 62%), hsl(${(h + 28) % 360} 58% 46%))` };
}
