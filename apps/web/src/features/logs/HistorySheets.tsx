"use client";

/**
 * The viewer's two history sheets (`L1-M9-W19` D15, D17): *Jump to Time…* and *Download Range…*.
 *
 * Both read a native `datetime-local` input in the viewer's own clock — UTC when the UTC
 * preference is on, local time otherwise, and the label says which (D-124) — and turn it into a
 * UTC instant only through `parseClockInput`. The download is a real same-origin `<a download>`
 * to the export relay (D-161): the browser saves B26's bounded file under its own name (§7 F12),
 * and script never sees it, so the bound and the truncation marker are stated beforehand (D5).
 */

import { CalendarClock, FileDown } from "lucide-react";
import { useState } from "react";

import { exportUrl, type ExportUrlOutcome, type HistoryFilter } from "@/lib/api/logHistory";
import { Segmented } from "@/ui/controls";
import { Sheet } from "@/ui/overlay";

/** The normalized `datetime-local` value (§7 F9): seconds and up to three fractional digits are optional. */
const CLOCK_INPUT = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,3}))?)?$/;

/**
 * §6.5: a `datetime-local` value read in the viewer's clock, as epoch ms, or `null` when it is
 * empty, malformed, before the epoch, past year 9999 (§7 F10: not RFC3339), or names a field the
 * Date had to roll over (Feb 30, a local time skipped by a DST change).
 */
export function parseClockInput(value: string, utc: boolean): number | null {
  const m = CLOCK_INPUT.exec(value);
  if (m === null) return null;
  const [y, mo, d, h, mi] = [1, 2, 3, 4, 5].map((i) => Number(m[i]));
  const s = m[6] === undefined ? 0 : Number(m[6]);
  const frac = m[7] === undefined ? 0 : Number(m[7].padEnd(3, "0"));
  if (y === undefined || mo === undefined || d === undefined || h === undefined || mi === undefined || y > 9999) return null;
  const ms = utc ? Date.UTC(y, mo - 1, d, h, mi, s, frac) : new Date(y, mo - 1, d, h, mi, s, frac).getTime();
  if (!Number.isFinite(ms) || ms < 0) return null;
  const back = new Date(ms);
  const read = utc
    ? [back.getUTCFullYear(), back.getUTCMonth() + 1, back.getUTCDate(), back.getUTCHours(), back.getUTCMinutes(), back.getUTCSeconds()]
    : [back.getFullYear(), back.getMonth() + 1, back.getDate(), back.getHours(), back.getMinutes(), back.getSeconds()];
  return read.every((field, i) => field === [y, mo, d, h, mi, s][i]) ? ms : null;
}

export const MIN_INPUT = "1970-01-01T00:00";
export const MAX_INPUT = "9999-12-31T23:59:59.999";
export const zoneOf = (utc: boolean): string => (utc ? "UTC" : "local time");

/** `exportUrl`'s codes, worded for the sheet (§6.8). */
const EXPORT_ERROR: Record<Extract<ExportUrlOutcome, { ok: false }>["code"], string> = {
  invalid_from: "Enter a valid From time",
  invalid_to: "Enter a valid To time",
  invalid_range: "From must be earlier than To",
  invalid_q: "The filter is over 256 characters",
};

type JumpProps = { open: boolean; onClose: () => void; utc: boolean; onJump: (at: string) => void };

/** D15: one instant; *Jump* stays disabled until it parses. */
export function JumpToTimeSheet({ open, onClose, utc, onJump }: JumpProps): React.JSX.Element | null {
  const [value, setValue] = useState("");
  const ms = parseClockInput(value, utc);
  const label = `Date and time (${zoneOf(utc)})`;
  return (
    <Sheet
      open={open}
      onClose={onClose}
      title="Jump to Time"
      icon={<CalendarClock />}
      footer={
        <>
          <button type="button" className="btn" onClick={onClose}>
            Cancel
          </button>
          <button
            type="button"
            className="btn btn--primary"
            disabled={ms === null}
            onClick={() => {
              if (ms === null) return;
              onJump(new Date(ms).toISOString());
              onClose();
            }}
          >
            Jump
          </button>
        </>
      }
    >
      <label className="field">
        <span className="field__label">{label}</span>
        <input type="datetime-local" className="input" aria-label={label} step="0.001" min={MIN_INPUT} max={MAX_INPUT} value={value} onChange={(e) => setValue(e.target.value)} />
      </label>
    </Sheet>
  );
}

type DownloadProps = { open: boolean; onClose: () => void; utc: boolean; hostId: string; containerId: string; filter: HistoryFilter; filterSummary: string };

/** D17: an optional range (empty means B26's default), a format, and the view's server filter. */
export function DownloadRangeSheet({ open, onClose, utc, hostId, containerId, filter, filterSummary }: DownloadProps): React.JSX.Element | null {
  const [from, setFrom] = useState("");
  const [to, setTo] = useState("");
  const [format, setFormat] = useState<"text" | "ndjson">("text");
  const zone = zoneOf(utc);
  const fromMs = from === "" ? undefined : parseClockInput(from, utc);
  const toMs = to === "" ? undefined : parseClockInput(to, utc);
  const iso = (ms: number | undefined): string | undefined => (ms === undefined ? undefined : new Date(ms).toISOString());
  let outcome: ExportUrlOutcome;
  if (fromMs === null) outcome = { ok: false, reason: "invalid_request", code: "invalid_from" };
  else if (toMs === null) outcome = { ok: false, reason: "invalid_request", code: "invalid_to" };
  else outcome = exportUrl(hostId, containerId, { ...filter, from: iso(fromMs), to: iso(toMs), format: format === "ndjson" ? "ndjson" : undefined });
  const marker = format === "ndjson" ? '{"kind":"truncated"}' : '"--- export truncated ---"';
  return (
    <Sheet
      open={open}
      onClose={onClose}
      title="Download Range"
      icon={<FileDown />}
      footer={
        <>
          <button type="button" className="btn" onClick={onClose}>
            Cancel
          </button>
          {outcome.ok ? (
            <a className="btn btn--primary" href={outcome.url} download="" onClick={onClose}>
              Download
            </a>
          ) : (
            <button type="button" className="btn btn--primary" disabled>
              Download
            </button>
          )}
        </>
      }
    >
      <label className="field">
        <span className="field__label">{`From (${zone})`}</span>
        <input type="datetime-local" className="input" aria-label={`From (${zone})`} step="0.001" min={MIN_INPUT} max={MAX_INPUT} value={from} onChange={(e) => setFrom(e.target.value)} />
        <span className="field__hint">Empty: from the first archived line</span>
      </label>
      <label className="field">
        <span className="field__label">{`To (${zone})`}</span>
        <input type="datetime-local" className="input" aria-label={`To (${zone})`} step="0.001" min={MIN_INPUT} max={MAX_INPUT} value={to} onChange={(e) => setTo(e.target.value)} />
        <span className="field__hint">Empty: up to now</span>
      </label>
      <div className="field">
        <span className="field__label">Format</span>
        <Segmented
          label="Format"
          value={format}
          onChange={setFormat}
          options={[
            { value: "text", label: "Text" },
            { value: "ndjson", label: "NDJSON" },
          ]}
        />
      </div>
      <p className="t-secondary" data-testid="download-filter">
        {filterSummary === "" ? "All lines" : `Lines matching: ${filterSummary}`}
      </p>
      <p className="t-secondary t-footnote" data-testid="download-bound">{`Downloads stop at the server's line limit or after 15 minutes. A cut file ends with a ${marker} line.`}</p>
      {!outcome.ok && (
        <p className="field__hint adm-hint--error" role="alert">
          {EXPORT_ERROR[outcome.code]}
        </p>
      )}
    </Sheet>
  );
}
