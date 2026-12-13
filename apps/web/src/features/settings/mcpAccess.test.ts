import { afterEach, describe, expect, it } from "vitest";

import { EXPIRY_MAX_MS, EXPIRY_MIN_MS, clientConfigs, dateBounds, expiryFor, isExpired, localDate, normalizeLabel, writeClipboard, type ClientId } from "./mcpAccess";

const H = 3_600_000;
const SECRET = `obs_mcp_test_${"A".repeat(30)}`;
const URL = "http://192.0.2.10:3000/api/mcp";

/** The day after (or before) a local `YYYY-MM-DD`. */
function shift(date: string, days: number): string {
  const [y, m, d] = date.split("-").map(Number) as [number, number, number];
  return localDate(new Date(y, m - 1, d + days, 12).getTime());
}

function setClipboard(value: unknown): void {
  Object.defineProperty(navigator, "clipboard", { configurable: true, value });
}

afterEach(() => {
  setClipboard(undefined);
});

describe("the expiry model", () => {
  // W16-E1 (AC4; D5) — 7 and 30 days are exact; 90 days is exactly 2160 h, one past the margin, so
  // it clamps to now + 2159 h. Nothing leaves [now + 2 h, now + 2159 h].
  it("W16-E1 — presets send now + N days, 90 days clamped to now + 2159 h, all inside the window", () => {
    const now = Date.UTC(2026, 10, 2, 10, 0, 0);
    for (const [days, hours] of [
      [7, 168],
      [30, 720],
      [90, 2159],
    ] as const) {
      const sent = expiryFor({ kind: "preset", days }, now);
      expect(sent, `${days} days`).toBe(new Date(now + hours * H).toISOString());
      const at = Date.parse(sent ?? "");
      expect(at >= now + EXPIRY_MIN_MS && at <= now + EXPIRY_MAX_MS, `${days} days in bounds`).toBe(true);
    }
  });

  // W16-E2 (AC4; D6) — a date is 23:59 local, built from its parts, never UTC midnight. Today is
  // pickable while 23:59 is 2 h away; the max date clamps down onto now + 2159 h without changing
  // the day; a date outside the bounds, or an impossible one, sends nothing.
  it("W16-E2 — a date is 23:59 local inside dateBounds, the max date clamps on the same day, anything else is null", () => {
    const morning = new Date(2026, 10, 2, 10, 0).getTime();
    const { min, max } = dateBounds(morning);
    expect(min, "today is pickable at 10:00").toBe("2026-11-02");
    expect(expiryFor({ kind: "date", date: min }, morning)).toBe(new Date(2026, 10, 2, 23, 59).toISOString());
    const top = expiryFor({ kind: "date", date: max }, morning);
    expect(top, "the max date clamps to now + 2159 h").toBe(new Date(morning + EXPIRY_MAX_MS).toISOString());
    expect(localDate(Date.parse(top ?? "")), "…on the date shown").toBe(max);
    expect(expiryFor({ kind: "date", date: shift(min, -1) }, morning), "before min").toBeNull();
    expect(expiryFor({ kind: "date", date: shift(max, 1) }, morning), "after max").toBeNull();
    expect(expiryFor({ kind: "date", date: "2026-13-01" }, morning), "no month 13").toBeNull();
    expect(expiryFor({ kind: "date", date: "2026-11-2" }, morning), "malformed").toBeNull();

    const late = new Date(2026, 10, 2, 23, 0).getTime();
    expect(dateBounds(late).min, "at 23:00 today is under 2 h from 23:59").toBe("2026-11-03");
    expect(expiryFor({ kind: "date", date: "2026-11-02" }, late)).toBeNull();
  });

  // W16-E3 (AC4; D8) — expired is `expiresAt <= now`: the boundary instant is already expired.
  it("W16-E3 — a token is expired at and after its expiry, active a millisecond before", () => {
    const now = Date.UTC(2026, 10, 2, 10, 0, 0);
    expect(isExpired(new Date(now).toISOString(), now)).toBe(true);
    expect(isExpired(new Date(now + 1).toISOString(), now)).toBe(false);
    expect(isExpired(new Date(now - 1).toISOString(), now)).toBe(true);
  });
});

describe("the label rule", () => {
  // W16-E4 (AC8; D23) — trimmed, then the server's own pattern: an invalid label is never sent.
  it("W16-E4 — normalizeLabel trims and enforces 1–64 of A-Z a-z 0-9 space . _ -", () => {
    const rows: [string, string | null][] = [
      [" a ", "a"],
      ["x".repeat(64), "x".repeat(64)],
      ["x".repeat(65), null],
      ["a.b_c-d e", "a.b_c-d e"],
      ["", null],
      ["   ", null],
      ["a/b", null],
      ["é", null],
    ];
    for (const [raw, expected] of rows) expect(normalizeLabel(raw), JSON.stringify(raw)).toBe(expected);
  });
});

describe("the client configs", () => {
  // W16-E5 (AC6; D9, D10, §6.6, §7) — four clients in order; every block carries the URL; the
  // inline block the secret and no placeholder, the placeholder block that client's own placeholder
  // and never the secret; the JSON parses to the documented shape and Codex is a TOML table.
  it("W16-E5 — four clients, each with an inline and a placeholder block carrying the URL, in the pinned shapes", () => {
    const configs = clientConfigs(URL, SECRET);
    expect(configs.map((c) => c.id)).toEqual(["claude-code", "vscode", "codex", "kilo-code"] satisfies ClientId[]);
    const PLACEHOLDER: Record<ClientId, string> = {
      "claude-code": "${MCP_TOKEN}",
      vscode: "${input:docker-logs-token}",
      codex: 'bearer_token_env_var = "MCP_TOKEN"',
      "kilo-code": "{env:MCP_TOKEN}",
    };
    for (const c of configs) {
      for (const block of [c.inline, c.placeholder]) expect(block.text, `${c.id} carries the URL`).toContain(URL);
      expect(c.inline.text, c.id).toContain(SECRET);
      expect(c.placeholder.text, c.id).not.toContain(SECRET);
      expect(c.placeholder.text, c.id).toContain(PLACEHOLDER[c.id]);
      for (const placeholder of Object.values(PLACEHOLDER)) expect(c.inline.text, `${c.id} inline has no placeholder`).not.toContain(placeholder);
      expect(c.steps.length >= 2 && c.steps.length <= 3, `${c.id} steps`).toBe(true);
    }

    type Server = { type: string; url: string; headers: { Authorization: string }; enabled?: boolean };
    const [claude, vscode, codex, kilo] = configs as [(typeof configs)[0], (typeof configs)[0], (typeof configs)[0], (typeof configs)[0]];
    expect(claude.inline.text).toBe(`claude mcp add --transport http --scope user docker-logs "${URL}" --header "Authorization: Bearer ${SECRET}"`);
    const project = JSON.parse(claude.placeholder.text) as { mcpServers: Record<string, Server> };
    expect(project.mcpServers["docker-logs"]).toEqual({ type: "http", url: URL, headers: { Authorization: "Bearer ${MCP_TOKEN}" } });

    for (const text of [vscode.inline.text, vscode.placeholder.text]) expect((JSON.parse(text) as { servers: Record<string, Server> }).servers["docker-logs"]?.type).toBe("http");
    const prompted = JSON.parse(vscode.placeholder.text) as { inputs: { type: string; id: string; password: boolean }[] };
    expect(prompted.inputs[0]).toMatchObject({ type: "promptString", id: "docker-logs-token", password: true });

    for (const text of [codex.inline.text, codex.placeholder.text]) expect(text.startsWith("[mcp_servers.docker-logs]\n"), text).toBe(true);
    expect(codex.inline.text).toContain(`http_headers = { "Authorization" = "Bearer ${SECRET}" }`);

    for (const text of [kilo.inline.text, kilo.placeholder.text]) expect((JSON.parse(text) as { mcp: Record<string, Server> }).mcp["docker-logs"]).toMatchObject({ type: "remote", url: URL, enabled: true });
  });
});

describe("writeClipboard", () => {
  // W16-E6 (AC7; D11, §7 F9) — over plain HTTP `navigator.clipboard` is absent, and a write can be
  // refused: both are `false`, so the card can never say "Copied" for a token it did not copy.
  it("W16-E6 — false when the clipboard is missing or rejects, true when it resolves, and never throws", async () => {
    const rows: [string, unknown, boolean][] = [
      ["absent", undefined, false],
      ["rejects", { writeText: () => Promise.reject(new DOMException("denied", "NotAllowedError")) }, false],
      ["resolves", { writeText: () => Promise.resolve() }, true],
    ];
    for (const [why, clipboard, expected] of rows) {
      setClipboard(clipboard);
      await expect(writeClipboard(SECRET), why).resolves.toBe(expected);
    }
  });
});
