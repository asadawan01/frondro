/**
 * The Settings MCP access card's pure model (`L1-M7-W16`, 🔶21): the expiry window and presets,
 * the label rule, the endpoint, the four client config blocks and the one honest clipboard write.
 * No React, no fetch, no storage.
 *
 * The client formats are pinned in `specs/spec_L1-M7-W16.md` §7 (checked 2026-11-02). JSON blocks
 * are built from objects and serialised, never templated; TOML strings are `JSON.stringify`'d,
 * which is a valid TOML basic string for this ASCII (§6.3).
 */

/** D10: the server's name and the placeholder variable in every block. */
export const MCP_SERVER_NAME = "docker-logs";
export const MCP_TOKEN_ENV = "MCP_TOKEN";

/** D17: `persistence.MaxMCPTokens` (`persistence/mcptokens.go:26`); expired records count. */
export const MCP_TOKEN_LIMIT = 20;

/** D23: `persistence/mcptokens.go:42`, applied after a trim. */
export const LABEL_PATTERN = /^[A-Za-z0-9 ._-]{1,64}$/;

const HOUR_MS = 3_600_000;
const DAY_MS = 24 * HOUR_MS;

/** D5: the server's 1 h–2160 h with a 1 h margin at each end, so browser clock drift cannot fail a preset. */
export const EXPIRY_MIN_MS = 2 * HOUR_MS;
export const EXPIRY_MAX_MS = 2159 * HOUR_MS;

export const EXPIRY_PRESET_DAYS = [7, 30, 90] as const;
export type PresetDays = (typeof EXPIRY_PRESET_DAYS)[number];
export const DEFAULT_PRESET_DAYS: PresetDays = 30;

/** `date` is a local `YYYY-MM-DD`, as `<input type="date">` gives it. */
export type ExpiryChoice = { kind: "preset"; days: PresetDays } | { kind: "date"; date: string };

const pad = (n: number): string => String(n).padStart(2, "0");

/** The local calendar date of an instant, `YYYY-MM-DD`. */
export function localDate(ms: number): string {
  const d = new Date(ms);
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}`;
}

/** D6: the date input's `min` and `max` — the local dates of `now + MIN` and `now + MAX`. */
export function dateBounds(nowMs: number): { min: string; max: string } {
  return { min: localDate(nowMs + EXPIRY_MIN_MS), max: localDate(nowMs + EXPIRY_MAX_MS) };
}

const clamp = (value: number, lo: number, hi: number): number => Math.min(Math.max(value, lo), hi);

/**
 * The `expiresAt` to send, always inside `[now + MIN, now + MAX]`. A preset is `now + days`, so
 * 90 days clamps to `now + 2159 h` (D5). A date is 23:59 local on that day, built from its parts —
 * `new Date("YYYY-MM-DD")` would be UTC midnight (D6) — and `null` when malformed or outside
 * `dateBounds`. The clamp only moves the time of day, never the date.
 */
export function expiryFor(choice: ExpiryChoice, nowMs: number): string | null {
  const lo = nowMs + EXPIRY_MIN_MS;
  const hi = nowMs + EXPIRY_MAX_MS;
  if (choice.kind === "preset") return new Date(clamp(nowMs + choice.days * DAY_MS, lo, hi)).toISOString();

  const parts = /^(\d{4})-(\d{2})-(\d{2})$/.exec(choice.date);
  if (parts === null) return null;
  const [year, month, day] = [Number(parts[1]), Number(parts[2]), Number(parts[3])];
  const at = new Date(year, month - 1, day, 23, 59, 0, 0);
  // `Date` rolls an impossible day over ("2026-13-01" becomes January 2027): refuse it instead.
  if (at.getFullYear() !== year || at.getMonth() !== month - 1 || at.getDate() !== day) return null;
  const { min, max } = dateBounds(nowMs);
  if (choice.date < min || choice.date > max) return null;
  return new Date(clamp(at.getTime(), lo, hi)).toISOString();
}

/** D8: judged on the browser's clock; no field carries it (`L1-M7-B22` D3). */
export function isExpired(expiresAt: string, nowMs: number): boolean {
  return Date.parse(expiresAt) <= nowMs;
}

/** D23: the trimmed label, or `null` when it breaks the server's rule. */
export function normalizeLabel(raw: string): string | null {
  const label = raw.trim();
  return LABEL_PATTERN.test(label) ? label : null;
}

/** The URL every block carries: this page's origin, so it is whatever address the admin opened. */
export function mcpEndpoint(origin: string): string {
  return `${origin}/api/mcp`;
}

export type Snippet = { title: string; where: string; text: string };

export type ClientId = "claude-code" | "vscode" | "codex" | "kilo-code";

/** `steps` is two or three lines; a backtick pair marks code in `where` and `steps`. */
export type ClientConfig = { id: ClientId; name: string; inline: Snippet; placeholder: Snippet; steps: string[] };

const json = (value: unknown): string => JSON.stringify(value, null, 2);
const toml = (value: string): string => JSON.stringify(value);

const INLINE_TITLE = "Token inline";
const ENV_TITLE = "Token from the environment";

/**
 * D9: one config per confirmed client, in this order, each with the token inline and with the
 * client's own documented placeholder — `${MCP_TOKEN}` (Claude Code), `${input:…}` (VS Code), a
 * variable name (Codex) and `{env:MCP_TOKEN}` (Kilo Code, no `$`).
 */
export function clientConfigs(url: string, secret: string): ClientConfig[] {
  const bearer = `Bearer ${secret}`;
  const inputId = `${MCP_SERVER_NAME}-token`;
  const http = (authorization: string): Record<string, unknown> => ({ type: "http", url, headers: { Authorization: authorization } });
  const remote = (authorization: string): Record<string, unknown> => ({ type: "remote", url, headers: { Authorization: authorization }, enabled: true });
  const codexHead = `[mcp_servers.${MCP_SERVER_NAME}]\nurl = ${toml(url)}`;

  return [
    {
      id: "claude-code",
      name: "Claude Code",
      inline: { title: INLINE_TITLE, where: "a terminal; stored in `~/.claude.json`", text: `claude mcp add --transport http --scope user ${MCP_SERVER_NAME} "${url}" --header "Authorization: ${bearer}"` },
      placeholder: { title: ENV_TITLE, where: "`.mcp.json` in a project root", text: json({ mcpServers: { [MCP_SERVER_NAME]: http("Bearer ${" + MCP_TOKEN_ENV + "}") } }) },
      steps: [
        "Run the first block once. It adds the server for every project, and the command stays in your shell history.",
        "Or put the second block in a project’s `.mcp.json` and set `MCP_TOKEN` to the token in the shell that starts `claude`.",
        "Check with `claude mcp list`.",
      ],
    },
    {
      id: "vscode",
      name: "VS Code",
      inline: { title: INLINE_TITLE, where: "your user `mcp.json` — Command Palette › MCP: Open User Configuration", text: json({ servers: { [MCP_SERVER_NAME]: http(bearer) } }) },
      placeholder: {
        title: "Token asked for at start",
        where: "`.vscode/mcp.json` or your user `mcp.json`",
        text: json({
          inputs: [{ type: "promptString", id: inputId, description: "Docker Logs MCP token", password: true }],
          servers: { [MCP_SERVER_NAME]: http("Bearer ${input:" + inputId + "}") },
        }),
      },
      steps: [
        "Merge a block into the file’s `servers` (and `inputs`).",
        "The user file lives in your profile, outside any repository. Keep the first block there.",
        "With the second, VS Code asks for the token the first time the server starts, and keeps it.",
      ],
    },
    {
      id: "codex",
      name: "Codex",
      inline: { title: INLINE_TITLE, where: "`~/.codex/config.toml`, shared by the Codex CLI and IDE extension", text: `${codexHead}\nhttp_headers = { "Authorization" = ${toml(bearer)} }` },
      placeholder: { title: ENV_TITLE, where: "`~/.codex/config.toml`, shared by the Codex CLI and IDE extension", text: `${codexHead}\nbearer_token_env_var = ${toml(MCP_TOKEN_ENV)}` },
      steps: ["Add one block to `~/.codex/config.toml`.", "With the second, set `MCP_TOKEN` to the token in the environment Codex starts from.", "Check with `codex mcp list`, or `/mcp` in a session."],
    },
    {
      id: "kilo-code",
      name: "Kilo Code",
      inline: { title: INLINE_TITLE, where: "`~/.config/kilo/kilo.jsonc`, the global config", text: json({ mcp: { [MCP_SERVER_NAME]: remote(bearer) } }) },
      placeholder: { title: ENV_TITLE, where: "the global config, or a project’s `kilo.jsonc` or `.kilo/kilo.jsonc`", text: json({ mcp: { [MCP_SERVER_NAME]: remote("Bearer {env:" + MCP_TOKEN_ENV + "}") } }) },
      steps: ["Merge a block into the file’s `mcp`. A project’s config overrides the global one.", "The second reads `MCP_TOKEN` from the environment. Kilo writes it `{env:…}`, with no `$`."],
    },
  ];
}

/**
 * D11: `true` only when the text reached the clipboard. `navigator.clipboard` is `[SecureContext]`,
 * so over plain HTTP on the tailnet it is `undefined` (§7 F9, F10); a rejected write is `false`
 * too. Never throws, so a caller can never say "Copied" for a token that was not copied.
 */
export async function writeClipboard(text: string): Promise<boolean> {
  try {
    const clipboard = (navigator as { clipboard?: Partial<Clipboard> }).clipboard;
    if (typeof clipboard?.writeText !== "function") return false;
    await clipboard.writeText(text);
    return true;
  } catch {
    return false;
  }
}
