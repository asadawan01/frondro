import { describe, expect, it } from "vitest";

import { meFromResponse } from "./me";

describe("meFromResponse", () => {
  // W15-M1 (AC2; D5) — `/me` is the only role source, and only its three exact values survive:
  // anything else is the least-privileged `viewer`, never a sign-out. The username rule is unchanged.
  it("W15-M1 — keeps exactly admin/operator/viewer, else viewer; a missing or empty username is no session", () => {
    const rows: { name: string; user: Record<string, unknown>; role: string | null }[] = [
      { name: "admin", user: { username: "root", role: "admin" }, role: "admin" },
      { name: "operator", user: { username: "root", role: "operator" }, role: "operator" },
      { name: "viewer", user: { username: "root", role: "viewer" }, role: "viewer" },
      { name: "absent", user: { username: "root" }, role: "viewer" },
      { name: "null", user: { username: "root", role: null }, role: "viewer" },
      { name: "wrong case", user: { username: "root", role: "Admin" }, role: "viewer" },
      { name: "unknown", user: { username: "root", role: "root" }, role: "viewer" },
      { name: "not a string", user: { username: "root", role: 7 }, role: "viewer" },
      { name: "no username", user: { role: "admin" }, role: null },
      { name: "empty username", user: { username: "", role: "admin" }, role: null },
    ];

    for (const row of rows) {
      const me = meFromResponse({ version: 1, user: row.user });
      if (row.role === null) {
        expect(me, row.name).toBeNull();
      } else {
        expect(me, row.name).toEqual({ username: "root", displayName: "root", email: "", role: row.role });
      }
    }
    expect(meFromResponse(null)).toBeNull();
  });

  // W19-M1 (AC3; D6) — the central version survives only as a non-empty string; otherwise the key is absent.
  it("W19-M1 — keeps centralVersion only as a non-empty string", () => {
    const rows: { value: unknown; want: string | undefined }[] = [
      { value: "v0.1.0-49-g626e1bf", want: "v0.1.0-49-g626e1bf" },
      { value: "dev", want: "dev" },
      { value: undefined, want: undefined },
      { value: null, want: undefined },
      { value: 7, want: undefined },
      { value: "", want: undefined },
    ];
    for (const row of rows) {
      const body: Record<string, unknown> = { version: 1, user: { username: "root", role: "operator" } };
      if (row.value !== undefined) body.centralVersion = row.value;
      const me = meFromResponse(body);
      const base = { username: "root", displayName: "root", email: "", role: "operator" };
      expect(me, String(row.value)).toEqual(row.want === undefined ? base : { ...base, centralVersion: row.want });
      expect(me !== null && "centralVersion" in me, String(row.value)).toBe(row.want !== undefined);
    }
  });
});
