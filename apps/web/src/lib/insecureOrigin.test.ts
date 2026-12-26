import { expect, it } from "vitest";

import { isInsecureOrigin } from "./insecureOrigin";

// W23-U2 (AC5; D27) — plain HTTP to anything but this machine warns; a name that only starts like localhost is no exception.
it("W23-U2 — only plain HTTP from a non-loopback address is insecure", () => {
  const rows: [origin: string, insecure: boolean][] = [
    ["http://192.0.2.10:3000", true],
    ["http://central.lan", true],
    ["http://localhost.example.com", true],
    ["http://127.0.0.1.example.com", true],
    ["https://192.0.2.10:3000", false],
    ["https://central.lan", false],
    ["http://localhost:3000", false],
    ["http://a.localhost", false],
    ["http://127.0.0.2", false],
    ["http://[::1]:3000", false],
    ["", false],
  ];
  for (const [origin, insecure] of rows) expect(isInsecureOrigin(origin), JSON.stringify(origin)).toBe(insecure);
});
