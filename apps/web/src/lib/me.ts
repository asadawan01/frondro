/**
 * `GET /api/v1/me` → the session identity the shell renders.
 *
 * **This module deliberately carries no `"use client"` directive** — the `view.ts:8-19` rule.
 * `app/(app)/layout.tsx` is a Server Component and *calls* this to build the `initialMe` prop;
 * a function exported from a `"use client"` module cannot be invoked on the server, because
 * React substitutes a client reference and the call throws at request time.
 *
 * `/me` carries `user.username` and, since `L1-M7-B20` (H4), `user.role` (`src/lib/api/types.ts`
 * `MeResponse`). `/me` is the only role source (🔶21 (1a); `L1-M7-W15` D5): the role is kept only
 * when it is exactly `admin`, `operator` or `viewer`, and anything else is `"viewer"` — least
 * privilege, never a sign-out. The backend judges every admin route; the role here only decides
 * what the shell shows. The display fields are derived rather than invented (`MVP-M4-W03` D4).
 * Since `L2-M4-W19` (D6) `/me` also carries `centralVersion`, the backend's build version: it is
 * kept only when it is a non-empty string, and otherwise the key is absent.
 */

import type { MeResponse } from "@/lib/api/types";
import type { Me, Role } from "@/types/api";

function roleOf(value: unknown): Role {
  return value === "admin" || value === "operator" || value === "viewer" ? value : "viewer";
}

export function meFromResponse(body: unknown): Me | null {
  const response = body as MeResponse | null;
  const user = response?.user;
  const username = user?.username;
  if (typeof username !== "string" || username === "") {
    return null;
  }
  const centralVersion: unknown = response?.centralVersion;
  return {
    username,
    displayName: username,
    email: "",
    role: roleOf(user?.role),
    ...(typeof centralVersion === "string" && centralVersion !== "" ? { centralVersion } : {}),
  };
}
