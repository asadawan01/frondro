"use client";

/**
 * Session context. The browser holds no session of its own: the JWT lives in the `HttpOnly`
 * `obs_session` cookie, `requireSession()` resolves it on the server, and the answer arrives
 * here as the plain `initialMe` prop (`MVP-M4-W03` D4).
 *
 * Three things that are deliberate rather than incidental:
 *  - there is **no `useState` initializer that reads storage**. The prototype seeded itself from
 *    `localStorage` during render, which runs during the server prerender too; a plain prop is
 *    both SSR-safe and the repository's existing shape (`app/hosts/[hostId]/page.tsx:8-11`).
 *  - `signIn`/`signOut` call the same same-origin relays the M2 login form called. No host, no
 *    port and no credential ever reaches a client bundle (🔶6).
 *  - `role` comes from `/me` through `meFromResponse`, never from the login reply, which carries
 *    none (`L1-M7-W15` D5): after `signIn` it is `"viewer"` until the `(app)` layout reads `/me`.
 *    In L1 `can()` gates roadmap entries and the Settings MCP access card (`can("admin")`,
 *    `L1-M7-W16` D3). The backend judges every admin route (🔶21 (1a)), so the browser only hides
 *    what the backend refuses. `viewAs` stays for the prototype panel, which is a roadmap surface.
 */

import { useRouter } from "next/navigation";
import { createContext, useCallback, useContext, useMemo, useState, type ReactNode } from "react";

import { meFromResponse } from "@/lib/me";
import type { Me, Role } from "@/types/api";

type SessionValue = {
  me: Me | null;
  role: Role;
  signIn: (username: string, password: string) => Promise<void>;
  signOut: () => Promise<void>;
  viewAs: (role: Role | null) => void;
  can: (capability: Capability) => boolean;
};

export type Capability = "admin" | "control" | "history";

const GRANTS: Record<Role, Capability[]> = {
  admin: ["admin", "control", "history"],
  operator: ["control", "history"],
  viewer: ["history"],
};

const SessionContext = createContext<SessionValue | null>(null);

export function SessionProvider({ initialMe, children }: { initialMe: Me | null; children: ReactNode }): React.JSX.Element {
  const router = useRouter();
  const [me, setMe] = useState<Me | null>(initialMe);
  const [roleOverride, setRoleOverride] = useState<Role | null>(null);

  const signIn = useCallback(async (username: string, password: string) => {
    const response = await fetch("/api/auth/login", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ username, password }),
    });
    if (!response.ok) {
      throw new Error(String(response.status));
    }
    let body: unknown = null;
    try {
      body = await response.json();
    } catch {
      /* the relay passes the upstream body through; a non-JSON 200 is still a signed-in session */
    }
    setMe(meFromResponse(body) ?? { username, displayName: username, email: "", role: "viewer" });
    setRoleOverride(null);
  }, []);

  const signOut = useCallback(async () => {
    try {
      await fetch("/api/auth/logout", { method: "POST" });
    } finally {
      setMe(null);
      // `refresh()` as well as `replace()`: the server renders made while the cookie was valid
      // are cached, and the redirect alone would show them again.
      router.replace("/login");
      router.refresh();
    }
  }, [router]);

  const value = useMemo<SessionValue>(() => {
    const role = roleOverride ?? me?.role ?? "viewer";
    return { me, role, signIn, signOut, viewAs: setRoleOverride, can: (capability) => GRANTS[role].includes(capability) };
  }, [me, roleOverride, signIn, signOut]);

  return <SessionContext.Provider value={value}>{children}</SessionContext.Provider>;
}

export function useSession(): SessionValue {
  const value = useContext(SessionContext);
  if (!value) throw new Error("useSession outside SessionProvider");
  return value;
}
