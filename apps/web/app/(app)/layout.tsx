import { backendFetch } from "@/lib/api/backend";
import { hostsFromBody } from "@/lib/api/hosts";
import { requireSession } from "@/lib/api/session";
import type { Host } from "@/lib/api/types";
import { centrifugoBrowserUrl } from "@/lib/centrifugoUrl";
import { meFromResponse } from "@/lib/me";
import { sreEnabled } from "@/lib/sre/agent";
import { AppShell } from "@/shell/AppShell";

/**
 * The authenticated segment. `(app)` is a route group: it adds no URL segment, it only gives
 * every screen inside the shell one guard and one place to resolve what the shell needs.
 *
 * An unauthenticated visit redirects to `/login` before any child renders — `requireSession()`
 * checks the cookie as a UX affordance and the backend's own 401 as the authority (W01 D7).
 * Thin by construction (R5): the guard lives in `src/lib/api/session.ts`, the mapping in the
 * directive-free `src/lib/me.ts` and `src/lib/api/hosts.ts`, and everything branching is a
 * synchronous Client Component taking plain props.
 *
 * `L1-M4-W01` D13: the shell mounts the one fleet status provider, so the server-only Centrifugo
 * URL is handed down here, once, as a plain prop.
 *
 * `L2-M3-W05` D24: the SRE switch is read here, once, and passed only when on (D19).
 */
export default async function AppLayout({ children }: { children: React.ReactNode }): Promise<React.JSX.Element> {
  const cookie = await requireSession();

  const [meResponse, hostsResponse] = await Promise.all([
    backendFetch("/api/v1/me", {}, cookie),
    backendFetch("/api/v1/hosts", {}, cookie),
  ]);

  let me: unknown = null;
  if (meResponse.status === 200) {
    try {
      me = await meResponse.json();
    } catch {
      me = null;
    }
  }

  let hosts: Host[] = [];
  if (hostsResponse.status === 200) {
    try {
      hosts = hostsFromBody(await hostsResponse.json()) ?? [];
    } catch {
      hosts = [];
    }
  }

  return (
    <AppShell initialMe={meFromResponse(me)} hosts={hosts} centrifugoUrl={centrifugoBrowserUrl()} {...(sreEnabled() ? { sreEnabled: true } : {})}>
      {children}
    </AppShell>
  );
}
