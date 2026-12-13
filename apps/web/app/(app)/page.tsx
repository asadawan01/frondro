import { redirect } from "next/navigation";

/**
 * `/` is not a view of its own: it lands on the fleet Overview unconditionally (`L1_SCOPE.md`
 * §3.5.4), superseding `MVP-M4-W03` D12, under which it resolved to the first authorized host.
 * There is no backend call, so neither the roadmap switch nor the host list can change where `/`
 * goes; an empty fleet is the Overview's own empty state (`L1-M4-W04` D2, D5). A 307, never a
 * 308, so no browser caches a session-gated landing a later layer may move.
 */
export default function IndexRoute(): never {
  redirect("/overview");
}
