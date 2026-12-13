import { render } from "@testing-library/react";
import { describe, expect, expectTypeOf, it } from "vitest";

import type { Host } from "@/lib/api/types";
import { makeHost } from "@/lib/fleet/fixtures";
import type { HostStatus as MockHostStatus } from "@/types/api";

import { HostBadge, HostDot } from "./feedback";

type Props = { status: Host["status"]; reasons?: Host["reasons"] };

const HUES = new Set(["dot--green", "dot--orange", "dot--red", "dot--yellow", "dot--blue"]);
const badgeOf = (props: Props): HTMLElement => render(<HostBadge {...props} />).container;
const dotOf = (props: Props): Element | null => render(<HostDot {...props} />).container.querySelector(".dot");

describe("the host status vocabulary", () => {
  // W01-V1 (AC1, AC8) — design §6.8, "state is never colour alone": with every hue class removed,
  // the four statuses still differ by word, by icon and by dot shape, and each dot names itself.
  // Type-level (D2): the roadmap screens' mock status still fits the wired prop, so they compile
  // unedited — enforced by `frontend-typecheck`.
  it("W01-V1 — each status renders a distinct word, icon and dot shape with hue ignored", () => {
    expectTypeOf<MockHostStatus>().toExtend<Host["status"]>();

    const rows = (["online", "degraded", "offline", "unknown"] as const).map((status) => {
      const badge = badgeOf({ status });
      const dot = dotOf({ status });
      return {
        word: badge.textContent,
        icon: badge.querySelector("svg")?.innerHTML ?? "",
        shape: [...(dot?.classList ?? [])].filter((c) => !HUES.has(c)).sort().join(" "),
        dot: [dot?.getAttribute("role"), dot?.getAttribute("aria-label"), dot?.getAttribute("title")],
      };
    });
    expect(rows.map((r) => r.word)).toEqual(["Online", "Degraded", "Offline", "Unknown"]);
    expect(rows.every((r) => r.icon !== ""), "every badge carries an icon").toBe(true);
    expect(new Set(rows.map((r) => r.icon)).size, "four distinct icons (F7: compared by <svg> markup)").toBe(4);
    expect(rows.map((r) => r.shape)).toEqual(["dot", "dot dot--hollow", "dot dot--glyph", "dot dot--pulse"]);
    expect(rows.map((r) => r.dot)).toEqual(rows.map((r) => ["img", r.word, r.word]));
  });

  // W01-V2 (AC8) — `degraded` says why, as text, on both the badge and the dot's accessible name;
  // no other status shows reasons; a wired `Host`'s own fields render exactly as literals do.
  it("W01-V2 — degraded carries its reasons as text, and only degraded", () => {
    const why: Props = { status: "degraded", reasons: ["heartbeat_late", "clock_skew"] };
    expect(badgeOf(why).textContent).toBe("Degraded · heartbeat late, clock skew");
    expect([dotOf(why)?.getAttribute("aria-label"), dotOf(why)?.getAttribute("title")]).toEqual(["Degraded: heartbeat late, clock skew", "Degraded: heartbeat late, clock skew"]);
    expect(badgeOf({ status: "degraded", reasons: [] }).textContent).toBe("Degraded");
    expect(badgeOf({ status: "offline", reasons: ["heartbeat_expired"] }).textContent).toBe("Offline");
    expect(dotOf({ status: "offline", reasons: ["heartbeat_expired"] })?.getAttribute("aria-label")).toBe("Offline");

    const host = makeHost("host_01", { status: "degraded", reasons: ["docker_unreachable"] });
    expect(badgeOf({ status: host.status, reasons: host.reasons }).innerHTML).toBe(badgeOf({ status: "degraded", reasons: ["docker_unreachable"] }).innerHTML);
    expect(dotOf({ status: host.status, reasons: host.reasons })?.outerHTML).toBe(dotOf({ status: "degraded", reasons: ["docker_unreachable"] })?.outerHTML);
  });
});
