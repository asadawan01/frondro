import { fromJson, type JsonValue } from "@bufbuild/protobuf";
import { describe, expect, it } from "vitest";

import { HISTORY_PRESETS, LIVE_RANGES, parseStatsRange, DEFAULT_LIVE_RANGE } from "@/features/stats/statsRange";
import { CreateConversationRequestSchema } from "@/gen/observability/sre/v1/investigator_pb";
import { contextRequestJson } from "@/lib/api/sre";

import { draftContext, investigateHref, resolveRange } from "./context";

const NOW = 1_795_788_000_000;
const CONTAINER = "a".repeat(64);

describe("Investigate's context", () => {
  // T6 (AC8; D5, D6) — Investigate resolves the page's range at the click (live and preset against
  // now, Custom as is) into the draft URL, which round-trips to the chip; anything that is not a
  // valid Custom pair with both ids is no chip. The create body carries the window as decimal-string
  // nanoseconds, exact past 2^53, and W04's strict `fromJson` accepts it (gotcha 8).
  it("T6 — the Investigate URL, its draft context and the create body", () => {
    const live = LIVE_RANGES[0] ?? DEFAULT_LIVE_RANGE;
    expect(resolveRange(live, NOW)).toEqual({ fromMs: 1_795_787_940_000, toMs: NOW });
    expect(resolveRange(HISTORY_PRESETS[0] ?? live, NOW)).toEqual({ fromMs: 1_795_784_400_000, toMs: NOW });
    expect(resolveRange(parseStatsRange("1795787400000_1795788000000", { live: true, fallback: live }), NOW)).toEqual({ fromMs: 1_795_787_400_000, toMs: NOW });

    const href = investigateHref({ hostId: "host_01", containerId: CONTAINER, range: live, now: NOW });
    expect(href).toBe(`/sre?hostId=host_01&containerId=${CONTAINER}&range=1795787940000_1795788000000`);
    const draft = draftContext(new URLSearchParams(href.slice("/sre?".length)));
    expect(draft).toEqual({ hostId: "host_01", containerId: CONTAINER, fromMs: 1_795_787_940_000, toMs: NOW });
    for (const query of [`containerId=${CONTAINER}&range=1_70000`, `hostId=host_01&containerId=&range=1_70000`, `hostId=host_01&containerId=${CONTAINER}&range=1h`, `hostId=host_01&containerId=${CONTAINER}&range=5_4`, `hostId=host_01&containerId=${CONTAINER}`]) {
      expect(draftContext(new URLSearchParams(query)), query).toBeNull();
    }

    const body = contextRequestJson(draft ?? { hostId: "", containerId: "", fromMs: 0, toMs: 0 });
    expect(body).toBe(`{"context":{"container":{"hostId":"host_01","containerId":"${CONTAINER}"},"range":{"startUnixNano":"1795787940000000000","endUnixNano":"1795788000000000000"}}}`);
    const parsed = fromJson(CreateConversationRequestSchema, JSON.parse(body) as JsonValue);
    expect(parsed.context?.range?.startUnixNano).toBe(1_795_787_940_000_000_000n);
  });
});
