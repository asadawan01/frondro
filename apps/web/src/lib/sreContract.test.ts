import { create, fromBinary, toBinary, toJson } from "@bufbuild/protobuf";
import { describe, expect, it } from "vitest";

import { ConversationEventSchema, InvestigatorService } from "@/gen/observability/sre/v1/investigator_pb";

// The generated sre/v1 contract under the locked @bufbuild/protobuf (spec L2-M3-P02 T8, AC6): int64 is a
// bigint in memory and a decimal string in JSON, which W04's SSE ids rely on; a half-bumped pin fails here.
describe("sre/v1 generated contract", () => {
  it("round-trips through the locked runtime", () => {
    const event = create(ConversationEventSchema, {
      seq: 7n,
      timeUnixNano: 1_700_000_000_000_000_000n,
      turnId: "t1",
      kind: { case: "answerDelta", value: { text: "hi" } },
    });
    const back = fromBinary(ConversationEventSchema, toBinary(ConversationEventSchema, event));
    expect(back.seq).toBe(7n);
    expect(back.kind.case).toBe("answerDelta");
    expect(toJson(ConversationEventSchema, back)).toEqual({
      seq: "7",
      timeUnixNano: "1700000000000000000",
      turnId: "t1",
      answerDelta: { text: "hi" },
    });
    expect(InvestigatorService.method.attach.methodKind).toBe("server_streaming");
  });
});
