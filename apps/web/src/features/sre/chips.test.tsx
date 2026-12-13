import { act, cleanup, render } from "@testing-library/react";
import { useEffect } from "react";
import { afterEach, describe, expect, it } from "vitest";

import type { Container } from "@/lib/api/types";
import { makeHost } from "@/lib/fleet/fixtures";
import { FleetProvider, useFleetStore } from "@/lib/fleet/FleetProvider";

import { useContainerName } from "./chips";

// The owner's change of 2026-11-29 (HOTFIX: sre-container-names): the SRE labels name a container from its host's
// live inventory, and fall back to its short id when the fleet does not list it.

afterEach(cleanup);

const HOST = "host-a";
const LISTED = "2c7b6c8262ac0000000000000000000000000000000000000000000000000000";
const UNLISTED = "9f00aa11bb22cc33dd44ee55ff6600778899aabbccddeeff0011223344556677";

const container = (containerId: string, name: string): Container => ({ containerId, name, image: "img", state: "running", status: "Up", createdAt: null });

function Name({ hostId, containerId }: { hostId: string; containerId: string }): React.JSX.Element {
  return <span data-testid={containerId}>{useContainerName(hostId, containerId)}</span>;
}

/** Seeds the host's inventory once mounted, as the host page does (D11). */
function Seed({ containers }: { containers: Container[] }): null {
  const store = useFleetStore();
  useEffect(() => {
    store?.seedInventory(HOST, { kind: "list", containers });
  }, [store, containers]);
  return null;
}

describe("useContainerName", () => {
  it("C1 — a listed container shows its name; an unlisted one, another host's, or no fleet shows its short id", () => {
    const seeded = [container(LISTED, "gostream")];
    const { getByTestId } = render(
      <FleetProvider hosts={[makeHost(HOST, { name: "Local Docker host" })]}>
        <Seed containers={seeded} />
        <Name hostId={HOST} containerId={LISTED} />
        <Name hostId={HOST} containerId={UNLISTED} />
        <Name hostId="host-b" containerId="0123456789abcdef" />
      </FleetProvider>,
    );
    expect([getByTestId(LISTED).textContent, getByTestId(UNLISTED).textContent, getByTestId("0123456789abcdef").textContent]).toEqual(["gostream", "9f00aa11bb22", "0123456789ab"]);
    cleanup();
    act(() => {
      render(<Name hostId={HOST} containerId={LISTED} />);
    });
    expect(document.querySelector(`[data-testid="${LISTED}"]`)?.textContent).toBe("2c7b6c8262ac");
  });
});
