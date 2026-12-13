"use client";

import { CircleAlert } from "lucide-react";

import { Empty } from "@/ui/feedback";

/**
 * A render error in the host page, the container page or their client subtrees (`L1-M4-W05` D3),
 * contained in the detail pane so the container list beside it survives. Data failures never
 * reach it: they arrive as values, and `backendFetch` never throws. No logging here.
 */
export default function HostDetailError({ retry }: { error: Error & { digest?: string }; retry: () => void }): React.JSX.Element {
  return (
    <div className="tabbody host-error">
      <Empty
        icon={CircleAlert}
        title="This page couldn’t be shown"
        actions={
          <button type="button" className="btn" onClick={() => retry()}>
            Try Again
          </button>
        }
      >
        Something failed while showing it. The container list is unaffected.
      </Empty>
    </div>
  );
}
