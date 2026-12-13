"use client";

// A Server Component cannot hand a component to a Client Component as a prop — React would
// have to serialize a function across the boundary. `Empty` takes its icon that way, so the
// screens that use it declare themselves client-side. Neither does any server work.

import { Compass } from "lucide-react";
import Link from "next/link";

import { Toolbar } from "@/shell/AppShell";
import { Empty } from "@/ui/feedback";

/** The in-shell `*` route (`App.tsx:41-50`): the frame stays, the pane says what happened. */
export default function ShellNotFound(): React.JSX.Element {
  return (
    <>
      <Toolbar title="Not found" />
      <Empty icon={Compass} title="There’s nothing at this address" actions={<Link className="btn" href="/overview">Back to Overview</Link>}>
        The host or container may have been removed, or the link is incomplete.
      </Empty>
    </>
  );
}
