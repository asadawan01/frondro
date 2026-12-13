"use client";

// A Server Component cannot hand a component to a Client Component as a prop — React would
// have to serialize a function across the boundary. `Empty` takes its icon that way, so the
// screens that use it declare themselves client-side. Neither does any server work.

import { Compass } from "lucide-react";
import Link from "next/link";

import { Empty } from "@/ui/feedback";

/** The `*` route of the prototype's map (`App.tsx:41-50`), outside the shell. */
export default function NotFound(): React.JSX.Element {
  return (
    <Empty icon={Compass} title="There’s nothing at this address" actions={<Link className="btn" href="/overview">Back to Overview</Link>}>
      The host or container may have been removed, or the link is incomplete.
    </Empty>
  );
}
