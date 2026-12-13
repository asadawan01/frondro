import "@/styles/sre.css";

import { notFound } from "next/navigation";
import { connection } from "next/server";
import { Suspense } from "react";

import { SrePage } from "@/features/sre/SrePage";
import { sreEnabled } from "@/lib/sre/agent";

/**
 * `/sre`, the SRE agent's conversation list and global composer (`L2-M3-W05`; scope §3.5.9 :248).
 * D11: while `SRE_AGENT_ADDR` is blank the page is the shell's not-found, exactly what the URL
 * answered before it existed; `connection()` first, so the switch is read per request and never
 * frozen into a prerender (§7 G8). `SrePage` reads `useSearchParams`, so it sits in `<Suspense>`
 * (G12). D32: the chat's stylesheet is imported by the two SRE pages only, never the root layout.
 */
export default async function SreRoute(): Promise<React.JSX.Element> {
  await connection();
  if (!sreEnabled()) notFound();
  return (
    <Suspense>
      <SrePage />
    </Suspense>
  );
}
