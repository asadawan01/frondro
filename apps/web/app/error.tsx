"use client";

import { CircleAlert } from "lucide-react";

import { Empty } from "@/ui/feedback";

/**
 * The app-wide error boundary (owner hotfix 2026-11-30). A root `error.tsx` wraps the root
 * layout's children, nested layouts included. A render error in the shell (`app/(app)/layout.tsx`,
 * the sidebar and its menus), on the login page or on any page without a closer boundary lands
 * here, inside the root layout, so fonts, theme and stylesheets stay. Before this file, such an
 * error replaced the whole document with Next's built-in "This page couldn't load". The host pages
 * keep their own closer boundary (`app/(app)/hosts/[hostId]/error.tsx`), which leaves the shell
 * standing. Like that boundary, this one does no logging.
 *
 * **Try Again** asks Next to re-render the segment. **Reload** loads the page fresh, for an error
 * that comes back.
 */
export default function AppError({ retry }: { error: Error & { digest?: string }; retry: () => void }): React.JSX.Element {
  return (
    <Empty
      icon={CircleAlert}
      title="This page couldn’t be shown"
      actions={
        <>
          <button type="button" className="btn" onClick={() => retry()}>
            Try Again
          </button>
          <button type="button" className="btn" onClick={() => window.location.reload()}>
            Reload
          </button>
        </>
      }
    >
      Something failed while showing it. Try again, or reload the page.
    </Empty>
  );
}
