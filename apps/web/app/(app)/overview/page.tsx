import { OverviewPage } from "@/features/overview/OverviewPage";

/**
 * Wired (`L1_SCOPE.md` §3.5.3, §4.1; 🔶7; `L1-M4-W03`): the fleet Overview resolves with the
 * roadmap switch off. It reads the fleet status provider `AppShell` mounts, so it takes no props.
 */
export default function OverviewPageRoute(): React.JSX.Element {
  return <OverviewPage />;
}
