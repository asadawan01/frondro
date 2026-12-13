import { CombinedLogsPage } from "@/features/logs/CombinedLogsPage";
import { requireRoadmap } from "@/lib/roadmap";

/** Roadmap (`MVP_SCOPE.md` §4.1): with the switch off this URL does not resolve at all. */
export default function CombinedLogsPageRoute(): React.JSX.Element {
  requireRoadmap();
  return <CombinedLogsPage />;
}
