import { AgentsPage } from "@/features/admin/AgentsPage";
import { requireRoadmap } from "@/lib/roadmap";

/** Roadmap (`MVP_SCOPE.md` §4.1): with the switch off this URL does not resolve at all. */
export default function AgentsPageRoute(): React.JSX.Element {
  requireRoadmap();
  return <AgentsPage />;
}
