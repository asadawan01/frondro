import { AuditPage } from "@/features/admin/AuditPage";
import { requireRoadmap } from "@/lib/roadmap";

/** Roadmap (`MVP_SCOPE.md` §4.1): with the switch off this URL does not resolve at all. */
export default function AuditPageRoute(): React.JSX.Element {
  requireRoadmap();
  return <AuditPage />;
}
