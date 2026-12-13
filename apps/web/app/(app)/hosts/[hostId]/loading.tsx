import { SkeletonRows } from "@/ui/feedback";

/**
 * The detail pane while a host page or a container page awaits its own fetches (`L1-M4-W05` D1).
 * It never wraps this segment's layout, whose agent round trip has its own `<Suspense>`.
 */
export default function HostDetailLoading(): React.JSX.Element {
  return (
    <div className="tabbody">
      <SkeletonRows rows={4} />
    </div>
  );
}
