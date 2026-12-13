import { HistoryPage } from "@/features/history/HistoryPage";
import { configuredBufferMax } from "@/lib/bufferMax";

/**
 * Wired (`L1_SCOPE.md` §3.5.11, §4.1; 🔶22; `L1-M9-W22`): `/history` resolves with the roadmap switch
 * off. The browser bound is read on the server and passed down as a number (`bufferMax.ts`, D12).
 */
export default function HistoryPageRoute(): React.JSX.Element {
  return <HistoryPage bufferMax={configuredBufferMax()} />;
}
