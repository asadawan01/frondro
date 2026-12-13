import { SettingsPage } from "@/features/settings/SettingsPage";
import { configuredBufferMax } from "@/lib/bufferMax";

/**
 * Every preference here is local to this browser, with two exceptions. The value the buffer limit
 * *starts from* — `BROWSER_LOG_BUFFER_MAX` is server configuration, so it is read here, in the
 * Server Component, and handed down as a plain number (`MVP-M4-W05` D1). And the MCP access card
 * (🔶21 (3a), `L1-M7-W16`), which an admin's browser fetches from the admin relays after mount:
 * this Server Component reads no admin data.
 */
export default function SettingsRoute(): React.JSX.Element {
  return <SettingsPage defaultBufferMax={configuredBufferMax()} />;
}
