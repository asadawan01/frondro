import { backendFetch } from "@/lib/api/backend";

/** The 🔶6 session-probe relay. */
export async function GET(request: Request): Promise<Response> {
  return backendFetch("/api/v1/me", {}, request.headers.get("cookie"));
}
