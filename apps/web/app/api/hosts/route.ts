import { backendFetch } from "@/lib/api/backend";

/** The 🔶6 host-list relay. */
export async function GET(request: Request): Promise<Response> {
  return backendFetch("/api/v1/hosts", {}, request.headers.get("cookie"));
}
