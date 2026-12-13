import { backendFetch } from "@/lib/api/backend";

/** The 🔶6 logout relay: the request's `Cookie` goes up, the clearing `Set-Cookie` comes down. */
export async function POST(request: Request): Promise<Response> {
  return backendFetch("/api/v1/auth/logout", { method: "POST" }, request.headers.get("cookie"));
}
