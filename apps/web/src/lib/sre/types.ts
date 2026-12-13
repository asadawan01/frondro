/**
 * The SRE agent routes' own error codes (`L2-M3-W04` D9, spec §6.3). Each is prefixed `sre_` so it
 * never collides with the backend's taxonomy in `@/lib/api/types`: the agent's `UNAUTHENTICATED` is
 * `sre_misconfigured` (the web's secret is wrong), never `unauthenticated`, which is the session
 * code the browser redirects to `/login` on. `forbidden`, `unauthenticated`, `bad_gateway` and
 * `bad_request` are reused from `ErrorCode`.
 */
export const SreErrorCode = {
  Misconfigured: "sre_misconfigured",
  Unavailable: "sre_unavailable",
  Timeout: "sre_timeout",
  InvalidArgument: "sre_invalid_argument",
  NotFound: "sre_not_found",
  FailedPrecondition: "sre_failed_precondition",
  ResourceExhausted: "sre_resource_exhausted",
  OutOfRange: "sre_out_of_range",
  /** `L2-M4-W17` D6: the ChatGPT plan serves one person, and this install has more than one user. */
  PlanSingleUser: "sre_plan_single_user",
} as const;

export type SreErrorCodeValue = (typeof SreErrorCode)[keyof typeof SreErrorCode];
