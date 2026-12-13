"use client";

/**
 * The provider chip and its two notes (`L2-M3-W06` §6.6; scope §3.5.9 :253): which model provider
 * the agent uses and its state, in the frame headers only — the `/sre` and `/sre/[id]` toolbars and,
 * since `L2-M3-W14` D1, the side panel's header — never in the case view (D7; D-322 as amended).
 *
 * `useProviderStatus` reads W04's `GET /api/sre/provider` **once per frame mount** (D8): no polling,
 * no timer, no retry. While that read is pending, or on any failure (401 included — the page's own
 * reads redirect it), the chip and its notes render nothing. Every state is an icon and a word
 * (D9); `detail` is shown verbatim only as the chip's `title`. Manage usage is the D-320 constant
 * and renders only for the ChatGPT plan in READY (link) or PAUSED (primary) (D10, D11). Continue
 * with ChatGPT renders only for the plan in SIGN_IN_REQUIRED and reveals the CLI sign-in steps
 * (D12, D15): the dashboard has no OAuth button. The welcome note shows once per browser (D14).
 * Since `L2-M4-W17`, the ChatGPT mark is drawn only on Continue with ChatGPT and the chip names the
 * plan in text only (D8; scope §3.5.9), and OpenAI's not-affiliated notice shows under the chip
 * whenever the provider is the plan, in every state (D9).
 * The browser reaches the agent only through the route (invariant 2); nothing here has a `src`.
 */

import { Info, TriangleAlert } from "lucide-react";
import { useEffect, useState } from "react";

import type { ProviderStatus } from "@/gen/observability/sre/v1/investigator_pb";
import { getProviderStatus } from "@/lib/api/sre";
import { createStore, useStore } from "@/lib/store";
import { ChatGptMark } from "@/ui/chatgptMark";

import { CONTINUE_WITH_CHATGPT, MANAGE_USAGE, MANAGE_USAGE_URL, PLAN_NOTICE, PLAN_SIGN_IN, PLAN_WELCOME, providerChip } from "./present";

export type ProviderNotesState = { planWelcomeSeen: boolean };
/** The server and hydration snapshot (`store.ts`, `L1-M5-W07` D11). */
export const NOTES_DEFAULTS: Readonly<ProviderNotesState> = { planWelcomeSeen: false };
/** D14: per browser — there is no per-user state (scope :346). */
export const providerNotes = createStore<ProviderNotesState>("porthole.sre", NOTES_DEFAULTS);

export type ProviderView = { status: ProviderStatus | null; signInOpen: boolean; toggleSignIn: () => void };

const SIGN_IN_ID = "sre-provider-signin";

/** D8: one `getProviderStatus()` per mount; a failure leaves `status` null. */
export function useProviderStatus(): ProviderView {
  const [status, setStatus] = useState<ProviderStatus | null>(null);
  const [signInOpen, setSignInOpen] = useState(false);
  useEffect(() => {
    let live = true;
    void getProviderStatus().then((outcome) => {
      if (live && outcome.ok) setStatus(outcome.value);
    });
    return () => {
      live = false;
    };
  }, []);
  return { status, signInOpen, toggleSignIn: () => setSignInOpen((open) => !open) };
}

export function ProviderChip({ view }: { view: ProviderView }): React.JSX.Element | null {
  if (view.status === null) return null;
  const v = providerChip(view.status);
  const Icon = v.icon;
  const State = v.stateWord?.icon;
  return (
    <span className="sre-provider" data-testid="sre-provider" data-provider={v.kind} data-state={v.state} title={view.status.detail === "" ? undefined : view.status.detail}>
      <span className={v.tone === "gray" ? "badge" : `badge badge--${v.tone}`}>
        {Icon !== null && <Icon />}
        <span className="sre-provider__label">{v.label}</span>
        {v.stateWord !== null && State !== undefined && (
          <>
            <span className="sep" aria-hidden="true">
              ·
            </span>
            <State />
            <span className="sre-provider__state">{v.stateWord.word}</span>
          </>
        )}
      </span>
      {v.manageUsage !== null && (
        <a className={v.manageUsage === "primary" ? "btn btn--primary" : "btn btn--link"} href={MANAGE_USAGE_URL} target="_blank" rel="noopener noreferrer">
          {MANAGE_USAGE}
        </a>
      )}
      {v.signIn && (
        <button type="button" className="btn" data-oai-siwc-button="" aria-expanded={view.signInOpen} aria-controls={SIGN_IN_ID} onClick={view.toggleSignIn}>
          <ChatGptMark className="sre-mark" />
          {CONTINUE_WITH_CHATGPT}
        </button>
      )}
    </span>
  );
}

/**
 * D14, D15: the one-time welcome (plan READY) and the sign-in steps (plan SIGN_IN_REQUIRED, expanded),
 * after OpenAI's notice, which shows whenever the provider is the plan (`L2-M4-W17` D9).
 */
export function ProviderNotes({ view }: { view: ProviderView }): React.JSX.Element | null {
  const notes = useStore(providerNotes, NOTES_DEFAULTS);
  if (view.status === null) return null;
  const v = providerChip(view.status);
  const welcome = v.welcome && !notes.planWelcomeSeen;
  const signIn = v.signIn && view.signInOpen;
  const notice = v.kind === "plan";
  if (!notice && !welcome && !signIn) return null;
  return (
    <>
      {notice && (
        <p className="sre-plan-notice" data-testid="sre-plan-notice">
          {PLAN_NOTICE}
        </p>
      )}
      {welcome && (
        <div className="banner banner--info sre-provider-note" role="status" data-testid="sre-plan-welcome">
          <Info />
          <span className="grow">
            <strong>{PLAN_WELCOME.title}</strong> {PLAN_WELCOME.body}
          </span>
          <button type="button" className="banner__action" onClick={() => providerNotes.set({ planWelcomeSeen: true })}>
            {PLAN_WELCOME.action}
          </button>
        </div>
      )}
      {signIn && (
        <div id={SIGN_IN_ID} className="banner banner--warn sre-provider-note" role="status" data-testid="sre-plan-signin">
          <TriangleAlert />
          <span className="grow">
            {PLAN_SIGN_IN.lead} Run <code>{PLAN_SIGN_IN.login}</code> on your PC, then <code>{PLAN_SIGN_IN.import}</code> on the server.
          </span>
        </div>
      )}
    </>
  );
}
