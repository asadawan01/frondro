"use client";

/**
 * Sign in (§15). Password first because that is what the MVP ships; the SSO button is the
 * provider-agnostic seam the architecture asks for, and it is **roadmap** (§4.0 :114). A wrong
 * password shakes the card, the way a lock screen does — the error is felt before it is read.
 *
 * Wired to the existing M2 session flow (`MVP-M4-W03` D4): `signIn` posts to the **relative**
 * `/api/auth/login` relay, so it is same-origin with no CORS and no host or port anywhere in a
 * client bundle (🔶6), and the session cookie is set `HttpOnly` by the backend and never read
 * here.
 *
 * Two things carried over from the M2 form rather than from the prototype, because both are
 * load-bearing and neither is visible:
 *  - the password field is **uncontrolled**. The credential is read out of the form once, at
 *    submit, and is never held in React state, so it is never written into the rendered markup.
 *    Only whether the field is non-empty reaches state, because the button needs it.
 *  - `method="post"`. `onSubmit` calls `preventDefault`, so it never fires once hydrated — but a
 *    submit *before* hydration falls through to a native submit, and the HTML default is GET,
 *    which puts the password in the query string and from there into history, the `Referer`
 *    header and every access log.
 */

import { ArrowRight, KeyRound, LoaderCircle } from "lucide-react";
import { useRouter } from "next/navigation";
import { useRef, useState } from "react";

import { Roadmap } from "@/lib/roadmap";
import { useSession } from "@/lib/session";
import { APP_NAME, AppIcon } from "@/shell/AppIcon";
import { ScopeTag } from "@/ui/feedback";

export function LoginPage(): React.JSX.Element {
  const { signIn } = useSession();
  const router = useRouter();
  const passwordRef = useRef<HTMLInputElement | null>(null);
  const [username, setUsername] = useState("");
  const [hasPassword, setHasPassword] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [shaking, setShaking] = useState(false);

  // `/overview` is the landing (scope §3.5.4); nothing remembers a return path.
  const destination = "/overview";

  const setPassword = (value: string): void => {
    if (passwordRef.current) passwordRef.current.value = value;
    setHasPassword(value.length > 0);
  };

  const submit = async (name: string, secret: string): Promise<void> => {
    setBusy(true);
    setError(null);
    try {
      await signIn(name, secret);
      router.replace(destination);
    } catch {
      setError("That username or password isn’t right.");
      setShaking(true);
      setPassword("");
      window.setTimeout(() => setShaking(false), 520);
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="login">
      <div className={`login__card ${shaking ? "is-shaking" : ""}`}>
        <AppIcon size={72} />
        <div className="login__title">
          <h1 className="t-title2">Sign in to {APP_NAME}</h1>
          <p className="t-secondary" style={{ marginTop: 4 }}>
            Live logs and stats from your Docker hosts.
          </p>
        </div>

        <form
          className="login__form"
          method="post"
          data-testid="login-form"
          onSubmit={(e) => {
            e.preventDefault();
            void submit(username, passwordRef.current?.value ?? "");
          }}
        >
          <div className={`login__fields ${error ? "is-invalid" : ""}`}>
            <input name="username" placeholder="Username" aria-label="Username" autoComplete="username" autoFocus spellCheck={false} value={username} onChange={(e) => setUsername(e.target.value)} />
            <input ref={passwordRef} name="password" type="password" placeholder="Password" aria-label="Password" autoComplete="current-password" onChange={(e) => setHasPassword(e.target.value.length > 0)} />
          </div>
          <div className="login__error" role="alert" data-testid="login-error">
            {error}
          </div>
          <button type="submit" className="btn btn--primary btn--lg btn--block" disabled={busy || !username || !hasPassword}>
            {busy ? <LoaderCircle className="spin" /> : null}
            {busy ? "Signing In…" : "Sign In"}
            {!busy && <ArrowRight />}
          </button>
        </form>

        <Roadmap>
          <div className="login__divider">or</div>
          <button type="button" className="btn btn--lg btn--block" disabled={busy} onClick={() => void submit("admin", "sso")}>
            <KeyRound />
            Continue with Single Sign-On
            <ScopeTag scope="later" section="§15" />
          </button>

          <div className="login__hint">
            Prototype accounts:{" "}
            {(["admin", "operator", "viewer"] as const).map((name, i) => (
              <span key={name}>
                {i > 0 && " · "}
                <button
                  type="button"
                  onClick={() => {
                    setUsername(name);
                    setPassword("prototype");
                    setError(null);
                  }}
                >
                  {name}
                </button>
              </span>
            ))}
          </div>
        </Roadmap>
      </div>
      <Roadmap>
        <div className="login__foot">Design prototype · mock data only</div>
      </Roadmap>
    </div>
  );
}
