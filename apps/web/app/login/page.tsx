import { LoginPage } from "@/features/auth/LoginPage";
import { SessionProvider } from "@/lib/session";

/**
 * Sign in sits outside the `(app)` group, so it is the one screen with no resolved session.
 * The provider is mounted with `initialMe={null}` purely so `signIn` has somewhere to live:
 * thin by construction (W01 D1/R5), with every branch inside the synchronous Client Component.
 */
export default function LoginRoute(): React.JSX.Element {
  return (
    <SessionProvider initialMe={null}>
      <LoginPage />
    </SessionProvider>
  );
}
