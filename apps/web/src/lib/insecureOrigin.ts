/**
 * Whether a page at `origin` can be read or altered on the way (`L2-M5-W23` D27): plain HTTP to
 * anything but this machine. The local names are the ones browsers trust: `localhost`, `*.localhost`,
 * `127.0.0.0/8` and `[::1]`. Pure; `window.isSecureContext` is not used, because a browser flag can
 * turn it on for an unsafe address. `""` (the prerender) and anything unreadable are not judged.
 */
export function isInsecureOrigin(origin: string): boolean {
  let url: URL;
  try {
    url = new URL(origin);
  } catch {
    return false;
  }
  if (url.protocol !== "http:") return false;
  const host = url.hostname; // lower case, and an IPv4 address in its dotted form
  return !(host === "localhost" || host.endsWith(".localhost") || /^127\.\d+\.\d+\.\d+$/.test(host) || host === "[::1]");
}
