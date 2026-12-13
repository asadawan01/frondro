import { cleanup } from "@testing-library/react";
import { afterEach } from "vitest";

/**
 * The opt-in jsdom layout stub (`MVP-M4-W03`).
 *
 * jsdom reports every element at zero height, so a virtualized list renders an empty window and
 * the `ARCHITECTURE.md` §22 bound cannot be observed. Three facts make a stub legitimate rather
 * than a re-implementation of layout:
 *
 *  - `@tanstack/virtual-core@3.17.11` measures its scroll element with `offsetWidth`/
 *    `offsetHeight`, **not** `getBoundingClientRect()`, so one accessor is the whole surface;
 *  - `observeElementRect` delivers the first rect **synchronously**, before it ever looks for
 *    `ResizeObserver` — so no polyfill and no fake timers are needed;
 *  - jsdom defines `offsetHeight`, `clientHeight` and `scrollHeight` as prototype getters, so
 *    they are overridable and nothing else about the DOM changes.
 *
 * It is **opt-in per subtree**: an element reports a height only when it or an ancestor carries
 * `data-test-height`. Every other test in the suite keeps jsdom's zero heights and is
 * unaffected, which is the point — a global non-zero layout would silently change behaviour in
 * unrelated component tests.
 */
function testHeight(element: Element): number {
  const host = element.closest("[data-test-height]");
  return host === null ? 0 : Number(host.getAttribute("data-test-height") ?? 0);
}

Object.defineProperty(HTMLElement.prototype, "offsetHeight", {
  configurable: true,
  get(this: HTMLElement): number {
    return testHeight(this);
  },
});

Object.defineProperty(HTMLElement.prototype, "clientHeight", {
  configurable: true,
  get(this: HTMLElement): number {
    return testHeight(this);
  },
});

/**
 * The virtualizer sizes its spacer with an inline `height`, and the viewer's follow-tail effect
 * reads `scrollHeight` off the scroll element. Taking the spacer's own declared height is the
 * smallest honest answer: it is the number the component just wrote, not a layout computation.
 */
Object.defineProperty(HTMLElement.prototype, "scrollHeight", {
  configurable: true,
  get(this: HTMLElement): number {
    const spacer = this.firstElementChild;
    const declared = spacer instanceof HTMLElement ? Number.parseFloat(spacer.style.height || "0") : 0;
    return Math.max(Number.isNaN(declared) ? 0 : declared, testHeight(this));
  },
});

afterEach(() => {
  cleanup();
});
