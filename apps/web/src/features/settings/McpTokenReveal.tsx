"use client";

/**
 * The one-time reveal of a new MCP token (`L1-M7-W16`, 🔶21; D9–D12, D20). The secret arrives as a
 * prop from the card's one state value and lives nowhere else: no storage, URL, log, toast, `title`
 * or `aria-label` carries it. Only **Done** closes the sheet — Escape and the scrim do nothing —
 * and Done is what drops the secret.
 */

import { Copy } from "lucide-react";
import { Fragment, useMemo, useRef, useState, type ReactNode } from "react";

import type { McpToken } from "@/lib/api/types";
import { IconButton, Segmented } from "@/ui/controls";
import { Banner, toast } from "@/ui/feedback";
import { Sheet } from "@/ui/overlay";

import { clientConfigs, writeClipboard, type ClientConfig, type ClientId, type Snippet } from "./mcpAccess";

/** D12: a stable no-op, so the sheet's Escape and scrim handlers close nothing. */
const IGNORE = (): void => {};

/** D11's note, shown under a block whose copy did not happen. */
export const COPY_UNAVAILABLE = "Copy is unavailable here: this page is not HTTPS or localhost. Select the text and copy it by hand.";

/**
 * D11: "Copied" only when the clipboard took the text. Otherwise no toast, and the text is
 * selected so a manual copy is one keystroke. The toast never carries the text.
 */
export async function copyOrSelect(text: string, target: HTMLElement | null): Promise<boolean> {
  if (await writeClipboard(text)) {
    toast("Copied");
    return true;
  }
  if (target !== null) window.getSelection()?.selectAllChildren(target);
  return false;
}

/** A backtick pair marks code in a snippet's `where` and in the steps. */
export function withCode(text: string): ReactNode {
  return text.split("`").map((part, i) => (i % 2 === 1 ? <code key={i}>{part}</code> : <Fragment key={i}>{part}</Fragment>));
}

export function CopyBlock({ text, copyLabel }: { text: string; copyLabel: string }): React.JSX.Element {
  const ref = useRef<HTMLElement | null>(null);
  const [failed, setFailed] = useState(false);
  return (
    <>
      <div className="codeblock">
        <code ref={ref}>{text}</code>
        <IconButton label={copyLabel} onClick={() => void copyOrSelect(text, ref.current).then((ok) => setFailed(!ok))}>
          <Copy />
        </IconButton>
      </div>
      {failed && <p className="field__hint adm-hint--error">{COPY_UNAVAILABLE}</p>}
    </>
  );
}

function SnippetField({ snippet }: { snippet: Snippet }): React.JSX.Element {
  return (
    <div className="field">
      <span className="field__label">
        {snippet.title} · {withCode(snippet.where)}
      </span>
      <CopyBlock text={snippet.text} copyLabel={`Copy: ${snippet.title}`} />
    </div>
  );
}

export function McpTokenReveal({ token, secret, url, onDone }: { token: McpToken; secret: string; url: string; onDone: () => void }): React.JSX.Element {
  const configs = useMemo(() => clientConfigs(url, secret), [url, secret]);
  const [clientId, setClientId] = useState<ClientId>("claude-code");
  const client = configs.find((config) => config.id === clientId) ?? (configs[0] as ClientConfig);

  return (
    <Sheet
      open
      size="wide"
      onClose={IGNORE}
      title="Token created"
      subtitle={token.label}
      footer={
        <button type="button" className="btn btn--primary" onClick={onDone}>
          Done
        </button>
      }
    >
      <div className="adm-form">
        <Banner tone="warn">This token is shown only once. Copy it now: it cannot be shown again.</Banner>
        <div className="field">
          <span className="field__label">Token</span>
          <CopyBlock text={secret} copyLabel="Copy token" />
        </div>
        <div className="adm-install-head">
          <span className="t-body-strong grow">Set up a client</span>
          <Segmented<ClientId> label="Client" value={client.id} onChange={setClientId} options={configs.map((config) => ({ value: config.id, label: config.name }))} />
        </div>
        {/* Keyed by client, so a tab's copy-failure notes start clear. */}
        <Fragment key={client.id}>
          <SnippetField snippet={client.inline} />
          <SnippetField snippet={client.placeholder} />
          <ol className="t-footnote">
            {client.steps.map((step) => (
              <li key={step}>{withCode(step)}</li>
            ))}
          </ol>
        </Fragment>
      </div>
    </Sheet>
  );
}
