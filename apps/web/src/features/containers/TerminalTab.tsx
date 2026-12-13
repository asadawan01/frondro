"use client";

/**
 * Interactive terminal (§49) — a later phase and a different data plane from logs: bidirectional,
 * session-scoped, strictly authorized and audited. This is a static stand-in that answers a few
 * commands so the layout, the session banner and the idle timeout have somewhere to live.
 */

import { ShieldCheck } from "lucide-react";
import { useEffect, useRef, useState } from "react";

import type { Container } from "@/lib/api/types";
import { Banner, ScopeTag } from "@/ui/feedback";

const REPLIES: Record<string, string> = {
  ls: "app  bin  etc  lib  proc  tmp  usr  var",
  pwd: "/app",
  whoami: "app",
  ps: "PID   USER     TIME  COMMAND\n    1 app       0:42 /app/server --config /etc/api.yaml\n   58 app       0:00 sh",
  env: "sh: env: not permitted in this session",
  help: "Try: ls, pwd, whoami, ps, clear, exit",
};

type Line = { kind: "in" | "out"; text: string };

export function TerminalTab({ container }: { container: Container }): React.JSX.Element {
  const [lines, setLines] = useState<Line[]>([{ kind: "out", text: `Connected to ${container.name} (sh). Type “help”.` }]);
  const [value, setValue] = useState("");
  const [ended, setEnded] = useState(false);
  const endRef = useRef<HTMLDivElement | null>(null);

  useEffect(() => endRef.current?.scrollIntoView({ block: "end" }), [lines]);

  const run = (command: string): void => {
    const trimmed = command.trim();
    if (trimmed === "clear") return setLines([]);
    if (trimmed === "exit") {
      setLines((l) => [...l, { kind: "in", text: trimmed }, { kind: "out", text: "Session ended." }]);
      return setEnded(true);
    }
    const reply = trimmed === "" ? "" : (REPLIES[trimmed.split(" ")[0]!] ?? `sh: ${trimmed.split(" ")[0]}: not found`);
    setLines((l) => [...l, { kind: "in", text: trimmed }, ...(reply ? [{ kind: "out" as const, text: reply }] : [])]);
  };

  return (
    <>
      <Banner tone="info" icon={ShieldCheck}>
        This session is recorded in the audit log and ends after 15 minutes without input. <ScopeTag scope="later" section="§49" />
      </Banner>
      <div className="term" onClick={(e) => (e.currentTarget.querySelector("input") as HTMLInputElement | null)?.focus()}>
        <div className="term__scroll">
          {lines.map((line, i) => (
            <div key={i}>
              {line.kind === "in" && <span className="term__prompt">app@{container.name}:/app$ </span>}
              <span className={line.kind === "out" && i === 0 ? "term__dim" : undefined}>{line.text}</span>
            </div>
          ))}
          <div ref={endRef} />
        </div>
        {!ended && (
          <form
            className="term__input"
            onSubmit={(e) => {
              e.preventDefault();
              run(value);
              setValue("");
            }}
          >
            <span className="term__prompt">app@{container.name}:/app$</span>
            <input autoFocus value={value} onChange={(e) => setValue(e.target.value)} spellCheck={false} autoCapitalize="off" autoComplete="off" aria-label="Terminal input" />
          </form>
        )}
      </div>
    </>
  );
}
